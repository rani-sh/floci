package io.floci.aws.services.apigatewayv2;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpServer;
import io.floci.aws.services.apigateway.AwsServiceRouter;
import io.floci.aws.testing.AwsTestClients;
import io.quarkus.test.common.http.TestHTTPResource;
import io.quarkus.test.junit.QuarkusTest;
import io.restassured.http.ContentType;
import jakarta.ws.rs.core.MultivaluedMap;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.apigatewayv2.ApiGatewayV2Client;
import software.amazon.awssdk.services.apigatewayv2.model.IntegrationType;
import software.amazon.awssdk.services.apigatewayv2.model.PassthroughBehavior;
import software.amazon.awssdk.services.sns.SnsClient;
import software.amazon.awssdk.services.sqs.SqsClient;
import software.amazon.awssdk.services.sqs.model.Message;
import software.amazon.awssdk.services.sqs.model.MessageSystemAttributeName;
import software.amazon.awssdk.services.sqs.model.QueueAttributeName;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.URI;
import java.net.http.WebSocket;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;

import static io.restassured.RestAssured.given;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * A WebSocket route that publishes its messages straight to an SNS FIFO topic through an {@code AWS} service
 * integration, as a one-way route that fans client events out does: the request template renders an SNS
 * {@code Publish} in the query protocol from the message ({@code $input.json}), the connection
 * ({@code $context.connectionId}, {@code $context.requestId}) and what the {@code $connect} authorizer returned
 * ({@code $context.authorizer.*}), and {@code integration.request.header.Content-Type} marks it a form. Its
 * proxy routes, {@code $disconnect} and {@code Lookup}, get what that authorizer returned as
 * {@code requestContext.authorizer} on every event, as a Lambda that reads the caller's tenant from it needs.
 */
@QuarkusTest
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class WebSocketSnsServiceIntegrationTest {

    private static final String AUTHORIZER_FN = "ws-sns-authorizer-fn";
    private static final String ROLE = "arn:aws:iam::000000000000:role/ws-route-to-sns";
    private static final String PAYLOAD = "{\"a\":1,\"meta\":{\"traceId\":\"t-1\"}}";
    private static final String MESSAGE = "{\"action\":\"SendEvent\",\"payload\":" + PAYLOAD + "}";
    private static final String FORM_URLENCODED = "application/x-www-form-urlencoded";

    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final LinkedBlockingQueue<CapturedRequest> CAPTURED = new LinkedBlockingQueue<>();
    /** The proxy events the HTTP_PROXY routes forward: what an AWS_PROXY Lambda on them would get. */
    private static final LinkedBlockingQueue<String> EVENTS = new LinkedBlockingQueue<>();
    private static HttpServer captureServer;

    private static String apiId;
    private static String topicArn;
    private static String queueUrl;

    @TestHTTPResource("/")
    URI baseUri;

    private record CapturedRequest(String contentType, String body) {
    }

    @Test
    @Order(1)
    void setup() throws Exception {
        String suffix = UUID.randomUUID().toString().substring(0, 8);
        createAuthorizerFunction();
        startCaptureServer();

        try (SnsClient sns = sns(); SqsClient sqs = sqs(); ApiGatewayV2Client apigw = apigw()) {
            topicArn = sns.createTopic(b -> b.name("events-" + suffix + ".fifo").attributes(Map.of(
                    "FifoTopic", "true", "ContentBasedDeduplication", "true"))).topicArn();
            queueUrl = sqs.createQueue(b -> b.queueName("events-" + suffix + ".fifo").attributes(Map.of(
                    QueueAttributeName.FIFO_QUEUE, "true"))).queueUrl();
            String queueArn = sqs.getQueueAttributes(b -> b.queueUrl(queueUrl)
                    .attributeNames(QueueAttributeName.QUEUE_ARN)).attributes().get(QueueAttributeName.QUEUE_ARN);
            sns.subscribe(b -> b.topicArn(topicArn).protocol("sqs").endpoint(queueArn)
                    .attributes(Map.of("RawMessageDelivery", "true")));

            apiId = apigw.createApi(b -> b.name("ws-sns-service-integration").protocolType("WEBSOCKET")
                    .routeSelectionExpression("$request.body.action")).apiId();
            apigw.createStage(b -> b.apiId(apiId).stageName("default"));

            String authorizerId = apigw.createAuthorizer(b -> b.apiId(apiId).name("token").authorizerType("REQUEST")
                    .authorizerUri("arn:aws:apigateway:us-east-1:lambda:path/2015-03-31/functions/"
                            + "arn:aws:lambda:us-east-1:000000000000:function:" + AUTHORIZER_FN + "/invocations")
                    .identitySource("route.request.header.Authorization")).authorizerId();
            String connectIntegration = apigw.createIntegration(b -> b.apiId(apiId)
                    .integrationType(IntegrationType.MOCK)).integrationId();
            apigw.createRoute(b -> b.apiId(apiId).routeKey("$connect").authorizationType("CUSTOM")
                    .authorizerId(authorizerId).target("integrations/" + connectIntegration));

            Map<String, String> formContentType =
                    Map.of("integration.request.header.Content-Type", "'" + FORM_URLENCODED + "'");
            Map<String, String> publishTemplate = Map.of("application/json", snsPublishTemplate(topicArn));
            String snsIntegration = apigw.createIntegration(b -> b.apiId(apiId)
                    .credentialsArn(ROLE)
                    .connectionType("INTERNET")
                    .integrationType(IntegrationType.AWS)
                    .integrationMethod("POST")
                    .integrationUri("arn:aws:apigateway:us-east-1:sns:action/Publish")
                    .passthroughBehavior(PassthroughBehavior.NEVER)
                    .requestParameters(formContentType)
                    .requestTemplates(publishTemplate))
                    .integrationId();
            apigw.createRoute(b -> b.apiId(apiId).routeKey("SendEvent").target("integrations/" + snsIntegration));

            String httpIntegration = apigw.createIntegration(b -> b.apiId(apiId)
                    .integrationType(IntegrationType.HTTP)
                    .integrationMethod("POST")
                    .integrationUri("http://127.0.0.1:" + captureServer.getAddress().getPort() + "/capture")
                    .passthroughBehavior(PassthroughBehavior.NEVER)
                    .requestParameters(formContentType)
                    .requestTemplates(publishTemplate))
                    .integrationId();
            apigw.createRoute(b -> b.apiId(apiId).routeKey("SendEventHttp")
                    .target("integrations/" + httpIntegration));

            String proxyIntegration = apigw.createIntegration(b -> b.apiId(apiId)
                    .integrationType(IntegrationType.HTTP_PROXY)
                    .integrationMethod("POST")
                    .integrationUri("http://127.0.0.1:" + captureServer.getAddress().getPort() + "/events"))
                    .integrationId();
            apigw.createRoute(b -> b.apiId(apiId).routeKey("Lookup")
                    .target("integrations/" + proxyIntegration));
            apigw.createRoute(b -> b.apiId(apiId).routeKey("$disconnect")
                    .target("integrations/" + proxyIntegration));
        }
    }

    @Test
    @Order(10)
    void aMessagePublishesToTheTopicWithTheConnectionAndAuthorizerContext() throws Exception {
        WebSocketTestSupport.MultiMessageCapture client = new WebSocketTestSupport.MultiMessageCapture();
        WebSocket ws = connect(client);
        try {
            ws.sendText(MESSAGE, true).join();

            Message received = receiveOne();
            assertEquals(PAYLOAD, received.body());
            assertEquals("tenant-1", received.messageAttributes().get("tenantId").stringValue());
            assertEquals("user-1", received.messageAttributes().get("principalId").stringValue());
            assertEquals("event", received.messageAttributes().get("kind").stringValue());
            assertEquals("\"t-1\"", received.messageAttributes().get("traceId").stringValue());

            String groupId = received.attributes().get(MessageSystemAttributeName.MESSAGE_GROUP_ID);
            assertNotNull(groupId);
            assertMessageGroupIsTheConnection(groupId, client);
        } finally {
            ws.abort();
        }
    }

    @Test
    @Order(20)
    void theSameTemplateOnAnHttpIntegrationSendsAFilledInForm() throws Exception {
        WebSocketTestSupport.MultiMessageCapture client = new WebSocketTestSupport.MultiMessageCapture();
        WebSocket ws = connect(client);
        try {
            CAPTURED.clear();
            String message = MESSAGE.replace("SendEvent", "SendEventHttp");
            ws.sendText(message, true).join();
            ws.sendText(message, true).join();

            CapturedRequest first = CAPTURED.poll(15, TimeUnit.SECONDS);
            CapturedRequest second = CAPTURED.poll(15, TimeUnit.SECONDS);
            assertNotNull(first, "The capture server should receive the first message");
            assertNotNull(second, "The capture server should receive the second message");
            assertEquals(FORM_URLENCODED, first.contentType());

            MultivaluedMap<String, String> form = AwsServiceRouter.formParameters(first.body());
            assertEquals("Publish", form.getFirst("Action"));
            assertEquals(topicArn, form.getFirst("TopicArn"));
            assertEquals(PAYLOAD, form.getFirst("Message"));
            assertEquals("tenant-1", form.getFirst("MessageAttributes.entry.1.Value.StringValue"));
            assertEquals("user-1", form.getFirst("MessageAttributes.entry.2.Value.StringValue"));
            assertEquals("event", form.getFirst("MessageAttributes.entry.3.Value.StringValue"));
            assertEquals("\"t-1\"", form.getFirst("MessageAttributes.entry.4.Value.StringValue"));
            for (String field : List.of("MessageGroupId", "MessageDeduplicationId")) {
                assertFalse(form.getFirst(field).isEmpty(), field + " should be filled in");
            }
            assertMessageGroupIsTheConnection(form.getFirst("MessageGroupId"), client);

            String secondRequestId = AwsServiceRouter.formParameters(second.body()).getFirst("MessageDeduplicationId");
            assertNotEquals(form.getFirst("MessageDeduplicationId"), secondRequestId,
                    "$context.requestId should differ per message");
        } finally {
            ws.abort();
        }
    }

    @Test
    @Order(30)
    void proxyEventsCarryTheAuthorizerContextOnMessageAndDisconnect() throws Exception {
        WebSocketTestSupport.MultiMessageCapture client = new WebSocketTestSupport.MultiMessageCapture();
        WebSocket ws = connect(client);
        String connectionId;
        try {
            ws.sendText("{\"action\":\"Lookup\"}", true).join();

            JsonNode message = nextEvent(event -> "MESSAGE".equals(eventType(event)));
            connectionId = message.path("requestContext").path("connectionId").asText();
            assertEquals("tenant-1", message.path("requestContext").path("authorizer").path("tenantId").asText());
            assertEquals("user-1", message.path("requestContext").path("authorizer").path("principalId").asText());

            ws.sendClose(WebSocket.NORMAL_CLOSURE, "done").get(5, TimeUnit.SECONDS);
        } finally {
            ws.abort();
        }

        JsonNode disconnect = nextEvent(event -> "DISCONNECT".equals(eventType(event))
                && connectionId.equals(event.path("requestContext").path("connectionId").asText()));
        assertEquals("tenant-1", disconnect.path("requestContext").path("authorizer").path("tenantId").asText());
        assertEquals("user-1", disconnect.path("requestContext").path("authorizer").path("principalId").asText());
    }

    @Test
    @Order(999)
    void cleanup() throws Exception {
        try (SnsClient sns = sns(); SqsClient sqs = sqs(); ApiGatewayV2Client apigw = apigw()) {
            if (apiId != null) {
                apigw.deleteApi(b -> b.apiId(apiId));
            }
            if (topicArn != null) {
                sns.deleteTopic(b -> b.topicArn(topicArn));
            }
            if (queueUrl != null) {
                sqs.deleteQueue(b -> b.queueUrl(queueUrl));
            }
        }
        WebSocketTestSupport.deleteFunctions(AUTHORIZER_FN);
    }

    @AfterAll
    static void stopCaptureServer() {
        if (captureServer != null) {
            captureServer.stop(0);
        }
    }

    /** An SNS Publish request template, in the query protocol, for one topic. */
    private static String snsPublishTemplate(String topic) {
        return String.join("&", List.of(
                "Action=Publish",
                "TopicArn=$util.urlEncode('" + topic + "')",
                "Message=$util.urlEncode($input.json('$.payload'))",
                "MessageGroupId=$util.urlEncode($context.connectionId)",
                "MessageDeduplicationId=$util.urlEncode($context.requestId)",
                "MessageAttributes.entry.1.Name=tenantId",
                "MessageAttributes.entry.1.Value.DataType=String",
                "MessageAttributes.entry.1.Value.StringValue=$context.authorizer.tenantId",
                "MessageAttributes.entry.2.Name=principalId",
                "MessageAttributes.entry.2.Value.DataType=String",
                "MessageAttributes.entry.2.Value.StringValue=$context.authorizer.principalId",
                "MessageAttributes.entry.3.Name=kind",
                "MessageAttributes.entry.3.Value.DataType=String",
                "MessageAttributes.entry.3.Value.StringValue=event",
                "MessageAttributes.entry.4.Name=traceId",
                "MessageAttributes.entry.4.Value.DataType=String",
                "MessageAttributes.entry.4.Value.StringValue="
                        + "$util.urlEncode($input.json('$.payload.meta.traceId'))",
                "MessageAttributes.entry.5.Name=spanId",
                "MessageAttributes.entry.5.Value.DataType=String",
                "MessageAttributes.entry.5.Value.StringValue="
                        + "$util.urlEncode($input.json('$.payload.meta.spanId'))",
                "MessageAttributes.entry.6.Name=sampled",
                "MessageAttributes.entry.6.Value.DataType=String",
                "MessageAttributes.entry.6.Value.StringValue="
                        + "$util.urlEncode($input.json('$.payload.meta.sampled'))"));
    }

    /**
     * A message the {@code @connections} API sends to {@code connectionId} reaches this client, so the id the
     * template rendered is this connection's.
     */
    private void assertMessageGroupIsTheConnection(String connectionId,
                                                   WebSocketTestSupport.MultiMessageCapture client) throws Exception {
        String push = "push-" + UUID.randomUUID();
        given().body(push).contentType(ContentType.TEXT)
                .when().post("/execute-api/" + apiId + "/default/@connections/" + connectionId)
                .then().statusCode(200);
        assertEquals(push, client.getNextMessage(15, TimeUnit.SECONDS));
    }

    /** The next forwarded proxy event that matches, skipping others, such as earlier tests' disconnects. */
    private static JsonNode nextEvent(Predicate<JsonNode> matches) throws Exception {
        long deadline = System.currentTimeMillis() + 15_000;
        while (System.currentTimeMillis() < deadline) {
            String raw = EVENTS.poll(1, TimeUnit.SECONDS);
            if (raw != null) {
                JsonNode event = MAPPER.readTree(raw);
                if (matches.test(event)) {
                    return event;
                }
            }
        }
        throw new AssertionError("No matching proxy event reached the capture server");
    }

    private static String eventType(JsonNode event) {
        return event.path("requestContext").path("eventType").asText();
    }

    private Message receiveOne() {
        try (SqsClient sqs = sqs()) {
            long deadline = System.currentTimeMillis() + 20_000;
            while (System.currentTimeMillis() < deadline) {
                List<Message> messages = sqs.receiveMessage(b -> b.queueUrl(queueUrl).maxNumberOfMessages(10)
                        .waitTimeSeconds(2).messageAttributeNames("All")
                        .messageSystemAttributeNames(MessageSystemAttributeName.MESSAGE_GROUP_ID)).messages();
                if (!messages.isEmpty()) {
                    assertEquals(1, messages.size(), "One message should be published per WebSocket message");
                    return messages.getFirst();
                }
            }
        }
        throw new AssertionError("No message reached the queue subscribed to " + topicArn);
    }

    private WebSocket connect(WebSocketTestSupport.MultiMessageCapture client) throws Exception {
        WebSocket ws = WebSocketTestSupport.connectWebSocketWithHeader(baseUri, apiId, "default",
                "Authorization", "client-token", client);
        assertNotNull(ws, "The authorizer should allow the connection");
        return ws;
    }

    private static void createAuthorizerFunction() {
        String zip = WebSocketTestSupport.createLambdaZip("""
                exports.handler = async (event) => ({
                    principalId: "user-1",
                    policyDocument: {
                        Version: "2012-10-17",
                        Statement: [{ Action: "execute-api:Invoke", Effect: "Allow", Resource: event.methodArn }]
                    },
                    context: { tenantId: "tenant-1" }
                });
                """);
        given().contentType(ContentType.JSON)
                .body("""
                        {"FunctionName":"%s","Runtime":"nodejs20.x","Role":"arn:aws:iam::000000000000:role/lambda-role","Handler":"index.handler","Timeout":30,"Code":{"ZipFile":"%s"}}
                        """.formatted(AUTHORIZER_FN, zip))
                .when().post("/2015-03-31/functions")
                .then().statusCode(201);
        given().contentType(ContentType.JSON).body("{}")
                .when().post("/2015-03-31/functions/" + AUTHORIZER_FN + "/invocations")
                .then().statusCode(200);
    }

    private static void startCaptureServer() throws Exception {
        captureServer = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        captureServer.createContext("/capture", exchange -> {
            String body = new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8);
            CAPTURED.offer(new CapturedRequest(exchange.getRequestHeaders().getFirst("Content-Type"), body));
            respondWithEmptyJson(exchange);
        });
        captureServer.createContext("/events", exchange -> {
            EVENTS.offer(new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
            respondWithEmptyJson(exchange);
        });
        captureServer.start();
    }

    private static void respondWithEmptyJson(HttpExchange exchange) throws IOException {
        byte[] response = "{}".getBytes(StandardCharsets.UTF_8);
        exchange.sendResponseHeaders(200, response.length);
        exchange.getResponseBody().write(response);
        exchange.close();
    }

    private static SnsClient sns() {
        return AwsTestClients.create(SnsClient.builder(), "test", Region.US_EAST_1);
    }

    private static SqsClient sqs() {
        return AwsTestClients.create(SqsClient.builder(), "test", Region.US_EAST_1);
    }

    private static ApiGatewayV2Client apigw() {
        return AwsTestClients.create(ApiGatewayV2Client.builder(), "test", Region.US_EAST_1);
    }
}
