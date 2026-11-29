package io.floci.aws.services.apigatewayv2;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.net.httpserver.HttpServer;
import io.floci.aws.testing.AwsTestClients;
import io.quarkus.test.common.http.TestHTTPResource;
import io.quarkus.test.junit.QuarkusTest;
import io.vertx.core.Vertx;
import io.vertx.core.http.HttpClient;
import io.vertx.core.http.WebSocket;
import io.vertx.core.http.WebSocketConnectOptions;
import jakarta.inject.Inject;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.apigatewayv2.ApiGatewayV2Client;
import software.amazon.awssdk.services.apigatewayv2.model.DomainNameConfiguration;
import software.amazon.awssdk.services.apigatewayv2.model.IntegrationType;

import java.net.InetSocketAddress;
import java.net.URI;
import java.nio.charset.StandardCharsets;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * A WebSocket upgrade addressed to a custom domain reaches the WebSocket API stage the domain's API mapping names,
 * as {@code wss://{domain}/{apiMappingKey}} does on AWS, by the domain's name or its regional hostname. A path no
 * mapping covers is not upgraded.
 */
@QuarkusTest
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class WebSocketCustomDomainIntegrationTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final String SUFFIX = UUID.randomUUID().toString().substring(0, 8);
    private static final String ROOT_DOMAIN = "ws-root-" + SUFFIX + ".example.test";
    private static final String KEYED_DOMAIN = "ws-keyed-" + SUFFIX + ".example.test";
    private static final String CERTIFICATE = "arn:aws:acm:us-east-1:000000000000:certificate/ws-domain";

    /** The MESSAGE events the route's HTTP_PROXY integration forwards. */
    private static final LinkedBlockingQueue<String> EVENTS = new LinkedBlockingQueue<>();
    private static HttpServer backend;
    private static String apiId;

    @Inject
    Vertx vertx;

    @TestHTTPResource("/")
    URI baseUri;

    @Test
    @Order(1)
    void setup() throws Exception {
        backend = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        backend.createContext("/events", exchange -> {
            EVENTS.offer(new String(exchange.getRequestBody().readAllBytes(), StandardCharsets.UTF_8));
            byte[] response = "pong".getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(200, response.length);
            exchange.getResponseBody().write(response);
            exchange.close();
        });
        backend.start();

        try (ApiGatewayV2Client apigw = apigw()) {
            apiId = apigw.createApi(b -> b.name("ws-custom-domain").protocolType("WEBSOCKET")
                    .routeSelectionExpression("$request.body.action")).apiId();
            apigw.createStage(b -> b.apiId(apiId).stageName("default"));
            String integrationId = apigw.createIntegration(b -> b.apiId(apiId)
                    .integrationType(IntegrationType.HTTP_PROXY).integrationMethod("POST")
                    .integrationUri("http://127.0.0.1:" + backend.getAddress().getPort() + "/events"))
                    .integrationId();
            apigw.createRoute(b -> b.apiId(apiId).routeKey("$default").routeResponseSelectionExpression("$default")
                    .target("integrations/" + integrationId));

            for (String domain : new String[] {ROOT_DOMAIN, KEYED_DOMAIN}) {
                apigw.createDomainName(b -> b.domainName(domain).domainNameConfigurations(
                        DomainNameConfiguration.builder().certificateArn(CERTIFICATE).endpointType("REGIONAL")
                                .build()));
            }
            apigw.createApiMapping(b -> b.domainName(ROOT_DOMAIN).apiId(apiId).stage("default"));
            apigw.createApiMapping(b -> b.domainName(KEYED_DOMAIN).apiId(apiId).stage("default")
                    .apiMappingKey("v1"));
        }
    }

    @Test
    @Order(10)
    void anUpgradeToADomainMappedAtItsRootReachesTheMappedStage() throws Exception {
        assertReachesTheMappedStage(ROOT_DOMAIN, "/");
    }

    @Test
    @Order(20)
    void anUpgradeToAMappingKeyReachesTheMappedStage() throws Exception {
        assertReachesTheMappedStage(KEYED_DOMAIN, "/v1");
    }

    @Test
    @Order(30)
    void anUpgradeToTheDomainsRegionalHostnameReachesTheMappedStage() throws Exception {
        assertReachesTheMappedStage(ROOT_DOMAIN + ".regional.local", "/");
    }

    @Test
    @Order(40)
    void anUpgradeToAPathNoMappingCoversIsNotUpgraded() throws Exception {
        HttpClient client = vertx.createHttpClient();
        try {
            assertThrows(ExecutionException.class, () -> connect(client, KEYED_DOMAIN, "/v2"));
        } finally {
            client.close().toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
        }
    }

    @Test
    @Order(999)
    void cleanup() {
        try (ApiGatewayV2Client apigw = apigw()) {
            for (String domain : new String[] {ROOT_DOMAIN, KEYED_DOMAIN}) {
                apigw.deleteDomainName(b -> b.domainName(domain));
            }
            if (apiId != null) {
                apigw.deleteApi(b -> b.apiId(apiId));
            }
        }
    }

    @AfterAll
    static void stopBackend() {
        if (backend != null) {
            backend.stop(0);
        }
    }

    /** A message sent over the connection reaches the mapped API's stage, and its answer comes back. */
    private void assertReachesTheMappedStage(String host, String path) throws Exception {
        EVENTS.clear();
        HttpClient client = vertx.createHttpClient();
        try {
            WebSocket socket = connect(client, host, path);
            CompletableFuture<String> reply = new CompletableFuture<>();
            socket.textMessageHandler(reply::complete);
            socket.writeTextMessage("{\"action\":\"ping\"}").toCompletionStage().toCompletableFuture()
                    .get(5, TimeUnit.SECONDS);

            assertEquals("pong", reply.get(15, TimeUnit.SECONDS));
            String forwarded = EVENTS.poll(5, TimeUnit.SECONDS);
            assertNotNull(forwarded, "The mapped route's integration should receive the message");
            JsonNode requestContext = MAPPER.readTree(forwarded).path("requestContext");
            assertEquals(apiId, requestContext.path("apiId").asText());
            assertEquals("default", requestContext.path("stage").asText());
            socket.close().toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
        } finally {
            client.close().toCompletionStage().toCompletableFuture().get(5, TimeUnit.SECONDS);
        }
    }

    private WebSocket connect(HttpClient client, String host, String path) throws Exception {
        return client.webSocket(new WebSocketConnectOptions().setHost("127.0.0.1").setPort(baseUri.getPort())
                        .setURI(path).addHeader("Host", host))
                .toCompletionStage().toCompletableFuture().get(10, TimeUnit.SECONDS);
    }

    private static ApiGatewayV2Client apigw() {
        return AwsTestClients.create(ApiGatewayV2Client.builder(), "test", Region.US_EAST_1);
    }
}
