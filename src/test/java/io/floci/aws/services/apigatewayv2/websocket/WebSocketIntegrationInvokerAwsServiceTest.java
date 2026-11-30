package io.floci.aws.services.apigatewayv2.websocket;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.floci.aws.core.common.AwsException;
import io.floci.aws.core.common.RegionResolver;
import io.floci.aws.services.apigateway.AwsServiceRouter;
import io.floci.aws.services.apigateway.VtlTemplateEngine;
import io.floci.aws.services.apigatewayv2.model.Integration;
import io.floci.aws.services.apigatewayv2.websocket.WebSocketIntegrationInvoker.IntegrationResult;
import io.floci.aws.services.lambda.LambdaService;
import io.floci.aws.services.lambda.model.InvocationType;
import io.floci.aws.services.lambda.model.InvokeResult;
import jakarta.ws.rs.core.MultivaluedMap;
import jakarta.ws.rs.core.Response;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * An {@code AWS} integration of a WebSocket route whose URI names a service action other than Lambda's: it renders
 * the request template over the message and calls the service through {@link AwsServiceRouter}, in the query
 * protocol when the mapped Content-Type is a form, with the integration's role checked first.
 */
class WebSocketIntegrationInvokerAwsServiceTest {

    private static final String TOPIC = "arn:aws:sns:us-east-1:000000000000:events.fifo";
    private static final String ROLE = "arn:aws:iam::000000000000:role/route-to-sns";
    private static final String FORM = "Action=Publish&TopicArn=" + TOPIC + "&Message=%7B%22a%22%3A1%7D";
    private static final WebSocketRequestContext MESSAGE = new WebSocketRequestContext("conn-1", "SendEvent",
            "MESSAGE", "api", "default", "api.execute-api.us-east-1.amazonaws.com", "req-1", "ext-1", "msg-1",
            1000L, 2000L, "127.0.0.1", "test-client", "{\"action\":\"SendEvent\",\"payload\":{\"a\":1}}",
            Map.of("tenantId", "tenant-1", "principalId", "user-1"));

    private LambdaService lambda;
    private AwsServiceRouter router;
    private WebSocketIntegrationRoleChecker roles;
    private VtlTemplateEngine vtl;
    private WebSocketIntegrationInvoker invoker;

    @BeforeEach
    void setUp() {
        lambda = mock(LambdaService.class);
        router = mock(AwsServiceRouter.class);
        when(router.parseIntegrationUri(anyString())).thenCallRealMethod();
        roles = mock(WebSocketIntegrationRoleChecker.class);
        when(roles.refusal(any(), any(), any(), any(), any(), any(), any())).thenReturn(Optional.empty());
        RegionResolver regions = mock(RegionResolver.class);
        when(regions.getAccountId()).thenReturn("000000000000");
        vtl = mock(VtlTemplateEngine.class);
        when(vtl.evaluate(anyString(), any())).thenReturn(new VtlTemplateEngine.EvaluateResult(FORM, null, Map.of()));
        invoker = new WebSocketIntegrationInvoker(lambda, router, roles, regions, new ObjectMapper(), vtl);
    }

    @Test
    void aFormContentTypeCallsTheServiceInTheQueryProtocolWithTheUriAction() {
        when(router.invokeQuery(eq("sns"), any(), eq("us-east-1")))
                .thenReturn(Response.ok("<PublishResponse/>").build());
        String form = "TopicArn=" + TOPIC + "&Message=%7B%22a%22%3A1%7D";
        when(vtl.evaluate(anyString(), any())).thenReturn(new VtlTemplateEngine.EvaluateResult(form, null, Map.of()));

        IntegrationResult result = invoke(snsIntegration());

        assertEquals(200, result.statusCode());
        assertNull(result.functionError());
        ArgumentCaptor<MultivaluedMap<String, String>> params = ArgumentCaptor.forClass(MultivaluedMap.class);
        verify(router).invokeQuery(eq("sns"), params.capture(), eq("us-east-1"));
        assertEquals("Publish", params.getValue().getFirst("Action"));
        assertEquals(TOPIC, params.getValue().getFirst("TopicArn"));
        assertEquals("{\"a\":1}", params.getValue().getFirst("Message"));
        verify(lambda, never()).invokeTarget(anyString(), anyString(), any(), any());
    }

    @Test
    void theTemplateReadsTheMessageAndItsContext() {
        when(router.invokeQuery(any(), any(), any())).thenReturn(Response.ok("<PublishResponse/>").build());

        invoke(snsIntegration());

        ArgumentCaptor<VtlTemplateEngine.VtlContext> context =
                ArgumentCaptor.forClass(VtlTemplateEngine.VtlContext.class);
        verify(vtl).evaluate(anyString(), context.capture());
        assertEquals(MESSAGE.body(), context.getValue().body());
        assertEquals("req-1", context.getValue().requestId());
        assertEquals(Map.of("tenantId", "tenant-1", "principalId", "user-1"), context.getValue().authorizer());
        assertEquals("conn-1", context.getValue().gatewayResponseContext().get("connectionId"));
        assertEquals("SendEvent", context.getValue().gatewayResponseContext().get("routeKey"));
        assertEquals("MESSAGE", context.getValue().gatewayResponseContext().get("eventType"));
    }

    @Test
    void withoutAFormContentTypeTheTemplateIsAJsonRequestForTheUriAction() throws Exception {
        Integration integration = snsIntegration();
        integration.setRequestParameters(null);
        String json = "{\"TopicArn\":\"" + TOPIC + "\",\"Message\":\"m\"}";
        when(vtl.evaluate(anyString(), any())).thenReturn(new VtlTemplateEngine.EvaluateResult(json, null, Map.of()));
        when(router.invoke(eq("sns"), eq("Publish"), any(), eq("us-east-1")))
                .thenReturn(Response.ok(new ObjectMapper().readTree("{\"MessageId\":\"1\"}")).build());

        IntegrationResult result = invoke(integration);

        assertEquals(200, result.statusCode());
        assertEquals("{\"MessageId\":\"1\"}", result.body());
        ArgumentCaptor<JsonNode> request = ArgumentCaptor.forClass(JsonNode.class);
        verify(router).invoke(eq("sns"), eq("Publish"), request.capture(), eq("us-east-1"));
        assertEquals(TOPIC, request.getValue().path("TopicArn").asText());
    }

    @Test
    void theRoleIsCheckedForTheFormsActionAndMembers() {
        when(roles.refusal(any(), any(), any(), any(), any(), any(), any())).thenReturn(Optional.of("not allowed"));

        IntegrationResult result = invoke(snsIntegration());

        assertEquals(403, result.statusCode());
        assertTrue(result.functionError().contains("not allowed"), result.functionError());
        verify(router, never()).invokeQuery(any(), any(), any());
        ArgumentCaptor<JsonNode> members = ArgumentCaptor.forClass(JsonNode.class);
        verify(roles).refusal(eq(ROLE), eq("us-east-1"), eq("us-east-1"), eq("sns"), eq("Publish"),
                members.capture(), eq(MESSAGE));
        assertEquals(TOPIC, members.getValue().path("TopicArn").asText());
    }

    @Test
    void withoutARoleNothingIsChecked() {
        when(router.invokeQuery(any(), any(), any())).thenReturn(Response.ok("<PublishResponse/>").build());
        Integration integration = snsIntegration();
        integration.setCredentialsArn(null);

        invoke(integration);

        verify(roles, never()).refusal(any(), any(), any(), any(), any(), any(), any());
    }

    @Test
    void aServiceErrorIsReportedAsTheIntegrationsFailure() {
        when(router.invokeQuery(any(), any(), any()))
                .thenThrow(new AwsException("NotFound", "Topic does not exist", 404));

        IntegrationResult result = invoke(snsIntegration());

        assertEquals(404, result.statusCode());
        assertEquals("NotFound: Topic does not exist", result.functionError());
    }

    @Test
    void anApiGatewayLambdaPathUriStillInvokesTheFunction() {
        when(lambda.invokeTarget(anyString(), anyString(), any(), any()))
                .thenReturn(new InvokeResult(200, null, "{}".getBytes(StandardCharsets.UTF_8), null, "request"));
        Integration integration = new Integration();
        integration.setIntegrationType("AWS");
        integration.setIntegrationUri("arn:aws:apigateway:us-east-1:lambda:path/2015-03-31/functions/"
                + "arn:aws:lambda:us-east-1:000000000000:function:handler/invocations");

        invoke(integration);

        verify(lambda).invokeTarget(eq("us-east-1"), eq("arn:aws:lambda:us-east-1:000000000000:function:handler"),
                any(), eq(InvocationType.RequestResponse));
        verify(router, never()).invokeQuery(any(), any(), any());
        verify(router, never()).invoke(any(), any(), any(), any());
    }

    private IntegrationResult invoke(Integration integration) {
        return invoker.invoke("us-east-1", integration, "{\"proxy\":\"event\"}", Map.of(), Map.of(), Map.of(),
                MESSAGE);
    }

    private static Integration snsIntegration() {
        Integration integration = new Integration();
        integration.setIntegrationType("AWS");
        integration.setIntegrationMethod("POST");
        integration.setIntegrationUri("arn:aws:apigateway:us-east-1:sns:action/Publish");
        integration.setCredentialsArn(ROLE);
        integration.setRequestParameters(Map.of(
                "integration.request.header.Content-Type", "'application/x-www-form-urlencoded'"));
        integration.setRequestTemplates(Map.of("application/json", "Action=Publish&..."));
        return integration;
    }
}
