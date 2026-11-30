package io.floci.aws.services.apigatewayv2.websocket;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.floci.aws.services.apigatewayv2.proxy.ContextValueResolver;
import org.junit.jupiter.api.Test;

import java.util.LinkedHashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;

class WebSocketRequestParametersTest {

    private static final ContextValueResolver RESOLVER = new ContextValueResolver(new ObjectMapper());

    private static final WebSocketRequestContext MESSAGE = new WebSocketRequestContext("conn-1", "SendEvent",
            "MESSAGE", "api", "default", "api.execute-api.us-east-1.amazonaws.com", "req-1", "ext-1", "msg-1",
            1000L, 2000L, "203.0.113.9", "test-client",
            "{\"action\":\"SendEvent\",\"payload\":{\"a\":1,\"id\":\"i-1\",\"tags\":[\"t-1\"]}}",
            Map.of("tenantId", "tenant-1", "principalId", "user-1"));

    @Test
    void staticValueMapsToAHeader() {
        WebSocketRequestParameters.Mapped mapped = WebSocketRequestParameters.apply(
                Map.of("integration.request.header.Content-Type", "'application/x-www-form-urlencoded'"),
                MESSAGE, Map.of(), RESOLVER);

        assertEquals("application/x-www-form-urlencoded", mapped.headers().get("content-type"));
    }

    @Test
    void contextAuthorizerStageVariableAndBodySourcesResolve() {
        Map<String, String> parameters = new LinkedHashMap<>();
        parameters.put("integration.request.header.X-Connection", "context.connectionId");
        parameters.put("integration.request.header.X-Tenant", "context.authorizer.tenantId");
        parameters.put("integration.request.header.X-Source", "context.identity.sourceIp");
        parameters.put("integration.request.querystring.env", "stageVariables.env");
        parameters.put("integration.request.querystring.item", "route.request.body.payload.id");
        parameters.put("integration.request.querystring.count", "route.request.body.payload.a");
        parameters.put("integration.request.querystring.first", "route.request.body.payload.tags[0]");

        WebSocketRequestParameters.Mapped mapped = WebSocketRequestParameters.apply(
                parameters, MESSAGE, Map.of("env", "dev"), RESOLVER);

        assertEquals("conn-1", mapped.headers().get("X-Connection"));
        assertEquals("tenant-1", mapped.headers().get("X-Tenant"));
        assertEquals("203.0.113.9", mapped.headers().get("X-Source"));
        assertEquals(Map.of("env", "dev", "item", "i-1", "count", "1", "first", "t-1"), mapped.querystring());
    }

    @Test
    void aSourceThatResolvesToNothingLeavesTheParameterUnset() {
        Map<String, String> parameters = new LinkedHashMap<>();
        parameters.put("integration.request.header.X-Missing", "context.authorizer.tenant");
        parameters.put("integration.request.header.X-Handshake", "route.request.header.Authorization");
        parameters.put("integration.request.header.X-Body", "route.request.body.nothing");
        parameters.put("integration.request.header.X-Stage", "stageVariables.unset");

        WebSocketRequestParameters.Mapped mapped = WebSocketRequestParameters.apply(
                parameters, MESSAGE, Map.of(), RESOLVER);

        assertFalse(mapped.headers().containsKey("X-Missing"));
        assertFalse(mapped.headers().containsKey("X-Handshake"));
        assertFalse(mapped.headers().containsKey("X-Body"));
        assertFalse(mapped.headers().containsKey("X-Stage"));
    }

    @Test
    void withoutARequestOnlyStaticValuesAndStageVariablesResolve() {
        assertEquals("v", WebSocketRequestParameters.resolve("'v'", null, Map.of(), RESOLVER));
        assertEquals("dev",
                WebSocketRequestParameters.resolve("stageVariables.env", null, Map.of("env", "dev"), RESOLVER));
        assertNull(WebSocketRequestParameters.resolve("context.connectionId", null, Map.of(), RESOLVER));
    }
}
