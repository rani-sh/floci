package io.floci.aws.services.apigatewayv2.websocket;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.floci.aws.core.common.RegionResolver;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * AWS gives every event of a connection what its {@code $connect} authorizer returned as
 * {@code requestContext.authorizer}, not only the CONNECT event.
 */
class WebSocketProxyEventBuilderTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final Map<String, Object> AUTHORIZER = Map.of("tenantId", "tenant-1", "principalId", "user-1");

    private WebSocketProxyEventBuilder builder;

    @BeforeEach
    void setUp() {
        builder = new WebSocketProxyEventBuilder();
        builder.objectMapper = MAPPER;
        builder.regionResolver = new RegionResolver("us-east-1", "000000000000");
    }

    @Test
    void aMessageEventCarriesTheConnectionsAuthorizerContext() throws Exception {
        JsonNode event = MAPPER.readTree(builder.buildMessageEvent(message(AUTHORIZER), Map.of(), false));

        assertEquals(MAPPER.valueToTree(AUTHORIZER), event.path("requestContext").path("authorizer"));
    }

    @Test
    void aMessageEventsRequestContextIsTheOneItsTemplatesRead() throws Exception {
        JsonNode event = MAPPER.readTree(builder.buildMessageEvent(message(null), Map.of(), false));

        JsonNode requestContext = event.path("requestContext");
        assertEquals("req-1", requestContext.path("requestId").asText());
        assertEquals("msg-1", requestContext.path("messageId").asText());
        assertEquals("Lookup", requestContext.path("routeKey").asText());
        assertEquals("MESSAGE", requestContext.path("eventType").asText());
        assertEquals("{}", event.path("body").asText());
    }

    @Test
    void aDisconnectEventCarriesTheConnectionsAuthorizerContext() throws Exception {
        JsonNode event = MAPPER.readTree(builder.buildDisconnectEvent("conn-1", "api", "default", "us-east-1",
                1000L, "127.0.0.1", "test-client", Map.of(), AUTHORIZER));

        assertEquals(MAPPER.valueToTree(AUTHORIZER), event.path("requestContext").path("authorizer"));
    }

    @Test
    void anEventOfAConnectionWithoutAnAuthorizerHasNoAuthorizerContext() throws Exception {
        JsonNode message = MAPPER.readTree(builder.buildMessageEvent(message(null), Map.of(), false));
        JsonNode disconnect = MAPPER.readTree(builder.buildDisconnectEvent("conn-1", "api", "default", "us-east-1",
                1000L, "127.0.0.1", "test-client", Map.of(), null));

        assertTrue(message.path("requestContext").path("authorizer").isMissingNode());
        assertTrue(disconnect.path("requestContext").path("authorizer").isMissingNode());
    }

    private static WebSocketRequestContext message(Map<String, Object> authorizer) {
        return new WebSocketRequestContext("conn-1", "Lookup", "MESSAGE", "api", "default",
                "api.execute-api.us-east-1.amazonaws.com", "req-1", "ext-1", "msg-1", 1000L, 2000L, "127.0.0.1",
                "test-client", "{}", authorizer);
    }
}
