package io.floci.aws.services.apigatewayv2.websocket;

import io.floci.aws.core.common.JacksonConfig;
import io.floci.aws.core.common.RegionResolver;
import org.junit.jupiter.api.Test;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class WebSocketProxyEventBuilderTest {

    private static final Map<String, String> AUTHORIZER = Map.of("principalId", "user", "tenant", "t1", "count", "5");

    private final ObjectMapper mapper = JacksonConfig.jsonMapper();
    private final WebSocketProxyEventBuilder builder = builder(mapper);

    @Test
    void theConnectEventCarriesWhatTheAuthorizerReturnedAndHowLongItTook() {
        JsonNode authorizer = requestContext(builder.buildConnectEvent("conn", "api", "prod", "us-east-1", 1L,
                Map.of(), Map.of(), "10.0.0.1", "agent", Map.of(), AUTHORIZER, 218L)).path("authorizer");

        assertEquals("user", authorizer.path("principalId").asString());
        assertEquals("t1", authorizer.path("tenant").asString());
        assertTrue(authorizer.path("count").isString());
        assertEquals(218L, authorizer.path("integrationLatency").asLong());
    }

    @Test
    void laterEventsOfTheConnectionCarryItWithoutTheLatency() {
        JsonNode message = requestContext(builder.buildMessageEvent("conn", "echo", "api", "prod", "us-east-1", 1L,
                "{}", "10.0.0.1", "agent", Map.of(), false, AUTHORIZER));
        JsonNode disconnect = requestContext(builder.buildDisconnectEvent("conn", "api", "prod", "us-east-1", 1L,
                "10.0.0.1", "agent", Map.of(), AUTHORIZER));

        for (JsonNode requestContext : new JsonNode[] {message, disconnect}) {
            JsonNode authorizer = requestContext.path("authorizer");
            assertEquals("user", authorizer.path("principalId").asString());
            assertEquals("5", authorizer.path("count").asString());
            assertFalse(authorizer.has("integrationLatency"));
        }
    }

    @Test
    void aConnectionWithoutAnAuthorizerHasNoAuthorizerInItsEvents() {
        assertFalse(requestContext(builder.buildConnectEvent("conn", "api", "prod", "us-east-1", 1L,
                Map.of(), Map.of(), "10.0.0.1", "agent", Map.of(), null, 0L)).has("authorizer"));
        assertFalse(requestContext(builder.buildMessageEvent("conn", "echo", "api", "prod", "us-east-1", 1L,
                "{}", "10.0.0.1", "agent", Map.of(), false, null)).has("authorizer"));
        assertFalse(requestContext(builder.buildDisconnectEvent("conn", "api", "prod", "us-east-1", 1L,
                "10.0.0.1", "agent", Map.of(), null)).has("authorizer"));
    }

    private JsonNode requestContext(String eventJson) {
        return mapper.readTree(eventJson).path("requestContext");
    }

    private static WebSocketProxyEventBuilder builder(ObjectMapper mapper) {
        WebSocketProxyEventBuilder builder = new WebSocketProxyEventBuilder();
        builder.objectMapper = mapper;
        builder.regionResolver = new RegionResolver("us-east-1", "000000000000");
        return builder;
    }
}
