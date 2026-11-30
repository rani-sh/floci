package io.floci.aws.services.apigatewayv2.websocket;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * A request a WebSocket route serves: the message that a non-proxy ({@code AWS} or {@code HTTP}) integration's
 * {@code $input} reads, and the {@code $context} variables AWS defines for a WebSocket API, which a proxy event
 * carries as its {@code requestContext}.
 *
 * @param connectionId     the connection the message arrived on
 * @param routeKey         the route the message was routed to
 * @param eventType        {@code CONNECT}, {@code MESSAGE} or {@code DISCONNECT}
 * @param apiId            the API's id
 * @param stage            the stage the client connected to
 * @param domainName       the API's execute-api host
 * @param requestId        an id unique to this request
 * @param extendedRequestId another id unique to this request, distinct from {@code requestId}
 * @param messageId        an id unique to this message, null for a request that is not a message
 * @param connectedAt      when the connection opened, in epoch milliseconds
 * @param requestTimeEpoch when this request arrived, in epoch milliseconds
 * @param sourceIp         the client's address
 * @param userAgent        the client's user agent
 * @param body             the message, base64-encoded for a binary frame
 * @param authorizer       what the {@code $connect} authorizer returned for the connection, or null
 */
public record WebSocketRequestContext(String connectionId, String routeKey, String eventType, String apiId,
                                      String stage, String domainName, String requestId,
                                      String extendedRequestId, String messageId,
                                      long connectedAt, long requestTimeEpoch, String sourceIp, String userAgent,
                                      String body, Map<String, Object> authorizer) {

    /**
     * The {@code $context} variables, keyed the way a mapping template or a request parameter names them, which are
     * also the proxy event's {@code requestContext}.
     */
    Map<String, Object> variables() {
        Map<String, Object> variables = new LinkedHashMap<>();
        variables.put("routeKey", routeKey);
        variables.put("eventType", eventType);
        variables.put("extendedRequestId", extendedRequestId);
        variables.put("requestTime", WebSocketProxyEventBuilder.formatRequestTime(requestTimeEpoch));
        variables.put("messageDirection", "IN");
        variables.put("stage", stage);
        variables.put("connectedAt", connectedAt);
        variables.put("requestTimeEpoch", requestTimeEpoch);
        Map<String, String> identity = new LinkedHashMap<>();
        identity.put("sourceIp", sourceIp != null ? sourceIp : "127.0.0.1");
        identity.put("userAgent", userAgent != null ? userAgent : "");
        variables.put("identity", identity);
        variables.put("requestId", requestId);
        if (messageId != null) {
            variables.put("messageId", messageId);
        }
        variables.put("domainName", domainName);
        variables.put("connectionId", connectionId);
        variables.put("apiId", apiId);
        if (authorizer != null && !authorizer.isEmpty()) {
            variables.put("authorizer", authorizer);
        }
        return variables;
    }
}
