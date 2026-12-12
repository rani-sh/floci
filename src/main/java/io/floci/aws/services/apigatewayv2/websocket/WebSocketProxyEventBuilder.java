package io.floci.aws.services.apigatewayv2.websocket;

import io.floci.aws.core.common.AwsArnUtils;
import io.floci.aws.core.common.AwsEndpoints;
import io.floci.aws.core.common.RegionResolver;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import org.jboss.logging.Logger;
import tools.jackson.databind.ObjectMapper;
import tools.jackson.databind.node.ArrayNode;
import tools.jackson.databind.node.ObjectNode;

import java.time.Instant;
import java.time.ZoneOffset;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.UUID;

/**
 * Constructs AWS-compatible WebSocket proxy event JSON payloads for Lambda invocations.
 *
 * Produces CONNECT, MESSAGE, DISCONNECT, and Lambda REQUEST authorizer event formats
 * matching the AWS API Gateway v2 WebSocket proxy integration contract.
 */
@ApplicationScoped
public class WebSocketProxyEventBuilder {

    private static final Logger LOG = Logger.getLogger(WebSocketProxyEventBuilder.class);
    private static final DateTimeFormatter REQUEST_TIME_FORMATTER =
            DateTimeFormatter.ofPattern("dd/MMM/yyyy:HH:mm:ss +0000", Locale.ENGLISH);

    @Inject
    ObjectMapper objectMapper;

    @Inject
    RegionResolver regionResolver;

    /**
     * Build a CONNECT event from the upgrade request.
     *
     * @param authorizer         what the {@code $connect} authorizer returned, or null without one
     * @param integrationLatency how long the authorizer took, in milliseconds, which only this event reports
     */
    public String buildConnectEvent(String connectionId, String apiId, String stageName,
                                    String region, long connectedAt,
                                    Map<String, List<String>> headers,
                                    Map<String, List<String>> queryParams,
                                    String sourceIp, String userAgent,
                                    Map<String, String> stageVariables,
                                    Map<String, String> authorizer, long integrationLatency) {
        ObjectNode event = objectMapper.createObjectNode();

        putHeaders(event, headers);
        putMultiValueHeaders(event, headers);
        putQueryStringParameters(event, queryParams);
        putMultiValueQueryStringParameters(event, queryParams);
        putStageVariables(event, stageVariables);

        ObjectNode requestContext = buildRequestContext(connectionId, "$connect", "CONNECT",
                apiId, stageName, region, connectedAt, sourceIp, userAgent);

        ObjectNode authorizerNode = putAuthorizer(requestContext, authorizer);
        if (authorizerNode != null) {
            authorizerNode.put("integrationLatency", integrationLatency);
        }

        event.set("requestContext", requestContext);

        event.put("isBase64Encoded", false);

        try {
            return objectMapper.writeValueAsString(event);
        } catch (Exception e) {
            throw new RuntimeException("Failed to serialize CONNECT proxy event", e);
        }
    }

    /**
     * Build a MESSAGE event from an incoming WebSocket message.
     */
    public String buildMessageEvent(String connectionId, String routeKey, String apiId,
                                    String stageName, String region, long connectedAt,
                                    String body, String sourceIp, String userAgent,
                                    Map<String, String> stageVariables) {
        return buildMessageEvent(connectionId, routeKey, apiId, stageName, region, connectedAt,
                body, sourceIp, userAgent, stageVariables, false, null);
    }

    /**
     * Build a MESSAGE event from an incoming WebSocket message with explicit base64 encoding flag.
     *
     * @param isBase64Encoded true if the body is base64-encoded binary data
     * @param authorizer      what the connection's {@code $connect} authorizer returned, or null without one
     */
    public String buildMessageEvent(String connectionId, String routeKey, String apiId,
                                    String stageName, String region, long connectedAt,
                                    String body, String sourceIp, String userAgent,
                                    Map<String, String> stageVariables, boolean isBase64Encoded,
                                    Map<String, String> authorizer) {
        ObjectNode event = objectMapper.createObjectNode();

        ObjectNode requestContext = buildRequestContext(connectionId, routeKey, "MESSAGE",
                apiId, stageName, region, connectedAt, sourceIp, userAgent);
        putAuthorizer(requestContext, authorizer);
        event.set("requestContext", requestContext);

        if (body != null) {
            event.put("body", body);
        } else {
            event.putNull("body");
        }

        putStageVariables(event, stageVariables);
        event.put("isBase64Encoded", isBase64Encoded);

        try {
            return objectMapper.writeValueAsString(event);
        } catch (Exception e) {
            throw new RuntimeException("Failed to serialize MESSAGE proxy event", e);
        }
    }

    /**
     * Build a DISCONNECT event.
     *
     * @param authorizer what the connection's {@code $connect} authorizer returned, or null without one
     */
    public String buildDisconnectEvent(String connectionId, String apiId, String stageName,
                                       String region, long connectedAt,
                                       String sourceIp, String userAgent,
                                       Map<String, String> stageVariables, Map<String, String> authorizer) {
        ObjectNode event = objectMapper.createObjectNode();

        ObjectNode requestContext = buildRequestContext(connectionId, "$disconnect", "DISCONNECT",
                apiId, stageName, region, connectedAt, sourceIp, userAgent);
        putAuthorizer(requestContext, authorizer);
        event.set("requestContext", requestContext);

        event.putNull("body");
        putStageVariables(event, stageVariables);
        event.put("isBase64Encoded", false);

        try {
            return objectMapper.writeValueAsString(event);
        } catch (Exception e) {
            throw new RuntimeException("Failed to serialize DISCONNECT proxy event", e);
        }
    }

    /**
     * Build a Lambda REQUEST authorizer event for $connect.
     */
    public String buildAuthorizerEvent(String connectionId, String apiId, String stageName,
                                       String region, long connectedAt,
                                       Map<String, List<String>> headers,
                                       Map<String, List<String>> queryParams,
                                       String sourceIp, String userAgent,
                                       Map<String, String> stageVariables) {
        ObjectNode event = objectMapper.createObjectNode();

        event.put("type", "REQUEST");
        event.put("methodArn", buildMethodArn(region, apiId, stageName));

        putHeaders(event, headers);
        putMultiValueHeaders(event, headers);
        putQueryStringParameters(event, queryParams);
        putMultiValueQueryStringParameters(event, queryParams);
        putStageVariables(event, stageVariables);

        ObjectNode requestContext = objectMapper.createObjectNode();
        requestContext.put("apiId", apiId);
        requestContext.put("stage", stageName);
        requestContext.put("connectionId", connectionId);
        requestContext.put("domainName", buildDomainName(apiId, region));

        String requestId = UUID.randomUUID().toString();
        requestContext.put("requestId", requestId);

        long now = System.currentTimeMillis();
        requestContext.put("requestTime", formatRequestTime(now));
        requestContext.put("requestTimeEpoch", now);

        ObjectNode identity = requestContext.putObject("identity");
        identity.put("sourceIp", sourceIp != null ? sourceIp : "127.0.0.1");
        identity.put("userAgent", userAgent != null ? userAgent : "");

        requestContext.put("eventType", "CONNECT");

        event.set("requestContext", requestContext);

        try {
            return objectMapper.writeValueAsString(event);
        } catch (Exception e) {
            throw new RuntimeException("Failed to serialize authorizer event", e);
        }
    }

    private ObjectNode buildRequestContext(String connectionId, String routeKey, String eventType,
                                           String apiId, String stageName, String region,
                                           long connectedAt, String sourceIp, String userAgent) {
        ObjectNode ctx = objectMapper.createObjectNode();

        ctx.put("routeKey", routeKey);
        ctx.put("eventType", eventType);

        String extendedRequestId = UUID.randomUUID().toString();
        ctx.put("extendedRequestId", extendedRequestId);

        long now = System.currentTimeMillis();
        ctx.put("requestTime", formatRequestTime(now));
        ctx.put("messageDirection", "IN");
        ctx.put("stage", stageName);
        ctx.put("connectedAt", connectedAt);
        ctx.put("requestTimeEpoch", now);

        ObjectNode identity = ctx.putObject("identity");
        identity.put("sourceIp", sourceIp != null ? sourceIp : "127.0.0.1");
        identity.put("userAgent", userAgent != null ? userAgent : "");

        String requestId = UUID.randomUUID().toString();
        ctx.put("requestId", requestId);
        ctx.put("domainName", buildDomainName(apiId, region));
        ctx.put("connectionId", connectionId);
        ctx.put("apiId", apiId);

        return ctx;
    }

    /**
     * Sets {@code requestContext.authorizer}, what the connection's {@code $connect} authorizer returned, which AWS
     * gives every event of the connection. Returns the node, or null when the connection has no authorizer.
     */
    private static ObjectNode putAuthorizer(ObjectNode requestContext, Map<String, String> authorizer) {
        if (authorizer == null) {
            return null;
        }
        ObjectNode node = requestContext.putObject("authorizer");
        authorizer.forEach(node::put);
        return node;
    }

    private void putHeaders(ObjectNode event, Map<String, List<String>> headers) {
        if (headers != null && !headers.isEmpty()) {
            ObjectNode headersNode = event.putObject("headers");
            for (Map.Entry<String, List<String>> entry : headers.entrySet()) {
                if (entry.getValue() != null && !entry.getValue().isEmpty()) {
                    headersNode.put(entry.getKey(), entry.getValue().get(0));
                }
            }
        } else {
            event.putNull("headers");
        }
    }

    private void putMultiValueHeaders(ObjectNode event, Map<String, List<String>> headers) {
        if (headers != null && !headers.isEmpty()) {
            ObjectNode mvHeaders = event.putObject("multiValueHeaders");
            for (Map.Entry<String, List<String>> entry : headers.entrySet()) {
                if (entry.getValue() != null && !entry.getValue().isEmpty()) {
                    ArrayNode arr = mvHeaders.putArray(entry.getKey());
                    for (String val : entry.getValue()) {
                        arr.add(val);
                    }
                }
            }
        } else {
            event.putNull("multiValueHeaders");
        }
    }

    private void putQueryStringParameters(ObjectNode event, Map<String, List<String>> queryParams) {
        if (queryParams != null && !queryParams.isEmpty()) {
            ObjectNode qsp = event.putObject("queryStringParameters");
            for (Map.Entry<String, List<String>> entry : queryParams.entrySet()) {
                if (entry.getValue() != null && !entry.getValue().isEmpty()) {
                    qsp.put(entry.getKey(), entry.getValue().get(0));
                }
            }
        } else {
            event.putNull("queryStringParameters");
        }
    }

    private void putMultiValueQueryStringParameters(ObjectNode event, Map<String, List<String>> queryParams) {
        if (queryParams != null && !queryParams.isEmpty()) {
            ObjectNode mvQsp = event.putObject("multiValueQueryStringParameters");
            for (Map.Entry<String, List<String>> entry : queryParams.entrySet()) {
                if (entry.getValue() != null && !entry.getValue().isEmpty()) {
                    ArrayNode arr = mvQsp.putArray(entry.getKey());
                    for (String val : entry.getValue()) {
                        arr.add(val);
                    }
                }
            }
        } else {
            event.putNull("multiValueQueryStringParameters");
        }
    }

    private void putStageVariables(ObjectNode event, Map<String, String> stageVariables) {
        if (stageVariables != null && !stageVariables.isEmpty()) {
            ObjectNode svNode = event.putObject("stageVariables");
            stageVariables.forEach(svNode::put);
        } else {
            event.putNull("stageVariables");
        }
    }

    private String buildDomainName(String apiId, String region) {
        return AwsEndpoints.executeApiHost(apiId, region);
    }

    String buildMethodArn(String region, String apiId, String stageName) {
        return AwsArnUtils.Arn.of("execute-api", region, regionResolver.getAccountId(),
                apiId + "/" + stageName + "/$connect").toString();
    }

    private String formatRequestTime(long epochMillis) {
        ZonedDateTime time = ZonedDateTime.ofInstant(
                Instant.ofEpochMilli(epochMillis), ZoneOffset.UTC);
        return REQUEST_TIME_FORMATTER.format(time);
    }
}
