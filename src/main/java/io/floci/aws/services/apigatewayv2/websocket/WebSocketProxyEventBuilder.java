package io.floci.aws.services.apigatewayv2.websocket;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ArrayNode;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.floci.aws.core.common.AwsArnUtils;
import io.floci.aws.core.common.AwsEndpoints;
import io.floci.aws.core.common.RegionResolver;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import org.jboss.logging.Logger;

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
     */
    public String buildConnectEvent(String connectionId, String apiId, String stageName,
                                    String region, long connectedAt,
                                    Map<String, List<String>> headers,
                                    Map<String, List<String>> queryParams,
                                    String sourceIp, String userAgent,
                                    Map<String, String> stageVariables,
                                    Map<String, Object> authorizerContext) {
        ObjectNode event = objectMapper.createObjectNode();

        putHeaders(event, headers);
        putMultiValueHeaders(event, headers);
        putQueryStringParameters(event, queryParams);
        putMultiValueQueryStringParameters(event, queryParams);
        putStageVariables(event, stageVariables);

        event.set("requestContext", requestContext(new WebSocketRequestContext(connectionId, "$connect", "CONNECT",
                apiId, stageName, buildDomainName(apiId, region), UUID.randomUUID().toString(),
                UUID.randomUUID().toString(), null, connectedAt, System.currentTimeMillis(), sourceIp, userAgent, null,
                authorizerContext)));

        event.put("isBase64Encoded", false);

        try {
            return objectMapper.writeValueAsString(event);
        } catch (Exception e) {
            throw new RuntimeException("Failed to serialize CONNECT proxy event", e);
        }
    }

    /**
     * Build a MESSAGE event for a request whose {@code requestContext} a non-proxy integration's templates read too.
     *
     * @param isBase64Encoded true if the body is base64-encoded binary data
     */
    public String buildMessageEvent(WebSocketRequestContext request, Map<String, String> stageVariables,
                                    boolean isBase64Encoded) {
        ObjectNode event = objectMapper.createObjectNode();
        event.set("requestContext", requestContext(request));

        if (request.body() != null) {
            event.put("body", request.body());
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
     * @param authorizerContext what the {@code $connect} authorizer returned for the connection, or null
     */
    public String buildDisconnectEvent(String connectionId, String apiId, String stageName,
                                       String region, long connectedAt,
                                       String sourceIp, String userAgent,
                                       Map<String, String> stageVariables,
                                       Map<String, Object> authorizerContext) {
        ObjectNode event = objectMapper.createObjectNode();

        event.set("requestContext", requestContext(new WebSocketRequestContext(connectionId, "$disconnect",
                "DISCONNECT", apiId, stageName, buildDomainName(apiId, region), UUID.randomUUID().toString(),
                UUID.randomUUID().toString(), null, connectedAt, System.currentTimeMillis(), sourceIp, userAgent, null,
                authorizerContext)));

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

    private ObjectNode requestContext(WebSocketRequestContext request) {
        return objectMapper.valueToTree(request.variables());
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

    static String formatRequestTime(long epochMillis) {
        ZonedDateTime time = ZonedDateTime.ofInstant(
                Instant.ofEpochMilli(epochMillis), ZoneOffset.UTC);
        return REQUEST_TIME_FORMATTER.format(time);
    }
}
