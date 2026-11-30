package io.floci.aws.services.apigatewayv2.websocket;

import io.floci.aws.services.apigatewayv2.proxy.ContextValueResolver;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.TreeMap;

/**
 * A WebSocket integration's {@code RequestParameters}, which map in the REST API way: the key names what the
 * integration request gets, {@code integration.request.header.<name>} or
 * {@code integration.request.querystring.<name>}, and the value where it comes from, a static {@code 'value'},
 * {@code context.<name>}, {@code stageVariables.<name>} or {@code route.request.body.<JSONPath>}.
 *
 * <p>A {@code route.request.header} or {@code route.request.querystring} source is the {@code $connect}
 * handshake's, which a later message does not carry. It, an unknown source and a source that resolves to nothing
 * leave the parameter unset, as a REST API's mapping does.
 */
final class WebSocketRequestParameters {

    private static final String HEADER = "integration.request.header.";
    private static final String QUERYSTRING = "integration.request.querystring.";
    private static final String CONTEXT = "context.";
    private static final String STAGE_VARIABLES = "stageVariables.";
    private static final String BODY = "route.request.body.";

    /**
     * The mapped headers, case-insensitive like HTTP header names, and query string parameters.
     */
    record Mapped(Map<String, String> headers, Map<String, String> querystring) {
    }

    private WebSocketRequestParameters() {
    }

    static Mapped apply(Map<String, String> requestParameters, WebSocketRequestContext request,
                        Map<String, String> stageVariables, ContextValueResolver valueResolver) {
        Map<String, String> headers = new TreeMap<>(String.CASE_INSENSITIVE_ORDER);
        Map<String, String> querystring = new LinkedHashMap<>();
        if (requestParameters == null) {
            return new Mapped(headers, querystring);
        }
        for (Map.Entry<String, String> parameter : requestParameters.entrySet()) {
            String destination = parameter.getKey();
            String value = resolve(parameter.getValue(), request, stageVariables, valueResolver);
            if (value == null) {
                continue;
            }
            if (destination.startsWith(HEADER)) {
                headers.put(destination.substring(HEADER.length()), value);
            } else if (destination.startsWith(QUERYSTRING)) {
                querystring.put(destination.substring(QUERYSTRING.length()), value);
            }
        }
        return new Mapped(headers, querystring);
    }

    static String resolve(String source, WebSocketRequestContext request, Map<String, String> stageVariables,
                          ContextValueResolver valueResolver) {
        if (source == null) {
            return null;
        }
        if (source.length() >= 2 && source.startsWith("'") && source.endsWith("'")) {
            return source.substring(1, source.length() - 1);
        }
        if (source.startsWith(STAGE_VARIABLES)) {
            return stageVariables != null ? stageVariables.get(source.substring(STAGE_VARIABLES.length())) : null;
        }
        if (request == null) {
            return null;
        }
        if (source.startsWith(CONTEXT)) {
            return contextValue(request.variables(), source.substring(CONTEXT.length()));
        }
        if (source.startsWith(BODY)) {
            return valueResolver.jsonPath(request.body(), source.substring(BODY.length()));
        }
        return null;
    }

    private static String contextValue(Map<String, Object> variables, String path) {
        Object current = variables;
        for (String segment : path.split("\\.")) {
            if (!(current instanceof Map<?, ?> map)) {
                return null;
            }
            current = map.get(segment);
        }
        return current == null || current instanceof Map<?, ?> ? null : current.toString();
    }
}
