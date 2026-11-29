package io.floci.aws.services.apigatewayv2.websocket;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.floci.aws.core.common.RegionResolver;
import io.floci.aws.core.common.ResolvedServiceCatalog;
import io.floci.aws.core.common.ServicePrincipals;
import io.floci.aws.services.iam.ServiceRoleAuthorizer;
import io.floci.aws.services.iam.ServiceRoleAuthorizer.Permission;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * The role of a WebSocket route's service integration is checked for what the same request made directly needs, as
 * {@code apigateway.amazonaws.com} for the route's execute-api ARN.
 */
class WebSocketIntegrationRoleCheckerTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final String ROLE = "arn:aws:iam::000000000000:role/route-to-sns";
    private static final String TOPIC = "arn:aws:sns:us-east-1:000000000000:events.fifo";
    private static final WebSocketRequestContext MESSAGE = new WebSocketRequestContext("conn-1", "SendEvent",
            "MESSAGE", "api", "default", "api.execute-api.us-east-1.amazonaws.com", "req-1", "ext-1", "msg-1",
            1000L, 2000L, "127.0.0.1", "test-client", "{}", Map.of());

    private ServiceRoleAuthorizer roles;
    private ResolvedServiceCatalog catalog;
    private WebSocketIntegrationRoleChecker checker;

    @BeforeEach
    void setUp() {
        roles = mock(ServiceRoleAuthorizer.class);
        when(roles.refusal(any(), any(), any(), any(), anyList())).thenReturn(Optional.empty());
        RegionResolver regions = mock(RegionResolver.class);
        when(regions.getAccountId()).thenReturn("000000000000");
        catalog = mock(ResolvedServiceCatalog.class);
        when(catalog.canonicalCredentialScope(anyString())).thenAnswer(invocation -> invocation.getArgument(0));
        checker = new WebSocketIntegrationRoleChecker(roles, regions, catalog);
    }

    @Test
    void theRoleNeedsTheActionOnTheResourceTheRequestNames() {
        ObjectNode request = MAPPER.createObjectNode().put("TopicArn", TOPIC).put("Message", "m");
        when(roles.refusal(any(), any(), any(), any(), anyList())).thenReturn(Optional.of("not allowed"));

        Optional<String> refusal = checker.refusal(ROLE, "us-east-1", "us-east-1", "sns", "Publish", request, MESSAGE);

        assertEquals(Optional.of("not allowed"), refusal);
        assertEquals(List.of(new Permission("sns:Publish", TOPIC)), permissionsChecked(ROLE,
                "arn:aws:execute-api:us-east-1:000000000000:api/default/SendEvent"));
    }

    @Test
    void theServiceIsCheckedUnderItsIamNamespace() {
        when(catalog.canonicalCredentialScope("monitoring")).thenReturn("cloudwatch");

        checker.refusal(ROLE, "us-east-1", "us-east-1", "monitoring", "PutMetricData",
                MAPPER.createObjectNode().put("Namespace", "app"), null);

        List<Permission> permissions = permissionsChecked(ROLE, null);
        assertEquals("cloudwatch:PutMetricData", permissions.getFirst().action());
    }

    @SuppressWarnings("unchecked")
    private List<Permission> permissionsChecked(String role, String sourceArn) {
        ArgumentCaptor<List<Permission>> permissions = ArgumentCaptor.forClass(List.class);
        verify(roles).refusal(eq(role), eq("000000000000"), eq(ServicePrincipals.of("apigateway")), eq(sourceArn),
                permissions.capture());
        return permissions.getValue();
    }
}
