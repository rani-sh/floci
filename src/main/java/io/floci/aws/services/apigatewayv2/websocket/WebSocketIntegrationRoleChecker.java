package io.floci.aws.services.apigatewayv2.websocket;

import com.fasterxml.jackson.databind.JsonNode;
import io.floci.aws.core.common.AwsArnUtils;
import io.floci.aws.core.common.AwsRegions;
import io.floci.aws.core.common.RegionResolver;
import io.floci.aws.core.common.RequestChecks;
import io.floci.aws.core.common.ResolvedServiceCatalog;
import io.floci.aws.core.common.ServicePrincipals;
import io.floci.aws.services.iam.IamAuthorizedActions;
import io.floci.aws.services.iam.ServiceRoleAuthorizer;
import io.floci.aws.services.iam.ServiceRoleAuthorizer.Permission;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import org.jboss.logging.Logger;

import java.util.List;
import java.util.Optional;

/**
 * Checks the role an {@code AWS} service integration of a WebSocket route names as its {@code credentialsArn}: the
 * role has to trust {@code apigateway.amazonaws.com} and be allowed what the service call needs, the checks the same
 * request made directly needs ({@link RequestChecks}). Only with IAM enforcement on, as
 * {@link ServiceRoleAuthorizer} decides.
 */
@ApplicationScoped
public class WebSocketIntegrationRoleChecker {

    private static final Logger LOG = Logger.getLogger(WebSocketIntegrationRoleChecker.class);

    private final ServiceRoleAuthorizer roleAuthorizer;
    private final RegionResolver regionResolver;
    private final ResolvedServiceCatalog serviceCatalog;

    @Inject
    public WebSocketIntegrationRoleChecker(ServiceRoleAuthorizer roleAuthorizer, RegionResolver regionResolver,
                                           ResolvedServiceCatalog serviceCatalog) {
        this.roleAuthorizer = roleAuthorizer;
        this.regionResolver = regionResolver;
        this.serviceCatalog = serviceCatalog;
    }

    /**
     * Why {@code roleArn} may not make the call, or empty when it may.
     *
     * @param apiRegion     the API's Region, for the execute-api source ARN
     * @param serviceRegion the Region the integration URI names, where the call goes
     * @param service       the service the integration URI names by its endpoint prefix, e.g. {@code monitoring}
     * @param action        the operation the call makes
     * @param request       the call's request members, which name the resources it acts on
     * @param route         the request the route serves, for the source ARN, or null
     */
    public Optional<String> refusal(String roleArn, String apiRegion, String serviceRegion, String service,
                                    String action, JsonNode request, WebSocketRequestContext route) {
        String accountId = regionResolver.getAccountId();
        String namespace = serviceCatalog.canonicalCredentialScope(service);
        String sourceArn = route == null ? null : AwsArnUtils.Arn.of("execute-api", apiRegion, accountId,
                route.apiId() + "/" + route.stage() + "/" + route.routeKey()).toString();
        return roleAuthorizer.refusal(roleArn, accountId, ServicePrincipals.of("apigateway"), sourceArn,
                permissions(namespace, action, request, serviceRegion, accountId));
    }

    /** The checks a direct request would need, or the action on {@code *} for one the tables do not read. */
    private static List<Permission> permissions(String namespace, String action, JsonNode request, String region,
                                                String accountId) {
        List<RequestChecks.Check> checks;
        try {
            checks = RequestChecks.of(namespace + ":" + action, request, AwsRegions.partitionFor(region), region,
                    accountId, null);
        } catch (RuntimeException e) {
            LOG.debugv("Could not read what {0}:{1} acts on, so it is checked on *: {2}",
                    namespace, action, e.getMessage());
            checks = List.of();
        }
        if (checks.isEmpty()) {
            return List.of(new Permission(IamAuthorizedActions.actionFor(namespace, action), "*"));
        }
        return checks.stream().map(check -> new Permission(check.action(), check.resource())).toList();
    }
}
