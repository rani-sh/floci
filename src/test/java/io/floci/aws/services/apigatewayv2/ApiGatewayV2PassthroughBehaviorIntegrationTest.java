package io.floci.aws.services.apigatewayv2;

import io.floci.aws.testing.AwsTestClients;
import io.floci.aws.testing.RestAssuredJsonUtils;
import io.quarkus.test.junit.QuarkusTest;
import io.restassured.specification.RequestSpecification;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import software.amazon.awssdk.http.apache5.Apache5HttpClient;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.apigatewayv2.ApiGatewayV2Client;
import software.amazon.awssdk.services.apigatewayv2.model.PassthroughBehavior;

import java.util.Map;

import static io.restassured.RestAssured.given;
import static org.hamcrest.Matchers.equalTo;
import static org.hamcrest.Matchers.nullValue;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

/**
 * A WebSocket integration keeps its {@code PassthroughBehavior} through create, get, list and update, and an update
 * that leaves it out keeps it, so a Terraform plan of an integration that sets it shows no change. AWS supports the
 * setting only for WebSocket APIs, so an HTTP API's integration keeps none, as before.
 */
@QuarkusTest
class ApiGatewayV2PassthroughBehaviorIntegrationTest {

    private static final String FUNCTION = "arn:aws:lambda:us-east-1:000000000000:function:target";

    private ApiGatewayV2Client client;
    private String apiId;

    @BeforeAll
    static void configureRestAssured() {
        RestAssuredJsonUtils.configureAwsContentTypes();
    }

    @BeforeEach
    void createApi() {
        client = AwsTestClients.create(ApiGatewayV2Client.builder(), "test", Region.US_EAST_1,
                Apache5HttpClient.builder());
        apiId = client.createApi(b -> b.name("passthrough-behavior").protocolType("WEBSOCKET")
                .routeSelectionExpression("$request.body.action")).apiId();
    }

    @AfterEach
    void deleteApi() {
        try {
            if (apiId != null) {
                client.deleteApi(b -> b.apiId(apiId));
            }
        } finally {
            client.close();
        }
    }

    @Test
    void sdkCreateGetListAndUpdateKeepPassthroughBehavior() {
        String integrationId = client.createIntegration(b -> b.apiId(apiId).integrationType("AWS_PROXY")
                        .integrationUri(FUNCTION).integrationMethod("POST")
                        .passthroughBehavior(PassthroughBehavior.NEVER))
                .integrationId();

        assertEquals(PassthroughBehavior.NEVER,
                client.getIntegration(b -> b.apiId(apiId).integrationId(integrationId)).passthroughBehavior());
        assertEquals(PassthroughBehavior.NEVER,
                client.getIntegrations(b -> b.apiId(apiId)).items().getFirst().passthroughBehavior());
        assertEquals(PassthroughBehavior.NEVER, client.updateIntegration(b -> b.apiId(apiId)
                .integrationId(integrationId).integrationMethod("POST")).passthroughBehavior());
        assertEquals(PassthroughBehavior.WHEN_NO_TEMPLATES, client.updateIntegration(b -> b.apiId(apiId)
                .integrationId(integrationId).passthroughBehavior(PassthroughBehavior.WHEN_NO_TEMPLATES))
                .passthroughBehavior());
    }

    @Test
    void anIntegrationThatSetsNoneReturnsNone() {
        String integrationId = client.createIntegration(b -> b.apiId(apiId).integrationType("AWS_PROXY")
                .integrationUri(FUNCTION).integrationMethod("POST")).integrationId();

        assertNull(client.getIntegration(b -> b.apiId(apiId).integrationId(integrationId)).passthroughBehavior());
    }

    @Test
    void anHttpApiIntegrationDoesNotKeepIt() {
        String httpApiId = client.createApi(b -> b.name("passthrough-behavior-http").protocolType("HTTP")).apiId();
        try {
            String integrationId = client.createIntegration(b -> b.apiId(httpApiId).integrationType("AWS_PROXY")
                    .integrationUri(FUNCTION).payloadFormatVersion("2.0")
                    .passthroughBehavior(PassthroughBehavior.NEVER)).integrationId();
            client.updateIntegration(b -> b.apiId(httpApiId).integrationId(integrationId)
                    .passthroughBehavior(PassthroughBehavior.WHEN_NO_TEMPLATES));

            assertNull(client.getIntegration(b -> b.apiId(httpApiId).integrationId(integrationId))
                    .passthroughBehavior());
        } finally {
            client.deleteApi(b -> b.apiId(httpApiId));
        }
    }

    @Test
    void json11CreateGetAndUpdateKeepPassthroughBehavior() {
        String integrationId = jsonRequest("CreateIntegration")
                .body(Map.of("ApiId", apiId, "IntegrationType", "AWS_PROXY", "IntegrationUri", FUNCTION,
                        "IntegrationMethod", "POST", "PassthroughBehavior", "NEVER"))
                .when().post("/")
                .then().statusCode(201)
                .body("PassthroughBehavior", equalTo("NEVER"))
                .extract().path("IntegrationId");

        jsonRequest("UpdateIntegration")
                .body(Map.of("ApiId", apiId, "IntegrationId", integrationId, "IntegrationMethod", "POST"))
                .when().post("/")
                .then().statusCode(200)
                .body("PassthroughBehavior", equalTo("NEVER"));

        jsonRequest("GetIntegration")
                .body(Map.of("ApiId", apiId, "IntegrationId", integrationId))
                .when().post("/")
                .then().statusCode(200)
                .body("PassthroughBehavior", equalTo("NEVER"))
                .body("TemplateSelectionExpression", nullValue());
    }

    private RequestSpecification jsonRequest(String action) {
        return given().contentType("application/x-amz-json-1.1")
                .header("X-Amz-Target", "AmazonApiGatewayV2." + action)
                .header("Authorization", "AWS4-HMAC-SHA256 Credential=test/20261111/us-east-1/apigatewayv2/aws4_request");
    }
}
