package io.floci.aws.services.scheduler;

import io.floci.aws.config.EmulatorConfig;
import io.floci.aws.core.common.RequestScopes;
import io.floci.aws.services.sns.SnsService;
import io.floci.aws.services.sns.model.Topic;
import io.floci.aws.services.sqs.SqsService;
import io.floci.aws.services.sqs.model.Message;
import io.floci.aws.services.stepfunctions.StepFunctionsService;
import io.floci.aws.testing.AwsTestClients;
import io.floci.aws.testing.IamEnforcementProfile;
import io.floci.aws.testing.PartitionCleanup;
import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.TestProfile;
import jakarta.inject.Inject;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import software.amazon.awssdk.regions.Region;
import software.amazon.awssdk.services.iam.IamClient;

import java.util.List;
import java.util.Map;
import java.util.UUID;

import static io.floci.aws.services.scheduler.SchedulerTestHarness.REGION;
import static io.floci.aws.services.scheduler.SchedulerTestHarness.attribute;
import static io.floci.aws.services.scheduler.SchedulerTestHarness.createRole;
import static io.floci.aws.services.scheduler.SchedulerTestHarness.deniedPattern;
import static io.floci.aws.services.scheduler.SchedulerTestHarness.queueArn;
import static io.floci.aws.services.scheduler.SchedulerTestHarness.trust;
import static io.floci.aws.services.scheduler.SchedulerTestHarness.uniqueName;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * With IAM enforcement on, a templated target (an SQS queue, a Lambda function, an SNS topic, a state machine, an
 * event bus) is called as the schedule's role, as an ECS or universal target is: the role has to trust Scheduler and
 * be allowed the call the target makes, such as {@code sqs:SendMessage}, {@code lambda:InvokeFunction} or
 * {@code sns:Publish}. A refusal reaches the dead-letter queue with the target service's access denied error, and a
 * role that does not trust Scheduler calls nothing.
 */
@QuarkusTest
@TestProfile(IamEnforcementProfile.class)
class SchedulerTemplatedExecutionRoleIntegrationTest {

    private static final String ACCOUNT = "000000000000";
    private static final String SCHEDULER = "scheduler.amazonaws.com";

    private static IamClient iam;

    @Inject
    ScheduleInvoker scheduleInvoker;

    @Inject
    SchedulerService schedulerService;

    @Inject
    SqsService sqsService;

    @Inject
    SnsService snsService;

    @Inject
    StepFunctionsService stepFunctionsService;

    @Inject
    EmulatorConfig config;

    @RegisterExtension
    final PartitionCleanup cleanup = new PartitionCleanup();

    private SchedulerTestHarness harness;

    @BeforeEach
    void openClients() {
        harness = new SchedulerTestHarness(schedulerService, scheduleInvoker, sqsService, config);
        if (iam == null) {
            iam = AwsTestClients.create(IamClient.builder(), ACCOUNT, Region.AWS_GLOBAL);
        }
    }

    @AfterEach
    void cleanUpSchedules() {
        harness.cleanUp();
    }

    @AfterAll
    static void closeClients() {
        iam.close();
    }

    @ParameterizedTest
    @CsvSource({
            "sqs,AccessDenied,sqs:sendmessage",
            "lambda,AccessDeniedException,lambda:InvokeFunction",
            "sns,AuthorizationError,SNS:Publish",
            "states,AccessDeniedException,states:StartExecution",
            "events,AccessDeniedException,events:PutEvents"})
    void roleWithoutThePermission_sendsTheServicesAccessDeniedToTheDeadLetterQueue(String service, String code,
                                                                                  String spelled) {
        String dlqName = uniqueName("sched-tpl-dlq");
        String dlqUrl = harness.createQueue(dlqName);
        String roleName = "sched-tpl-role-" + UUID.randomUUID().toString().substring(0, 8);
        String roleArn = createRole(iam, cleanup, roleName, trust(SCHEDULER, null),
                "{\"Effect\":\"Allow\",\"Action\":\"sqs:SendMessage\",\"Resource\":\"" + queueArn(dlqName) + "\"}");
        String targetArn = target(service);

        harness.fireOnce(targetArn, roleArn, "{\"probe\":true}", dlqName);

        Message record = harness.deadLetter(dlqUrl);
        assertEquals(code, attribute(record, "ERROR_CODE"));
        assertEquals("0", attribute(record, "RETRY_ATTEMPTS"));
        String message = attribute(record, "ERROR_MESSAGE");
        assertTrue(message.matches(deniedPattern(roleName, spelled, targetArn)), message);
    }

    @Test
    void roleAllowedToSend_deliversToTheQueue() {
        String queueName = uniqueName("sched-tpl-target");
        String queueUrl = harness.createQueue(queueName);
        String roleArn = createRole(iam, cleanup, "sched-tpl-role-" + UUID.randomUUID().toString().substring(0, 8),
                trust(SCHEDULER, null),
                "{\"Effect\":\"Allow\",\"Action\":\"sqs:SendMessage\",\"Resource\":\"" + queueArn(queueName) + "\"}");

        harness.fireOnce(queueArn(queueName), roleArn, "{\"probe\":true}", null);

        assertEquals(List.of("{\"probe\":true}"), sqsService.receiveMessage(queueUrl, 10, 30, 0, REGION).stream()
                .map(Message::getBody).toList());
    }

    @Test
    void roleNotTrustingScheduler_sendsNothingAndNoDeadLetter() {
        String queueName = uniqueName("sched-tpl-target");
        String queueUrl = harness.createQueue(queueName);
        String dlqName = uniqueName("sched-tpl-dlq");
        String dlqUrl = harness.createQueue(dlqName);
        String roleArn = createRole(iam, cleanup, "sched-tpl-role-" + UUID.randomUUID().toString().substring(0, 8),
                trust("events.amazonaws.com", null), "{\"Effect\":\"Allow\",\"Action\":\"*\",\"Resource\":\"*\"}");

        harness.fireOnce(queueArn(queueName), roleArn, "{\"probe\":true}", dlqName);

        assertEquals(0, sqsService.receiveMessage(queueUrl, 10, 30, 0, REGION).size());
        assertEquals(0, sqsService.receiveMessage(dlqUrl, 10, 30, 0, REGION).size());
    }

    private String target(String service) {
        return switch (service) {
            case "sqs" -> {
                String queueName = uniqueName("sched-tpl-target");
                harness.createQueue(queueName);
                yield queueArn(queueName);
            }
            case "lambda" -> "arn:aws:lambda:us-east-1:" + ACCOUNT + ":function:" + uniqueName("sched-tpl-fn");
            case "states" -> {
                String arn = RequestScopes.callAs(ACCOUNT, REGION, () -> stepFunctionsService.createStateMachine(
                        uniqueName("sched-tpl-sm"),
                        "{\"StartAt\":\"P\",\"States\":{\"P\":{\"Type\":\"Pass\",\"End\":true}}}",
                        "arn:aws:iam::" + ACCOUNT + ":role/sched-tpl-sm", "STANDARD", REGION, Map.of())
                        .getStateMachineArn());
                cleanup.register(() -> RequestScopes.runAs(ACCOUNT, REGION,
                        () -> stepFunctionsService.deleteStateMachine(arn)));
                yield arn;
            }
            case "events" -> "arn:aws:events:us-east-1:" + ACCOUNT + ":event-bus/default";
            case "sns" -> {
                Topic topic = snsService.createTopic(uniqueName("sched-tpl-topic"), Map.of(), Map.of(), REGION);
                cleanup.register(() -> snsService.deleteTopic(topic.getTopicArn(), REGION));
                yield topic.getTopicArn();
            }
            default -> throw new IllegalArgumentException(service);
        };
    }
}
