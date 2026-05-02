package anordine.scheduled.job.webflux;

import com.cronutils.model.Cron;
import com.cronutils.model.CronType;
import com.cronutils.model.definition.CronDefinitionBuilder;
import com.cronutils.model.time.ExecutionTime;
import com.cronutils.parser.CronParser;
import java.time.Clock;
import java.time.Duration;
import java.time.ZonedDateTime;
import java.util.Objects;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

public class CronFlux implements CronTickSource {

    private static final Logger log = LoggerFactory.getLogger(CronFlux.class);

    private final CronParser parser =
            new CronParser(CronDefinitionBuilder.instanceDefinitionFor(CronType.SPRING));
    private final Clock clock;

    public CronFlux() {
        this(Clock.systemDefaultZone());
    }

    CronFlux(Clock clock) {
        this.clock = Objects.requireNonNull(clock, "clock");
    }

    @Override
    public void validate(String cronExpression, String jobName) {
        try {
            Cron cron = parser.parse(cronExpression);
            cron.validate();

            ExecutionTime executionTime = ExecutionTime.forCron(cron);
            executionTime.nextExecution(ZonedDateTime.now(clock)).orElseThrow(() ->
                    new IllegalArgumentException("No future execution for cron: " + cronExpression));
        } catch (Exception exception) {
            throw new IllegalArgumentException(
                    "Invalid cron for job '" + jobName + "': " + cronExpression,
                    exception
            );
        }
    }

    @Override
    public Flux<ZonedDateTime> ticks(String cronExpression, String jobName) {
        Cron cron = parser.parse(cronExpression);
        cron.validate();
        ExecutionTime executionTime = ExecutionTime.forCron(cron);

        return Flux.defer(() -> Mono.fromCallable(() -> nextDelay(executionTime, cronExpression, jobName)))
                .flatMap(wait -> Mono.delay(wait).thenReturn(ZonedDateTime.now(clock)))
                .repeat();
    }

    private Duration nextDelay(ExecutionTime executionTime, String cronExpression, String jobName) {
        ZonedDateTime now = ZonedDateTime.now(clock);
        ZonedDateTime next = executionTime.nextExecution(now).orElseThrow(() ->
                new IllegalStateException("No next execution found for cron expression: " + cronExpression));
        log.debug("Next execution for job '{}' is at {}", jobName, next);
        Duration wait = Duration.between(now, next);
        return wait.isNegative() ? Duration.ZERO : wait;
    }
}
