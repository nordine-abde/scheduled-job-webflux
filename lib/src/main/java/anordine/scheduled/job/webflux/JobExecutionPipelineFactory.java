package anordine.scheduled.job.webflux;

import java.time.Duration;
import java.time.Instant;
import java.time.ZonedDateTime;
import java.util.concurrent.atomic.AtomicBoolean;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

final class JobExecutionPipelineFactory {

    private static final Logger log = LoggerFactory.getLogger(JobExecutionPipelineFactory.class);

    Flux<ZonedDateTime> build(
            ScheduledJob job,
            String jobName,
            Flux<ZonedDateTime> ticks,
            RunPolicy policy
    ) {
        return switch (policy) {
            case SERIALIZED -> ticks.concatMap(tick -> executeTick(job, jobName, tick));
            case AT_MOST_ONCE_DROP_WHILE_RUNNING -> buildAtMostOncePipeline(job, jobName, ticks);
        };
    }

    private Flux<ZonedDateTime> buildAtMostOncePipeline(
            ScheduledJob job,
            String jobName,
            Flux<ZonedDateTime> ticks
    ) {
        AtomicBoolean running = new AtomicBoolean(false);

        return ticks.flatMap(tick -> {
            if (!running.compareAndSet(false, true)) {
                log.debug("Dropping tick for job '{}' at {} because a previous run is still active", jobName, tick);
                return Mono.empty();
            }

            return executeTick(job, jobName, tick)
                    .doFinally(signalType -> running.set(false));
        });
    }

    private Mono<ZonedDateTime> executeTick(ScheduledJob job, String jobName, ZonedDateTime tick) {
        return Mono.defer(() -> {
            Instant start = Instant.now();
            log.info("Job '{}' starting at {}", jobName, tick);

            return job.execute()
                    .doOnError(error -> log.error(
                            "Job '{}' failed at {}. Scheduling will continue.",
                            jobName,
                            tick,
                            error
                    ))
                    .onErrorResume(error -> Mono.empty())
                    .doFinally(signalType -> {
                        Duration duration = Duration.between(start, Instant.now());
                        log.info("Job '{}' finished with signal {} in {} ms", jobName, signalType, duration.toMillis());
                    })
                    .thenReturn(tick);
        });
    }
}
