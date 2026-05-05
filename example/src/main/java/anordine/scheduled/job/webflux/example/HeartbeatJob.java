package anordine.scheduled.job.webflux.example;

import anordine.scheduled.job.webflux.AbstractScheduledJob;
import java.time.Duration;
import java.time.Instant;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.core.env.Environment;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

@Component
class HeartbeatJob extends AbstractScheduledJob {

    private static final Logger log = LoggerFactory.getLogger(HeartbeatJob.class);

    private final JobRunHistory history;

    HeartbeatJob(Environment environment, JobRunHistory history) {
        super(environment);
        this.history = history;
    }

    @Override
    public Mono<Void> execute() {
        return Mono.delay(Duration.ofMillis(250))
                .doOnSubscribe(subscription -> log.info("Heartbeat job subscribed"))
                .doOnSuccess(ignored -> history.record("heartbeat-job", Instant.now()))
                .then();
    }
}
