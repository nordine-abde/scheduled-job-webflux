package anordine.scheduled.job.webflux;

import reactor.core.publisher.Mono;

public interface ScheduledJob {

    Mono<Void> execute();

    String getCronExpression();
}
