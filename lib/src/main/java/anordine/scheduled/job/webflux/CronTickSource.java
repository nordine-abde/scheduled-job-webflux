package anordine.scheduled.job.webflux;

import java.time.ZonedDateTime;
import reactor.core.publisher.Flux;

public interface CronTickSource {

    void validate(String cronExpression, String jobName);

    Flux<ZonedDateTime> ticks(String cronExpression, String jobName);
}
