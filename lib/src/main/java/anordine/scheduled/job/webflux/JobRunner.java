package anordine.scheduled.job.webflux;

import jakarta.annotation.PostConstruct;
import jakarta.annotation.PreDestroy;
import java.time.ZonedDateTime;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.ListableBeanFactory;
import reactor.core.Disposable;
import reactor.core.publisher.Flux;

public class JobRunner {

    private static final Logger log = LoggerFactory.getLogger(JobRunner.class);

    private final ListableBeanFactory beanFactory;
    private final CronTickSource cronTickSource;
    private final ScheduledJobProperties properties;
    private final JobExecutionPipelineFactory pipelineFactory;
    private final List<Disposable> subscriptions = new CopyOnWriteArrayList<>();
    private final AtomicBoolean started = new AtomicBoolean(false);

    public JobRunner(
            ListableBeanFactory beanFactory,
            CronTickSource cronTickSource,
            ScheduledJobProperties properties,
            JobExecutionPipelineFactory pipelineFactory
    ) {
        this.beanFactory = beanFactory;
        this.cronTickSource = cronTickSource;
        this.properties = properties;
        this.pipelineFactory = pipelineFactory;
    }

    @PostConstruct
    public void startJobs() {
        if (!started.compareAndSet(false, true)) {
            return;
        }

        Map<String, ScheduledJob> jobs = beanFactory.getBeansOfType(ScheduledJob.class);
        log.info("Starting scheduled job runner for {} job(s)", jobs.size());

        for (Map.Entry<String, ScheduledJob> entry : jobs.entrySet()) {
            String jobName = entry.getKey();
            ScheduledJob job = entry.getValue();
            String cronExpression = job.getCronExpression();

            cronTickSource.validate(cronExpression, jobName);

            Flux<ZonedDateTime> ticks = cronTickSource.ticks(cronExpression, jobName);
            Disposable subscription = pipelineFactory
                    .build(job, jobName, ticks, properties.getRunPolicy())
                    .subscribe(
                            tick -> log.debug("Job '{}' completed for tick {}", jobName, tick),
                            error -> log.error("Unexpected error in cron pipeline for job '{}'", jobName, error)
                    );

            subscriptions.add(subscription);
            log.info(
                    "Scheduled job '{}' with cron '{}' and policy {}",
                    jobName,
                    cronExpression,
                    properties.getRunPolicy()
            );
        }
    }

    @PreDestroy
    public void shutdown() {
        if (!started.compareAndSet(true, false)) {
            return;
        }

        log.info("Shutting down scheduled job runner");
        subscriptions.forEach(Disposable::dispose);
        subscriptions.clear();
    }
}
