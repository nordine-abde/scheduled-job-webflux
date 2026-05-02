package anordine.scheduled.job.webflux;

import java.time.Duration;
import java.time.ZonedDateTime;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import reactor.core.Disposable;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

class JobExecutionPipelineFactoryTest {

    private final JobExecutionPipelineFactory factory = new JobExecutionPipelineFactory();

    @Test
    void serializedPolicyQueuesTicksWhileRunIsActive() throws InterruptedException {
        TrackingJob job = new TrackingJob(3, Duration.ofMillis(75));
        CountDownLatch pipelineFinished = new CountDownLatch(1);
        ZonedDateTime tick = ZonedDateTime.now();

        Disposable subscription = factory.build(
                        job,
                        "serialized-job",
                        Flux.just(tick, tick.plusSeconds(1), tick.plusSeconds(2)),
                        RunPolicy.SERIALIZED
                )
                .doFinally(signalType -> pipelineFinished.countDown())
                .subscribe();

        try {
            assertTrue(job.awaitExecutions(2, TimeUnit.SECONDS));
            assertTrue(pipelineFinished.await(2, TimeUnit.SECONDS));
            assertEquals(3, job.executionCount());
            assertEquals(1, job.maxConcurrentExecutions());
        } finally {
            subscription.dispose();
        }
    }

    @Test
    void atMostOncePolicyDropsTicksWhileRunIsActive() throws InterruptedException {
        TrackingJob job = new TrackingJob(1, Duration.ofMillis(75));
        CountDownLatch pipelineFinished = new CountDownLatch(1);
        ZonedDateTime tick = ZonedDateTime.now();

        Disposable subscription = factory.build(
                        job,
                        "drop-job",
                        Flux.just(tick, tick.plusSeconds(1), tick.plusSeconds(2)),
                        RunPolicy.AT_MOST_ONCE_DROP_WHILE_RUNNING
                )
                .doFinally(signalType -> pipelineFinished.countDown())
                .subscribe();

        try {
            assertTrue(job.awaitExecutions(2, TimeUnit.SECONDS));
            assertTrue(pipelineFinished.await(2, TimeUnit.SECONDS));
            assertEquals(1, job.executionCount());
            assertEquals(1, job.maxConcurrentExecutions());
        } finally {
            subscription.dispose();
        }
    }

    private static final class TrackingJob implements ScheduledJob {

        private final Duration duration;
        private final CountDownLatch completionLatch;
        private final AtomicInteger executionCount = new AtomicInteger();
        private final AtomicInteger activeExecutions = new AtomicInteger();
        private final AtomicInteger maxConcurrentExecutions = new AtomicInteger();

        private TrackingJob(int expectedExecutions, Duration duration) {
            this.duration = duration;
            this.completionLatch = new CountDownLatch(expectedExecutions);
        }

        @Override
        public Mono<Void> execute() {
            return Mono.defer(() -> {
                executionCount.incrementAndGet();

                int concurrentExecutions = activeExecutions.incrementAndGet();
                maxConcurrentExecutions.accumulateAndGet(concurrentExecutions, Math::max);

                return Mono.delay(duration)
                        .doOnTerminate(() -> {
                            activeExecutions.decrementAndGet();
                            completionLatch.countDown();
                        })
                        .then();
            });
        }

        @Override
        public String getCronExpression() {
            return "0 * * * * *";
        }

        private boolean awaitExecutions(long timeout, TimeUnit unit) throws InterruptedException {
            return completionLatch.await(timeout, unit);
        }

        private int executionCount() {
            return executionCount.get();
        }

        private int maxConcurrentExecutions() {
            return maxConcurrentExecutions.get();
        }
    }
}
