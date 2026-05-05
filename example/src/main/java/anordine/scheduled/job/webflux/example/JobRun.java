package anordine.scheduled.job.webflux.example;

import java.time.Instant;

record JobRun(String jobName, Instant completedAt) {
}
