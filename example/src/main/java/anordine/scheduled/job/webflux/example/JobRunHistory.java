package anordine.scheduled.job.webflux.example;

import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ConcurrentLinkedDeque;
import org.springframework.stereotype.Component;

@Component
class JobRunHistory {

    private static final int MAX_RUNS = 20;

    private final ConcurrentLinkedDeque<JobRun> runs = new ConcurrentLinkedDeque<>();

    void record(String jobName, Instant completedAt) {
        runs.addFirst(new JobRun(jobName, completedAt));
        while (runs.size() > MAX_RUNS) {
            runs.removeLast();
        }
    }

    List<JobRun> latest() {
        return new ArrayList<>(runs);
    }
}
