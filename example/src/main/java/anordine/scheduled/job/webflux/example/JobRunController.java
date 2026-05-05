package anordine.scheduled.job.webflux.example;

import java.util.List;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Mono;

@RestController
class JobRunController {

    private final JobRunHistory history;

    JobRunController(JobRunHistory history) {
        this.history = history;
    }

    @GetMapping("/job-runs")
    Mono<List<JobRun>> latestRuns() {
        return Mono.fromSupplier(history::latest);
    }
}
