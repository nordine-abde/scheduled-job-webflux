# scheduled-job-webflux example

Run the example from the repository root:

```bash
./gradlew :example:bootRun
```

The application defines a `HeartbeatJob` bean that extends `AbstractScheduledJob`.
It runs every five seconds using this property:

```properties
anordine.scheduled.job.webflux.jobs.heartbeat-job.cron=*/5 * * * * ?
```

Check recent executions:

```bash
curl http://localhost:8080/job-runs
```
