package anordine.scheduled.job.webflux;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = ScheduledJobProperties.PREFIX)
public class ScheduledJobProperties {

    public static final String PREFIX = "anordine.scheduled.job.webflux";

    private RunPolicy runPolicy = RunPolicy.SERIALIZED;

    public RunPolicy getRunPolicy() {
        return runPolicy;
    }

    public void setRunPolicy(RunPolicy runPolicy) {
        this.runPolicy = runPolicy == null ? RunPolicy.SERIALIZED : runPolicy;
    }
}
