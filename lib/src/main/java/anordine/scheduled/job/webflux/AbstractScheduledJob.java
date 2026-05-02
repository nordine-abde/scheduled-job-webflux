package anordine.scheduled.job.webflux;

import java.util.Locale;
import org.springframework.core.env.Environment;

public abstract class AbstractScheduledJob implements ScheduledJob {

    public static final String DEFAULT_CRON_EXPRESSION = "0 0 * * * ?";

    private final Environment environment;

    protected AbstractScheduledJob(Environment environment) {
        this.environment = environment;
    }

    @Override
    public String getCronExpression() {
        return environment.getProperty(getCronPropertyKey(), DEFAULT_CRON_EXPRESSION);
    }

    protected String getCronPropertyKey() {
        return ScheduledJobProperties.PREFIX + ".jobs." + getJobPropertyName() + ".cron";
    }

    protected String getJobPropertyName() {
        return getClass()
                .getSimpleName()
                .replaceAll("([a-z0-9])([A-Z])", "$1-$2")
                .toLowerCase(Locale.ROOT);
    }
}
