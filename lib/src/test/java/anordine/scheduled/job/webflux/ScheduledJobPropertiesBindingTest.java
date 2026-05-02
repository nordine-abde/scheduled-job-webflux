package anordine.scheduled.job.webflux;

import java.util.Map;
import org.junit.jupiter.api.Test;
import org.springframework.boot.context.properties.bind.Bindable;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.context.properties.source.MapConfigurationPropertySource;

import static org.junit.jupiter.api.Assertions.assertEquals;

class ScheduledJobPropertiesBindingTest {

    @Test
    void defaultsToSerializedPolicy() {
        ScheduledJobProperties properties = bind(Map.of());

        assertEquals(RunPolicy.SERIALIZED, properties.getRunPolicy());
    }

    @Test
    void bindsConfiguredRunPolicy() {
        ScheduledJobProperties properties = bind(Map.of(
                "anordine.scheduled.job.webflux.run-policy",
                "AT_MOST_ONCE_DROP_WHILE_RUNNING"
        ));

        assertEquals(RunPolicy.AT_MOST_ONCE_DROP_WHILE_RUNNING, properties.getRunPolicy());
    }

    private ScheduledJobProperties bind(Map<String, String> values) {
        Binder binder = new Binder(new MapConfigurationPropertySource(values));
        return binder.bindOrCreate(ScheduledJobProperties.PREFIX, Bindable.of(ScheduledJobProperties.class));
    }
}
