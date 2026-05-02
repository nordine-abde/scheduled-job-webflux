package anordine.scheduled.job.webflux;

import org.springframework.beans.factory.ListableBeanFactory;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;

@AutoConfiguration
@EnableConfigurationProperties(ScheduledJobProperties.class)
public class ScheduledJobWebfluxAutoConfiguration {

    @Bean
    @ConditionalOnMissingBean
    public CronTickSource cronTickSource() {
        return new CronFlux();
    }

    @Bean
    @ConditionalOnMissingBean
    JobExecutionPipelineFactory jobExecutionPipelineFactory() {
        return new JobExecutionPipelineFactory();
    }

    @Bean
    @ConditionalOnMissingBean
    @ConditionalOnBean(ScheduledJob.class)
    public JobRunner jobRunner(
            ListableBeanFactory beanFactory,
            CronTickSource cronTickSource,
            ScheduledJobProperties properties,
            JobExecutionPipelineFactory pipelineFactory
    ) {
        return new JobRunner(beanFactory, cronTickSource, properties, pipelineFactory);
    }
}
