package dev.eventflow.config;

import dev.eventflow.elog.ElogClient;
import dev.eventflow.elog.ElogProducer;
import dev.eventflow.elog.Endpoint;
import dev.eventflow.workflow.CommandCodec;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.boot.autoconfigure.jackson.Jackson2ObjectMapperBuilderCustomizer;
import org.springframework.boot.autoconfigure.flyway.FlywayMigrationStrategy;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.context.annotation.Configuration;

import java.time.Clock;

@Configuration(proxyBeanMethods = false)
@EnableConfigurationProperties(EventFlowProperties.class)
public class EventFlowConfiguration {
    @Bean(destroyMethod = "close")
    ElogClient elogClient(EventFlowProperties properties, ObjectProvider<MeterRegistry> registries) {
        var seeds = Endpoint.parseSeeds(properties.controllers());
        var meters = registries.getIfAvailable();
        return meters == null ? new ElogClient(seeds) : new ElogClient(seeds, meters);
    }

    @Bean
    ElogProducer elogProducer(ElogClient client) {
        return client.producer();
    }

    @Bean
    CommandCodec commandCodec() {
        return new CommandCodec();
    }

    @Bean
    Clock clock() {
        return Clock.systemUTC();
    }

    @Bean
    FlywayMigrationStrategy backgroundMigration() {
        // The projector retries migration before exposing readiness.
        return flyway -> {};
    }

    @Bean
    Jackson2ObjectMapperBuilderCustomizer strictJsonStrings() {
        return builder -> builder.postConfigurer(CommandCodec::rejectNontextScalars);
    }
}
