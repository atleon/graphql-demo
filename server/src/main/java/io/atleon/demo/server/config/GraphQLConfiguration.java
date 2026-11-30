package io.atleon.demo.server.config;

import io.atleon.demo.server.graphql.EmployersDataFetcher;
import io.atleon.demo.server.graphql.JobEventsDedicatedDataFetcher;
import io.atleon.demo.server.graphql.JobEventsSharedDataFetcher;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.graphql.execution.RuntimeWiringConfigurer;

@Configuration(proxyBeanMethods = false)
public class GraphQLConfiguration {

    @Bean
    public RuntimeWiringConfigurer runtimeWiringConfigurer(
            EmployersDataFetcher employers,
            JobEventsSharedDataFetcher jobEventsShared,
            JobEventsDedicatedDataFetcher jobEventsDedicated) {
        return wiringBuilder -> wiringBuilder
                .type("Query", builder -> builder.dataFetcher("employers", employers))
                .type("Subscription", builder -> builder.dataFetcher("jobEventsShared", jobEventsShared))
                .type("Subscription", builder -> builder.dataFetcher("jobEventsDedicated", jobEventsDedicated));
    }
}
