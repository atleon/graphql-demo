package io.atleon.demo.server.config;

import io.atleon.demo.server.graphql.EmployersDataFetcher;
import io.atleon.demo.server.graphql.JobEventsDataFetcher;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.graphql.execution.RuntimeWiringConfigurer;

@Configuration(proxyBeanMethods = false)
public class GraphQLConfiguration {

    @Bean
    public RuntimeWiringConfigurer runtimeWiringConfigurer(
            EmployersDataFetcher employersDataFetcher, JobEventsDataFetcher jobEventsDataFetcher) {
        return wiringBuilder -> wiringBuilder
                .type("Query", builder -> builder.dataFetcher("employers", employersDataFetcher))
                .type("Subscription", builder -> builder.dataFetcher("jobEvents", jobEventsDataFetcher));
    }
}
