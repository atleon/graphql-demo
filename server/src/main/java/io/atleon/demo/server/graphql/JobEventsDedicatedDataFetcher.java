package io.atleon.demo.server.graphql;

import graphql.schema.DataFetcher;
import graphql.schema.DataFetchingEnvironment;
import io.atleon.demo.graphql.api.JobEvent;
import io.atleon.demo.graphql.api.JobEventsInput;
import io.atleon.demo.server.service.JobEventsService;
import org.reactivestreams.Publisher;
import org.springframework.stereotype.Component;

import java.util.Map;

@Component
public class JobEventsDedicatedDataFetcher implements DataFetcher<Publisher<JobEvent>> {

    private final JobEventsService service;

    public JobEventsDedicatedDataFetcher(JobEventsService service) {
        this.service = service;
    }

    @Override
    public Publisher<JobEvent> get(DataFetchingEnvironment environment) {
        Map<String, Object> rawInput = environment.getArgument("input");
        JobEventsInput input = JobEventsInput.builder()
                .setConsumeFromTimestamp((String) rawInput.get("consumeFromTimestamp"))
                .build();
        return service.getDedicated(input);
    }
}
