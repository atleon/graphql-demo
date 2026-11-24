package io.atleon.demo.server.graphql;

import graphql.schema.DataFetcher;
import graphql.schema.DataFetchingEnvironment;
import io.atleon.demo.graphql.api.Employer;
import io.atleon.demo.server.service.DemoData;
import org.springframework.stereotype.Component;

import java.util.List;

@Component
public class EmployersDataFetcher implements DataFetcher<List<Employer>> {

    @Override
    public List<Employer> get(DataFetchingEnvironment environment) {
        return DemoData.graphQLEmployers();
    }
}
