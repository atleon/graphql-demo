package io.atleon.demo.server.service;

import io.atleon.demo.avro.JobEvent;
import io.atleon.demo.avro.JobEventType;
import org.apache.kafka.clients.producer.ProducerRecord;

import java.time.Instant;
import java.util.List;
import java.util.UUID;

public final class DemoData {

    private static final List<Employer> EMPLOYERS = List.of(
            new Employer("northstar", "Northstar Labs"),
            new Employer("greenfield", "Greenfield Health"),
            new Employer("harbor", "Harbor Works"));

    private static final List<Job> JOBS = List.of(new Job("Secretary"), new Job("Janitor"), new Job("Technician"));

    private DemoData() {}

    public static List<io.atleon.demo.graphql.api.Employer> graphQLEmployers() {
        return EMPLOYERS.stream()
                .map(it -> new io.atleon.demo.graphql.api.Employer(it.id(), it.name()))
                .toList();
    }

    public static ProducerRecord<String, JobEvent> jobEventProducerRecord(String topic, long sequence) {
        int jobCount = EMPLOYERS.size() * JOBS.size();
        int index = Math.toIntExact(sequence % (jobCount * 3));
        int jobIndex = index % jobCount;

        Employer employer = EMPLOYERS.get(jobIndex % EMPLOYERS.size());
        Job job = JOBS.get(jobIndex / EMPLOYERS.size());
        JobEventType jobEventType = JobEventType.values()[index / jobCount];

        io.atleon.demo.avro.Employer avroEmployer = new io.atleon.demo.avro.Employer(employer.id(), employer.name());
        io.atleon.demo.avro.Job avroJob = new io.atleon.demo.avro.Job("job-" + jobIndex, job.jobTitle(), avroEmployer);
        JobEvent jobEvent = new JobEvent(UUID.randomUUID().toString(), Instant.now(), jobEventType, avroJob);

        // Each employer/job pair keeps the same key across its lifecycle events.
        return new ProducerRecord<>(topic, avroJob.getId(), jobEvent);
    }

    private record Employer(String id, String name) {}

    private record Job(String jobTitle) {}
}
