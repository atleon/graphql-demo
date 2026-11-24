# graphql-demo

Demonstrates GraphQL Java subscriptions backed by Atleon's reactive Kafka receiver.
Each subscription gets its own Kafka consumer and streams simulated job events
(`OPENED`, `FILLED`, and `CLOSED`) for named employers.

## Build and run

Requires **JDK 25**.

```sh
./mvnw -nsu clean package
java -jar server/target/server-0.1.0-SNAPSHOT.jar
```

## Use GraphiQL

Open [GraphiQL](http://localhost:8080/graphiql), paste the following subscription
into the editor, and click **Execute (▶)**. The browser needs internet access to
load GraphiQL's assets.

```graphql
subscription JobEvents {
  jobEvents(input: { consumeFromTimestamp: "1970-01-01T00:00:00Z" }) {
    eventId
    occurredAt
    type
    job {
      id
      title
      employer {
        id
        name
      }
    }
  }
}
```

This example replays all retained events and continues receiving new ones. Change
`consumeFromTimestamp` to another ISO-8601 timestamp to choose a starting point,
or use `jobEvents(input: {})` to receive only new events. Click **Stop** to cancel
the subscription and close its Kafka consumer.

## How it works

`api-avro` and `api-graphql` define the schemas and generate Java classes during the
build. `server` runs Spring Boot with GraphQL Java, an embedded Kafka broker, and
an in-memory schema registry at `mock://demo`. `JobEventGenerationStream` publishes
an Avro job event periodically.

Each subscription creates an Atleon `KafkaReceiver` that independently reads all
partitions of the `job-events` topic, starting at the requested timestamp or the
current end. Events are deserialized, mapped to GraphQL objects, and streamed over
WebSocket. Records are automatically acknowledged after emission into the GraphQL
pipeline. Consumers use no consumer group and commit no offsets; cancelling a
subscription closes its consumer. The broker and registry are temporary, so
restarting the application starts a fresh demo.
