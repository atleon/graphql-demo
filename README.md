# graphql-demo

Demonstrates GraphQL Java subscriptions backed by Atleon's reactive Kafka receiver.
Subscriptions use either a shared or dedicated Kafka consumer to stream simulated
job events (`OPENED`, `FILLED`, and `CLOSED`) for named employers.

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
  jobEventsShared(input: { consumeFromTimestamp: "1970-01-01T00:00:00Z" }) {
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

This example replays available history and continues receiving new events. Change
`consumeFromTimestamp` to another ISO-8601 timestamp to choose a starting point,
or use `input: {}` to receive only new events. Replace `jobEventsShared` with
`jobEventsDedicated` to use an independent consumer. Click **Stop** to cancel
the subscription.

- **Shared:** One consumer per application instance, with a replay buffer of up to
  1,000 records, each retained for one hour after receipt. After one minute with no
  subscribers, the consumer closes and the buffer resets. A later subscription
  starts a new consumer. Slow subscribers receive an error.
- **Dedicated:** One consumer per subscription, seeking to the requested timestamp
  within Kafka's retained history, or to the current end when omitted. Cancelling
  the subscription closes its consumer.

## How it works

`api-avro` and `api-graphql` define the schemas and generate Java classes during the
build. `server` runs Spring Boot with GraphQL Java, an embedded Kafka broker, and
an in-memory schema registry at `mock://demo`. `JobEventGenerationStream` publishes
an Avro job event periodically.

Both modes use Atleon's `KafkaReceiver` to read all partitions of `job-events`,
automatically acknowledge records, and stream mapped GraphQL objects over
WebSocket. Consumers use no consumer group and commit no offsets. The broker and
registry are temporary, so restarting the application starts a fresh demo.
