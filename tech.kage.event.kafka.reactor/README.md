# Project Reactor based Kafka Event Store

An implementation of an event store based on [Apache Kafka](https://kafka.apache.org/) and [Project Reactor](https://projectreactor.io/), using the low-level Kafka client of [Atleon](https://github.com/atleon/atleon).

The events are stored in Kafka topics and accessed using a Project Reactor API. Kafka consumer offsets are stored externally in a PostgreSQL table to allow database projections with exactly-once semantics (EOS).

Uses [Apache Avro](https://avro.apache.org/) for payload serialization and stores Avro schemas in [Confluent Schema Registry](https://github.com/confluentinc/schema-registry).

## Getting started

**Database schema (consumer offsets):**

```sql
CREATE SCHEMA IF NOT EXISTS events;

CREATE TABLE IF NOT EXISTS events.topic_offsets (
    topic text,
    "partition" integer,
    "offset" bigint,

    PRIMARY KEY (topic, "partition")
);
```

**Maven configuration:**

```xml
<dependency>
    <groupId>tech.kage.event</groupId>
    <artifactId>tech.kage.event</artifactId>
    <version>1.4.0</version>
</dependency>

<dependency>
    <groupId>tech.kage.event</groupId>
    <artifactId>tech.kage.event.kafka.reactor</artifactId>
    <version>1.4.0</version>
</dependency>
```

**module-info.java**

```java
module my.simple.mod {
    requires tech.kage.event;
    requires tech.kage.event.kafka.reactor;
}
```

**application.properties**

```properties
# Database configuration
spring.r2dbc.url=r2dbc:postgresql://localhost:5432/sample-db

# Kafka configuration
spring.kafka.bootstrap-servers=localhost:9092
spring.kafka.properties.schema.registry.url=http://localhost:8989
spring.kafka.consumer.group-id=sample-projection
```

**Save an event**

```java
@Autowired
EventStore<UUID, TestPayload> eventStore;

var key = UUID.randomUUID();
var payload = TestPayload.newBuilder().setText("sample payload").build();
var event = Event.from(key, payload);

eventStore.save("sample_topic", event);
```

**Save an encrypted event**

```java
// configure com.google.crypto.tink.Aead bean
@Bean
@Scope(SCOPE_PROTOTYPE)
Aead aead(URI encryptionKey) throws GeneralSecurityException {
    KmsClient kmsClient = ... // configure com.google.crypto.tink.KmsClient

    return kmsClient.get(encryptionKey).getPrimitive(RegistryConfiguration.get(), Aead.class);
}

var encryptionKey = URI.create("test-kms://test-keys/" + key.toString());

eventStore.save("sample_encrypted_topic", event, encryptionKey);
```

**Subscribe to an event stream**

```java
@Autowired
ReactorKafkaEventStore<UUID, SpecificRecord> eventStore;

@Autowired
ReactiveTransactionManager transactionManager

TransactionalOperator transactionalOperator = TransactionalOperator.create(transactionManager);

eventStore
        .subscribe("sample_topic")
        .concatMap(event -> event.flatMap(this::processEvent).as(transactionalOperator::transactional))
        .retryWhen(Retry
                .backoff(Long.MAX_VALUE, Duration.ofSeconds(5))
                .maxBackoff(Duration.ofMinutes(1))
                .transientErrors(true))
```

Each event is applied to the projection exactly once, including when a partition moves to another consumer during a rebalance, provided that:

* events are processed sequentially with `concatMap` and each one in a transaction of the transaction manager of the event store's `ConnectionFactory`, as above,
* the transaction uses the default `READ COMMITTED` isolation level and the projection is written on its connection,
* errors are not swallowed inside the transaction (e.g. with `onErrorResume` before `.as(transactionalOperator::transactional)`), which would commit the offset without the projection,
* `topic_offsets` rows are not edited or deleted while consumers run, and each database schema and topic is consumed by one consumer group only,
* Kafka never reuses offsets, and retention, `delete-records` or compaction do not remove events that have not been consumed.

The offset of an event is saved in the event's transaction only if it is higher than the stored one. A consumer that receives an event already applied by another consumer (e.g. the previous owner of the partition) waits for that consumer's transaction and then skips the event. A skipped event's `Mono` completes empty, so processing must be attached with operators that do not run for an empty `Mono` (`flatMap`, `map`, `doOnNext`) rather than `then`, `switchIfEmpty` or `doOnSuccess`.

A retry inside the event's transaction applies the event only if an earlier attempt was seen to save its offset. Otherwise, e.g. when a `timeout` cancelled the attempt while it waited for the previous owner's transaction, the event fails with an `IllegalStateException` so that its transaction rolls back and `retryWhen` redelivers it.

Side effects outside the database, such as HTTP calls or saving events to Kafka, are applied at least once. To make them exactly once, write them to the database in the same transaction, e.g. using the [PostgreSQL Event Store](../tech.kage.event.postgres) and the [Event Replicator](../tech.kage.event.replicator).

The returned `Flux` fails when consumption cannot safely continue (see [Operations](#operations)) and when the stored offset cannot be read, so long-running subscribers should resubscribe with an unbounded `retryWhen`, as above.

**Optional configuration (default values)**

```properties
# Database schema with the topic_offsets table
event.schema=events

# How long a revoked partition waits for its in-flight event's transaction to complete before it is handed over
event.revocation-grace-period=60s
```

The grace period only shortens rebalances; exactly-once processing does not depend on it. It should stay below `max.poll.interval.ms`.

## Operations

Stop all consumers of a topic before any of the steps below.

**Replaying a topic into the same projection.** If the projection is rebuilt from scratch, check that the topic still starts at offset 0 (its retention and compaction kept every event). Then, in one transaction, clear the projection and set the `offset` of the topic's `topic_offsets` rows to `-1`, or to the last offset the projection should keep, and restart the consumers.

**Replaying a topic into a new projection.** Run a service with a different `event.schema` and its own `spring.kafka.consumer.group-id`, with the `topic_offsets` table created in that schema. It reads the whole topic alongside the running service. Using the same group id would split the topic's partitions between both services.

**Recreated or truncated topic, unclean leader election.** If Kafka returns an offset at or below one that was already stored or processed, consumption fails with an `IllegalStateException` describing the partition, because continuing would either apply events twice or skip new ones. Retries keep failing until the `topic_offsets` row is fixed:

* for a recreated topic, the events are new, so set the row to `-1` (and clear the projection if it should reflect only the new topic),
* for a truncated topic or an unclean leader election, set the row to the last offset the projection is known to contain; `-1` would apply the remaining events again unless the projection is rebuilt.

To avoid such incidents, keep `unclean.leader.election.enable=false`, restrict topic deletion, disable `auto.create.topics.enable`, and use `min.insync.replicas` of at least 2 with `acks=all`.

**Kafka cluster failover or database restore.** Offsets and the projection may no longer match the topic, and there is no signal of it after a restart. Reconcile the `topic_offsets` rows with the projection before restarting the consumers.

**Never edit `topic_offsets` while consumers run.** Raising a row skips events, lowering it is overwritten by the running consumer, and deleting it makes the partition replay after the next rebalance.

**Monitoring.** With Micrometer, `event.store.consumer.lag` reports the lag of each partition and `event.store.consumer.skipped` counts skipped events. A few skips after a rebalance are normal. Sustained skips, or skips far behind the stored offset (logged at `WARN`), indicate that another consumer group or process writes the same `topic_offsets` rows.

**Hung transactions.** A transaction left open holds its partition's `topic_offsets` row, so the partition's next owner waits for it, which stalls every partition of that subscription. Configure PostgreSQL `idle_in_transaction_session_timeout` (transactions left waiting, e.g. on an HTTP call) and `tcp_keepalives_idle` (frozen or disconnected hosts), the driver's `lockWaitTimeout` (so a waiting statement gives up and `retryWhen` resubscribes), and timeouts on whatever `processEvent` waits for. On PostgreSQL 17 or later, also set `transaction_timeout` for the service's database role, above the slowest event's processing time, so that a transaction that keeps running statements cannot hold the row either. The stored offsets are read when partitions are assigned, with no timeout of their own, so `lockWaitTimeout` also bounds that read: without it, a lock on `topic_offsets`, e.g. held by a schema migration, holds up the assignment until it is released.

## Examples

The [test classes](src/test/java/tech/kage/event/kafka/reactor) contain code that may be used for learning how to use this project.

## License

This project is released under the [BSD 2-Clause License](../LICENSE).
