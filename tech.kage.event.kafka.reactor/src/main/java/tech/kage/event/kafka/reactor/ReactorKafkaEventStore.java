/*
 * Copyright (c) 2023-2026, Dariusz Szpakowski
 * 
 * Redistribution and use in source and binary forms, with or without
 * modification, are permitted provided that the following conditions are met:
 * 
 * 1. Redistributions of source code must retain the above copyright notice, this
 *    list of conditions and the following disclaimer.
 * 
 * 2. Redistributions in binary form must reproduce the above copyright notice,
 *    this list of conditions and the following disclaimer in the documentation
 *    and/or other materials provided with the distribution.
 * 
 * THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS "AS IS"
 * AND ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT LIMITED TO, THE
 * IMPLIED WARRANTIES OF MERCHANTABILITY AND FITNESS FOR A PARTICULAR PURPOSE ARE
 * DISCLAIMED. IN NO EVENT SHALL THE COPYRIGHT HOLDER OR CONTRIBUTORS BE LIABLE
 * FOR ANY DIRECT, INDIRECT, INCIDENTAL, SPECIAL, EXEMPLARY, OR CONSEQUENTIAL
 * DAMAGES (INCLUDING, BUT NOT LIMITED TO, PROCUREMENT OF SUBSTITUTE GOODS OR
 * SERVICES; LOSS OF USE, DATA, OR PROFITS; OR BUSINESS INTERRUPTION) HOWEVER
 * CAUSED AND ON ANY THEORY OF LIABILITY, WHETHER IN CONTRACT, STRICT LIABILITY,
 * OR TORT (INCLUDING NEGLIGENCE OR OTHERWISE) ARISING IN ANY WAY OUT OF THE USE
 * OF THIS SOFTWARE, EVEN IF ADVISED OF THE POSSIBILITY OF SUCH DAMAGE.
 */

package tech.kage.event.kafka.reactor;

import java.net.URI;
import java.time.Duration;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;

import org.apache.avro.specific.SpecificRecord;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.ListOffsetsOptions;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.IsolationLevel;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.kafka.autoconfigure.KafkaConfigBuilder;
import org.springframework.boot.kafka.autoconfigure.KafkaProperties;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.r2dbc.connection.ConnectionHolder;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.stereotype.Component;
import org.springframework.transaction.NoTransactionException;
import org.springframework.transaction.reactive.TransactionSynchronizationManager;

import io.atleon.kafka.ConsumerListener;
import io.atleon.kafka.KafkaReceiver;
import io.atleon.kafka.KafkaReceiverOptions;
import io.atleon.kafka.KafkaReceiverRecord;
import io.atleon.kafka.KafkaSender;
import io.atleon.kafka.KafkaSenderRecord;
import io.atleon.kafka.KafkaSenderResult;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import jakarta.annotation.PreDestroy;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import tech.kage.event.Event;
import tech.kage.event.EventStore;

/**
 * A Kafka-based implementation of {@link EventStore} storing events in Kafka
 * topics and allowing subscribing to them. Stores offsets in a PostgreSQL
 * database table. Implemented using Project Reactor and Atleon. Uses Apache
 * Avro for payload serialization and stores Avro schemas in Confluent Schema
 * Registry.
 * 
 * <p>
 * Requires the following configuration properties to be set (example values):
 * 
 * <ul>
 * <li>{@code spring.kafka.bootstrap-servers=localhost:9092}</li>
 * <li>{@code spring.kafka.properties.schema.registry.url=http://localhost:8989}</li>
 * </ul>
 * 
 * The value of {@code spring.kafka.bootstrap-servers} points to a Kafka cluster
 * and {@code spring.kafka.properties.schema.registry.url} points to a Confluent
 * Schema Registry instance.
 * 
 * <p>
 * Optional configuration properties (default values):
 * 
 * <ul>
 * <li>{@code event.schema=events} - the database schema with the
 * {@code topic_offsets} table</li>
 * <li>{@code event.revocation-grace-period=60s} - how long a revoked partition
 * waits for its in-flight event to finish</li>
 * </ul>
 * 
 * @param <K> the type of stored events' keys
 * @param <V> the type of stored events' payloads
 * 
 * @author Dariusz Szpakowski
 */
@Component
public class ReactorKafkaEventStore<K, V extends SpecificRecord> implements EventStore<K, V> {
    private static final Logger log = LoggerFactory.getLogger(ReactorKafkaEventStore.class);

    private static final String SELECT_OFFSET_SQL = """
                SELECT "offset"
                FROM %s.topic_offsets
                WHERE topic = :topic AND partition = :partition
            """;

    private static final String INSERT_OFFSET_SQL = """
                INSERT INTO %s.topic_offsets (topic, "partition", "offset")
                VALUES (:topic, :partition, -1)
                ON CONFLICT (topic, "partition") DO NOTHING
            """;

    private static final String UPDATE_OFFSET_SQL = """
                UPDATE %s.topic_offsets
                SET "offset" = :offset
                WHERE topic = :topic AND partition = :partition AND "offset" < :offset
            """;

    private static final String TOPIC_COLUMN = "topic";
    private static final String PARTITION_COLUMN = "partition";
    private static final String OFFSET_COLUMN = "offset";

    private static final String UNSAVED_RETRY_MESSAGE = """
            Offset %d of %s was retried in its transaction, but no earlier attempt was seen to save \
            it, e.g. because a timeout cancelled the attempt while it waited for another consumer's \
            transaction. Whether the event has already been applied is unknown, so it fails to roll \
            back the transaction and be redelivered.""";

    private static final Duration SENDER_CLOSE_CHECK_INTERVAL = Duration.ofMillis(100);

    private static final String MICROMETER_LAG_GAUGE_NAME = "event.store.consumer.lag";
    private static final String MICROMETER_LAG_GAUGE_DESC = "The difference between the latest event in the source topic partition and the latest processed event from that topic partition";

    private static final String MICROMETER_SKIPPED_COUNTER_NAME = "event.store.consumer.skipped";
    private static final String MICROMETER_SKIPPED_COUNTER_DESC = "The number of events skipped because they had already been applied, e.g. by the previous owner of the partition";

    private static final String MICROMETER_TAG_TOPIC = "topic";
    private static final String MICROMETER_TAG_PARTITION = "partition";
    private static final String MICROMETER_TAG_GROUP_ID = "group.id";
    private static final String MICROMETER_TAG_CLIENT_ID = "client.id";

    private final KafkaSender<Object, byte[]> kafkaSender;
    private final KafkaSenderLifecycle kafkaSenderLifecycle;
    private final KafkaReceiverOptions<K, byte[]> kafkaReceiverOptions;
    private final DatabaseClient databaseClient;
    private final ReactorKafkaEventTransformer eventTransformer;
    private final Optional<MeterRegistry> meterRegistry;

    /**
     * Consumer group id used for tagging Micrometer metrics.
     */
    private final String groupId;

    /**
     * Kafka admin client used for retrieving partition's latest offset. Used only
     * if {@code meterRegistry} is available.
     */
    private AdminClient adminClient;

    /**
     * Configuration property defining the name of the database schema with event
     * offset tables.
     */
    @Value("${event.schema:events}")
    private String eventSchema;

    /**
     * Map of latest processed partition offsets used for monitoring consumer lag.
     */
    private Map<TopicPartition, Long> lastOffsets = new ConcurrentHashMap<>();

    /**
     * Whether the event store has been closed and no longer saves events.
     */
    private volatile boolean closed;

    /**
     * Constructs a new {@link ReactorKafkaEventStore} instance.
     *
     * @param kafkaSender          an instance of {@link KafkaSender}
     * @param kafkaSenderLifecycle an instance of {@link KafkaSenderLifecycle}
     * @param kafkaReceiverOptions an instance of {@link KafkaReceiverOptions}
     * @param kafkaProperties      an instance of {@link KafkaProperties}
     * @param databaseClient       an instance of {@link DatabaseClient}
     * @param eventTransformer     an instance of
     *                             {@link ReactorKafkaEventTransformer}
     * @param meterRegistry        optional instance of {@link MeterRegistry}
     */
    ReactorKafkaEventStore(
            KafkaSender<Object, byte[]> kafkaSender,
            KafkaSenderLifecycle kafkaSenderLifecycle,
            KafkaReceiverOptions<K, byte[]> kafkaReceiverOptions,
            KafkaProperties kafkaProperties,
            DatabaseClient databaseClient,
            ReactorKafkaEventTransformer eventTransformer,
            Optional<MeterRegistry> meterRegistry) {
        this.kafkaSender = kafkaSender;
        this.kafkaSenderLifecycle = kafkaSenderLifecycle;
        this.kafkaReceiverOptions = kafkaReceiverOptions;
        this.databaseClient = databaseClient;
        this.eventTransformer = eventTransformer;
        this.meterRegistry = meterRegistry;

        this.groupId = (String) KafkaConfigBuilder.of(kafkaProperties).consumer().build()
                .get(ConsumerConfig.GROUP_ID_CONFIG);
    }

    /**
     * Opens an admin client connection to Kafka if {@code meterRegistry} is
     * available.
     *
     * @param kafkaAdmin an instance of {@link KafkaAdmin}
     */
    @Autowired
    void init(KafkaAdmin kafkaAdmin) {
        if (meterRegistry.isPresent()) {
            adminClient = AdminClient.create(kafkaAdmin.getConfigurationProperties());
        }
    }

    /**
     * Stops saving events, closes the Kafka producer waiting for pending sends to
     * complete, and closes Kafka admin client if it was open.
     */
    @PreDestroy
    void destroy() {
        closed = true;

        closeKafkaSender();

        if (adminClient != null) {
            adminClient.close();
        }
    }

    /**
     * Closes the Kafka producer and waits until it has closed, bounded by the
     * producer's close timeout.
     */
    private void closeKafkaSender() {
        var deadline = System.nanoTime() + kafkaSenderLifecycle.closeWait().toNanos();

        // KafkaSender.close() only signals a producer that has already been created,
        // so it is repeated in case one was being created concurrently

        do {
            kafkaSender.close();

            if (kafkaSenderLifecycle.awaitClosed(SENDER_CLOSE_CHECK_INTERVAL)) {
                return;
            }
        } while (System.nanoTime() < deadline);

        log.warn("Kafka producer did not close within {}", kafkaSenderLifecycle.closeWait());
    }

    @Override
    public Mono<Event<K, V>> save(String topic, Event<K, V> event) {
        return doSave(topic, event, null);
    }

    @Override
    public Mono<Event<K, V>> save(String topic, Event<K, V> event, URI encryptionKey) {
        Objects.requireNonNull(encryptionKey, "encryptionKey must not be null");

        return doSave(topic, event, encryptionKey);
    }

    /**
     * Saves an event in a given topic, encrypting its payload if an encryption
     * key is given.
     * 
     * @param topic         topic to save the event in
     * @param event         event to save
     * @param encryptionKey encryption key to use, or {@code null} to save the
     *                      event unencrypted
     * 
     * @return saved event in its unencrypted form
     * 
     * @throws NullPointerException if the specified topic or event is null
     */
    private Mono<Event<K, V>> doSave(String topic, Event<K, V> event, URI encryptionKey) {
        Objects.requireNonNull(topic, "topic must not be null");
        Objects.requireNonNull(event, "event must not be null");

        return eventTransformer
                .transform(event, topic, encryptionKey)
                .flatMap(this::send)
                .thenReturn(event);
    }

    /**
     * Sends a record unless the event store has been closed. Checked right before
     * sending because a send after closing would create a producer that nothing
     * closes.
     * 
     * @param senderRecord record to send
     * 
     * @return send result
     */
    private Mono<KafkaSenderResult<Object>> send(KafkaSenderRecord<Object, byte[], Object> senderRecord) {
        if (closed) {
            return Mono.error(new IllegalStateException("Event store is closed"));
        }

        // a send queued on a producer that is closing never completes, so it is bounded

        return kafkaSender
                .send(senderRecord)
                .timeout(kafkaSenderLifecycle.sendTimeout());
    }

    /**
     * Subscribes to a stream of events in a given topic. Stores offsets in a
     * PostgreSQL database table.
     * 
     * <p>
     * <strong>Intended usage:</strong>
     * 
     * <pre>
     * eventStore
     *         .subscribe("test_events")
     *         .concatMap(event -> event.flatMap(this::processEvent).as(transactionalOperator::transactional))
     *         .retryWhen(Retry.backoff(Long.MAX_VALUE, Duration.ofSeconds(5)).maxBackoff(Duration.ofMinutes(1)))
     * </pre>
     * 
     * <p>
     * Each event is applied exactly once if it is consumed as above, i.e.
     * sequentially with {@code concatMap} and in a transaction of the transaction
     * manager of the event store's {@code ConnectionFactory}, at the
     * {@code READ COMMITTED} isolation level, with errors not swallowed inside the
     * transaction. The offset saved in that transaction fences out any other
     * consumer of the same partition, e.g. its previous owner after a rebalance.
     * 
     * <p>
     * An event's {@link Mono} completes empty if the event has already been
     * applied, so processing must be attached with operators such as
     * {@code flatMap}, {@code map} or {@code doOnNext}, which do not run for an
     * empty {@link Mono}, rather than {@code then}, {@code switchIfEmpty} or
     * {@code doOnSuccess}.
     * 
     * <p>
     * The returned {@link Flux} fails if a partition's position is reset, e.g.
     * because the topic was recreated or truncated, and if the stored offset
     * cannot be read. Long-running subscribers should therefore resubscribe with
     * an unbounded {@code retryWhen}.
     * 
     * @param topic topic to subscribe to
     * 
     * @return {@link Flux} of events concatenated with offset saving {@link Mono}
     * 
     * @throws NullPointerException if the specified topic is null
     */
    public Flux<Mono<Event<K, SpecificRecord>>> subscribe(String topic) {
        Objects.requireNonNull(topic, "topic must not be null");

        return Flux.defer(() -> {
            var progress = new ConsumerProgress();

            return KafkaReceiver
                    .create(
                            kafkaReceiverOptions
                                    .toBuilder()
                                    .consumerProperty(ConsumerConfig.CLIENT_ID_CONFIG, clientId(topic))
                                    .consumerListener(new ConsumerListener() {
                                        @Override
                                        public void onPartitionsAssigned(
                                                Consumer<?, ?> consumer,
                                                Collection<TopicPartition> partitions) {
                                            handlePartitionsAssignment(topic, consumer, partitions, progress);
                                        }
                                    })
                                    .build())
                    .receiveManual(List.of(topic))
                    .map(receiverRecord -> consume(receiverRecord, progress));
        });
    }

    /**
     * Handles partition assignment by seeking the last processed offset and
     * configuring Micrometer consumer lag metric.
     * 
     * @param topic      topic which owns the assigned partitions
     * @param consumer   Kafka consumer the partitions are assigned to
     * @param partitions assigned partitions
     * @param progress   consumption progress of the subscription
     */
    private void handlePartitionsAssignment(
            String topic,
            Consumer<?, ?> consumer,
            Collection<TopicPartition> partitions,
            ConsumerProgress progress) {
        if (meterRegistry.isPresent()) {
            var outdatedGauges = meterRegistry
                    .get()
                    .find(MICROMETER_LAG_GAUGE_NAME)
                    .tag(MICROMETER_TAG_TOPIC, topic)
                    .gauges();

            for (var gauge : outdatedGauges) {
                meterRegistry.get().remove(gauge.getId());
            }
        }

        lastOffsets.entrySet().removeIf(entry -> entry.getKey().topic().equals(topic));

        for (var topicPartition : partitions) {
            var partition = topicPartition.partition();

            var lastOffset = getLastOffset(topicPartition);

            lastOffsets.put(topicPartition, lastOffset);

            progress.assigned(topicPartition, lastOffset);

            consumer.seek(topicPartition, lastOffset + 1);

            if (meterRegistry.isPresent()) {
                Gauge
                        .builder(MICROMETER_LAG_GAUGE_NAME, this, store -> store.computeLag(topicPartition))
                        .description(MICROMETER_LAG_GAUGE_DESC)
                        .tags(MICROMETER_TAG_TOPIC, topic)
                        .tags(MICROMETER_TAG_PARTITION, Integer.toString(partition))
                        .tags(MICROMETER_TAG_GROUP_ID, groupId)
                        .tags(MICROMETER_TAG_CLIENT_ID, clientId(topic))
                        .register(meterRegistry.get());
            }
        }
    }

    /**
     * Retrieves the last offset for a given Kafka topic partition.
     * 
     * @param topicPartition topic partition for which the last offset will be
     *                       retrieved
     * 
     * @return Kafka topic partition offset of the last processed event
     */
    private long getLastOffset(TopicPartition topicPartition) {
        return storedOffset(topicPartition)
                .switchIfEmpty(Mono.defer(() -> initializeOffsetInfo(topicPartition)))
                .block();
    }

    /**
     * Reads the stored offset of a given topic partition.
     * 
     * @param topicPartition topic partition whose offset is read
     * 
     * @return Kafka topic partition offset of the last processed event, or empty
     *         if the partition has no offset row
     */
    private Mono<Long> storedOffset(TopicPartition topicPartition) {
        return databaseClient
                .sql(SELECT_OFFSET_SQL.formatted(eventSchema))
                .bind(TOPIC_COLUMN, topicPartition.topic())
                .bind(PARTITION_COLUMN, topicPartition.partition())
                .map(r -> (Long) r.get(OFFSET_COLUMN))
                .one();
    }

    /**
     * Initializes offset information for a given topic partition.
     * 
     * @param topicPartition topic partition for which the offset information is
     *                       initialized
     * 
     * @return -1 as the current value of the last offset for a given topic
     *         partition
     */
    private Mono<Long> initializeOffsetInfo(TopicPartition topicPartition) {
        return databaseClient
                .sql(INSERT_OFFSET_SQL.formatted(eventSchema))
                .bind(TOPIC_COLUMN, topicPartition.topic())
                .bind(PARTITION_COLUMN, topicPartition.partition())
                .fetch()
                .rowsUpdated()
                .thenReturn(-1l);
    }

    /**
     * Consumes a given event by saving its offset. Completes empty if the event
     * has already been applied.
     * 
     * @param receiverRecord event to consume
     * @param progress       consumption progress of the subscription
     * 
     * @return consumed event
     * 
     * @throws IllegalStateException if the partition's position was reset
     */
    private Mono<Event<K, SpecificRecord>> consume(
            KafkaReceiverRecord<K, byte[]> receiverRecord, ConsumerProgress progress) {
        var consumerRecord = receiverRecord.consumerRecord();

        // recorded on emission rather than in the returned Mono, so that a reset
        // position fails the stream instead of only this event

        progress.emitted(consumerRecord);

        // keep only the acknowledger, so that payloads are not retained until commit
        var acknowledger = receiverRecord.acknowledger();

        return usableTransaction().flatMap(transaction -> {
            // recorded before the UPDATE, so that no later offset of this subscription
            // is stored without having been seen as attempted

            progress.attempted(consumerRecord);

            if (transaction.isEmpty()) {
                progress.noTransaction(consumerRecord.topic());

                return saveOffset(consumerRecord, null, false, progress).doFinally(signal -> acknowledger.run());
            }

            var offsetTransaction = OffsetTransaction.of(transaction.get());

            // both before the UPDATE because a cancelled statement may still execute

            offsetTransaction.acknowledgeOnCompletion(acknowledger);

            var firstAttempt = offsetTransaction.registerAttempt(consumerRecord);

            return saveOffset(consumerRecord, offsetTransaction, firstAttempt, progress);
        });
    }

    /**
     * Returns the current transaction if offsets saved in it commit together with
     * the projection, i.e. it is an actual transaction with active
     * synchronization whose connection of the event store's
     * {@code ConnectionFactory} is in a database transaction.
     * 
     * <p>
     * A transaction of another {@code ConnectionFactory} also gets a connection
     * of the event store's {@code ConnectionFactory} bound once the event store
     * uses it, but that connection is in auto-commit mode.
     * 
     * @return the current transaction, or empty if there is no usable one
     */
    private Mono<Optional<TransactionSynchronizationManager>> usableTransaction() {
        return TransactionSynchronizationManager
                .forCurrentTransaction()
                .filter(transaction -> transaction.isSynchronizationActive()
                        && transaction.isActualTransactionActive()
                        && transaction
                                .getResource(databaseClient.getConnectionFactory()) instanceof ConnectionHolder holder
                        && inDatabaseTransaction(holder))
                .map(Optional::of)
                .defaultIfEmpty(Optional.empty())
                .onErrorResume(NoTransactionException.class, e -> Mono.just(Optional.empty()));
    }

    /**
     * Checks whether the connection of a given holder is in a database
     * transaction, i.e. not in auto-commit mode.
     * 
     * @param holder connection holder bound to the current transaction
     * 
     * @return {@code true} if the connection is in a database transaction,
     *         {@code false} if it is in auto-commit mode or the holder has no
     *         active connection
     */
    static boolean inDatabaseTransaction(ConnectionHolder holder) {
        try {
            return !holder.getConnection().isAutoCommit();
        } catch (IllegalStateException e) {
            // the holder has no active connection

            return false;
        }
    }

    /**
     * Saves offset for a given event unless a higher one is stored. Skips the
     * event only if this proves it has already been applied.
     * 
     * @param consumerRecord    event whose offset is saved
     * @param offsetTransaction state of the usable transaction the offset is
     *                          saved in, or {@code null} if there is none
     * @param firstAttempt      whether this is the first attempt to save the
     *                          offset in that transaction
     * @param progress          consumption progress of the subscription
     * 
     * @return consumed event, empty if it has already been applied, or an error
     *         if it is retried in the transaction without a save of its offset
     *         having been observed
     */
    private Mono<Event<K, SpecificRecord>> saveOffset(
            ConsumerRecord<K, byte[]> consumerRecord,
            OffsetTransaction offsetTransaction,
            boolean firstAttempt,
            ConsumerProgress progress) {
        return databaseClient
                .sql(UPDATE_OFFSET_SQL.formatted(eventSchema))
                .bind(TOPIC_COLUMN, consumerRecord.topic())
                .bind(PARTITION_COLUMN, consumerRecord.partition())
                .bind(OFFSET_COLUMN, consumerRecord.offset())
                .fetch()
                .rowsUpdated()
                .flatMap(rowsUpdated -> {
                    if (rowsUpdated > 0) {
                        if (offsetTransaction != null) {
                            offsetTransaction.registerSave(consumerRecord);
                        }

                        updateLastOffset(consumerRecord, consumerRecord.offset());

                        return transformed(consumerRecord);
                    }

                    if (offsetTransaction == null) {
                        return proceed(consumerRecord, progress, "it is not consumed in a usable transaction");
                    }

                    if (!firstAttempt) {
                        // only an observed save proves that this transaction holds the offset, as an
                        // attempt cancelled while waiting for the row lock may have found it saved by
                        // another consumer

                        if (offsetTransaction.hasSaved(consumerRecord)) {
                            return transformed(consumerRecord);
                        }

                        return Mono.error(() -> new IllegalStateException(UNSAVED_RETRY_MESSAGE.formatted(
                                consumerRecord.offset(),
                                new TopicPartition(consumerRecord.topic(), consumerRecord.partition()))));
                    }

                    if (!progress.isLatest(consumerRecord)) {
                        return proceed(
                                consumerRecord,
                                progress,
                                "a later event of the partition started saving its offset before it completed,"
                                        + " e.g. events are processed concurrently");
                    }

                    return proceedUnlessApplied(consumerRecord, progress);
                });
    }

    /**
     * Proceeds with an event unless its stored offset proves it has already
     * been applied, in which case the event is skipped.
     * 
     * @param consumerRecord event whose offset was not saved
     * @param progress       consumption progress of the subscription
     * 
     * @return consumed event, or empty if it has already been applied
     */
    private Mono<Event<K, SpecificRecord>> proceedUnlessApplied(
            ConsumerRecord<K, byte[]> consumerRecord, ConsumerProgress progress) {
        return storedOffset(new TopicPartition(consumerRecord.topic(), consumerRecord.partition()))
                .map(Optional::of)
                .defaultIfEmpty(Optional.empty())
                .flatMap(storedOffset -> {
                    if (storedOffset.isPresent() && storedOffset.get() >= consumerRecord.offset()) {
                        return skip(consumerRecord, storedOffset.get(), progress);
                    }

                    return proceed(consumerRecord, progress, "its topic_offsets row is missing or was lowered");
                });
    }

    /**
     * Skips an event which has already been applied. Its acknowledgement runs
     * when the transaction completes.
     * 
     * @param consumerRecord skipped event
     * @param storedOffset   stored offset proving the event was applied
     * @param progress       consumption progress of the subscription
     * 
     * @return empty {@link Mono}
     */
    private Mono<Event<K, SpecificRecord>> skip(
            ConsumerRecord<K, byte[]> consumerRecord,
            long storedOffset,
            ConsumerProgress progress) {
        updateLastOffset(consumerRecord, storedOffset);

        if (meterRegistry.isPresent()) {
            Counter
                    .builder(MICROMETER_SKIPPED_COUNTER_NAME)
                    .description(MICROMETER_SKIPPED_COUNTER_DESC)
                    .tags(MICROMETER_TAG_TOPIC, consumerRecord.topic())
                    .tags(MICROMETER_TAG_PARTITION, Integer.toString(consumerRecord.partition()))
                    .tags(MICROMETER_TAG_GROUP_ID, groupId)
                    .tags(MICROMETER_TAG_CLIENT_ID, clientId(consumerRecord.topic()))
                    .register(meterRegistry.get())
                    .increment();
        }

        progress.skipped(consumerRecord, storedOffset);

        return Mono.empty();
    }

    /**
     * Processes an event whose offset could not be saved, as it cannot be proven
     * to have been applied.
     * 
     * @param consumerRecord processed event
     * @param progress       consumption progress of the subscription
     * @param reason         why the event is not skipped
     * 
     * @return consumed event
     */
    private Mono<Event<K, SpecificRecord>> proceed(
            ConsumerRecord<K, byte[]> consumerRecord,
            ConsumerProgress progress,
            String reason) {
        progress.proceeded(consumerRecord, reason);

        return transformed(consumerRecord);
    }

    /**
     * Transforms a given event into an {@link Event} lazily, when the returned
     * {@link Mono} is subscribed to.
     * 
     * @param consumerRecord event to transform
     * 
     * @return transformed event
     */
    private Mono<Event<K, SpecificRecord>> transformed(ConsumerRecord<K, byte[]> consumerRecord) {
        return Mono.fromSupplier(() -> eventTransformer.transform(consumerRecord));
    }

    /**
     * Updates the latest processed offset of a given event's partition, used for
     * monitoring consumer lag.
     * 
     * @param consumerRecord event whose partition's offset is updated
     * @param offset         latest processed offset of the partition
     */
    private void updateLastOffset(ConsumerRecord<K, byte[]> consumerRecord, long offset) {
        lastOffsets.put(new TopicPartition(consumerRecord.topic(), consumerRecord.partition()), offset);
    }

    /**
     * Returns the Kafka client id of a given topic's consumer, also used for
     * tagging Micrometer metrics.
     * 
     * @param topic subscribed topic
     * 
     * @return client id of the topic's consumer
     */
    private String clientId(String topic) {
        return "consumer-" + topic;
    }

    /**
     * Computes the consumer lag, i.e. the difference between the latest event in
     * the source topic partition and the latest processed event from that topic
     * partition.
     * 
     * @param topicPartition topic partition for which the consumer lag will be
     *                       computed
     * 
     * @return computed consumer lag
     */
    private double computeLag(TopicPartition topicPartition) {
        try {
            var topicLatestOffset = adminClient
                    .listOffsets(
                            Map.of(topicPartition, OffsetSpec.latest()),
                            new ListOffsetsOptions(IsolationLevel.READ_COMMITTED))
                    .partitionResult(topicPartition)
                    .get()
                    .offset();

            // subtract 2 (one for commit record and one because the latest offset indicates
            // the next offset)

            return topicLatestOffset - lastOffsets.get(topicPartition) - 2;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();

            throw new IllegalStateException("Unable to compute consumer lag for " + topicPartition, e);
        } catch (ExecutionException e) {
            throw new IllegalStateException("Unable to compute consumer lag for " + topicPartition, e);
        }
    }
}
