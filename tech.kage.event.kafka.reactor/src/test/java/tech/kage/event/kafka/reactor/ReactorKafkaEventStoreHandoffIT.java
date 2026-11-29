/*
 * Copyright (c) 2026, Dariusz Szpakowski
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

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.awaitility.Awaitility.await;
import static org.junit.jupiter.api.Named.named;
import static org.junit.jupiter.params.provider.Arguments.arguments;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Arrays;
import java.util.Collection;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.function.UnaryOperator;
import java.util.stream.Collectors;
import java.util.stream.LongStream;
import java.util.stream.Stream;

import org.apache.avro.specific.SpecificRecord;
import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.MemberToRemove;
import org.apache.kafka.clients.admin.RemoveMembersFromConsumerGroupOptions;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecords;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.EnableAutoConfiguration;
import org.springframework.boot.autoconfigure.kafka.KafkaProperties;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.boot.testcontainers.service.connection.ServiceConnection;
import org.springframework.context.annotation.Bean;
import org.springframework.core.io.Resource;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.r2dbc.connection.R2dbcTransactionManager;
import org.springframework.r2dbc.core.DatabaseClient;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.reactive.TransactionContextManager;
import org.springframework.transaction.reactive.TransactionalOperator;
import org.springframework.transaction.support.DefaultTransactionDefinition;
import org.springframework.util.StringUtils;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.containers.Network;
import org.testcontainers.containers.PostgreSQLContainer;
import org.testcontainers.containers.wait.strategy.Wait;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.kafka.KafkaContainer;
import org.testcontainers.utility.DockerImageName;

import io.atleon.kafka.KafkaReceiverOptions;
import io.atleon.kafka.KafkaSender;
import io.atleon.kafka.KafkaSenderOptions;
import io.atleon.kafka.ReceptionListener;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.r2dbc.spi.ConnectionFactories;
import io.r2dbc.spi.ConnectionFactory;
import io.r2dbc.spi.ConnectionFactoryOptions;
import reactor.core.Disposable;
import reactor.core.Disposables;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;
import reactor.core.scheduler.Schedulers;
import reactor.util.retry.Retry;
import tech.kage.event.Event;

/**
 * Integration tests for {@link ReactorKafkaEventStore} guarantees when several
 * consumers process the same partition, e.g. during rebalances, and for its
 * behaviour outside the intended usage.
 * 
 * <p>
 * Each test uses its own topic and consumer groups. Consumers are built here
 * rather than taken from the application context so that tests can observe
 * revocations, assignments and acknowledgements.
 * 
 * @author Dariusz Szpakowski
 */
@SpringBootTest(classes = {
        ReactorKafkaEventStoreAutoConfiguration.class,
        ReactorKafkaEventStoreHandoffIT.TestConfig.class }, properties = {
                "logging.level.org.springframework.r2dbc=INFO",
                "logging.level.io.r2dbc.postgresql.QUERY=INFO",
                "logging.level.io.r2dbc.postgresql.PARAM=INFO" })
@ActiveProfiles("test")
@Testcontainers
@ExtendWith(OutputCaptureExtension.class)
@SuppressWarnings("java:S1192") // descriptions of assertions and waits read better as literals
class ReactorKafkaEventStoreHandoffIT {
    // UUT
    @Autowired
    ReactorKafkaEventStore<String, SpecificRecord> eventStore;

    @Autowired
    KafkaSender<Object, byte[]> kafkaSender;

    @Autowired
    KafkaSenderLifecycle kafkaSenderLifecycle;

    @Autowired
    KafkaProperties kafkaProperties;

    @Autowired
    DatabaseClient databaseClient;

    @Autowired
    ReactorKafkaEventTransformer eventTransformer;

    @Autowired
    TransactionalOperator transactionalOperator;

    @Autowired
    KafkaAdmin kafkaAdmin;

    @Autowired
    MeterRegistry meterRegistry;

    static final Duration TIMEOUT = Duration.ofSeconds(60);
    static final Duration GRACE_PERIOD = Duration.ofSeconds(30);

    /**
     * Upper bound for a rebalance that does not wait for the grace period.
     */
    static final Duration FAST_REBALANCE = Duration.ofSeconds(10);

    /**
     * More events than Atleon's default limit of in-flight records (4096).
     */
    static final int EVENTS_BEYOND_IN_FLIGHT_LIMIT = 4100;

    static final String EVENT_SCHEMA = "events";
    static final String REPLAY_EVENT_SCHEMA = "events_replay";

    static final String TOPIC_COLUMN = "topic";
    static final String PARTITION_COLUMN = "partition";
    static final String OFFSET_COLUMN = "offset";

    /**
     * Static member ids. Partitions are assigned to static members in the order
     * of their ids, so a member with the preferred id takes over the partition
     * from a member with the other id when it joins.
     */
    static final String PREFERRED_INSTANCE_ID = "member-a";
    static final String OTHER_INSTANCE_ID = "member-b";

    String topic;

    TopicPartition partition;

    final Disposable.Composite subscriptions = Disposables.composite();

    // opened in tear down so that no transaction stays held
    final List<Sinks.Empty<Void>> gates = new CopyOnWriteArrayList<>();

    static final Network network = Network.newNetwork();

    @SuppressWarnings("resource")
    @Container
    static final KafkaContainer kafka = new KafkaContainer("apache/kafka-native:3.8.1").withNetwork(network);

    @SuppressWarnings("resource")
    @Container
    static final GenericContainer<?> schemaRegistry = new GenericContainer<>(
            DockerImageName.parse("confluentinc/cp-schema-registry:7.8.0"))
            .dependsOn(kafka)
            .withNetwork(network)
            .withExposedPorts(8081)
            .withEnv("SCHEMA_REGISTRY_HOST_NAME", "schema-registry")
            .withEnv("SCHEMA_REGISTRY_LISTENERS", "http://0.0.0.0:8081")
            .withEnv("SCHEMA_REGISTRY_KAFKASTORE_BOOTSTRAP_SERVERS",
                    "PLAINTEXT://%s:9092".formatted(kafka.getNetworkAliases().get(0)))
            .waitingFor(Wait.forHttp("/subjects").forStatusCode(200));

    @Container
    @ServiceConnection
    static final PostgreSQLContainer<?> postgres = new PostgreSQLContainer<>("postgres:15-alpine");

    @DynamicPropertySource
    static void overrideProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.kafka.bootstrap-servers", kafka::getBootstrapServers);

        registry.add(
                "spring.kafka.properties.schema.registry.url",
                () -> "http://%s:%s".formatted(schemaRegistry.getHost(), schemaRegistry.getFirstMappedPort()));
    }

    @TestConfiguration
    @EnableAutoConfiguration
    static class TestConfig {
        @Bean
        MeterRegistry meterRegistry() {
            return new SimpleMeterRegistry();
        }
    }

    @BeforeEach
    void setUp(@Value("classpath:/test-data/events/ddl.sql") Resource ddl) throws IOException {
        topic = "handoff_" + System.nanoTime() + "_events";
        partition = new TopicPartition(topic, 0);

        kafkaAdmin.createOrModifyTopics(TopicBuilder.name(topic).build());

        databaseClient
                .sql(ddl.getContentAsString(StandardCharsets.UTF_8))
                .fetch()
                .rowsUpdated()
                .block(TIMEOUT);
    }

    @AfterEach
    void tearDown() {
        // let held transactions finish before the next test truncates the tables

        gates.forEach(Sinks.Empty::tryEmitEmpty);

        subscriptions.dispose();

        await("no open transactions")
                .atMost(TIMEOUT)
                .until(() -> openTransactions() == 0);
    }

    @ParameterizedTest
    @MethodSource("skipCounting")
    void skipsEventsAlreadyApplied(boolean metered, long countedSkips, CapturedOutput output) {
        // Given
        saveEvents(3);

        var member = member(newGroup(), metered);

        var firstEmitted = new CountDownLatch(1);
        var offsetSaving = gate();

        // the consumer receives the events but saves their offsets only once the
        // gate opens

        var subscriber = subscribe(member.store
                .subscribe(topic)
                .concatMap(event -> {
                    firstEmitted.countDown();

                    return offsetSaving
                            .asMono()
                            .then(event.flatMap(this::apply).as(transactionalOperator::transactional));
                }));

        await("first event emitted")
                .atMost(TIMEOUT)
                .until(() -> firstEmitted.getCount() == 0);

        // meanwhile another consumer applies offsets 0 and 1

        setStoredOffset(1);

        // When
        // the consumer saves the offsets of the events it has received
        offsetSaving.tryEmitEmpty();

        // Then
        await("offset 2 processed")
                .atMost(TIMEOUT)
                .until(() -> subscriber.offsets().contains(2L));

        assertThat(subscriber.offsets())
                .describedAs("processed offsets")
                .containsExactly(2L);

        assertThat(projection())
                .describedAs("applied offsets")
                .isEqualTo(Map.of(2L, 1L));

        assertThat(skipped(member))
                .describedAs("skipped events counted")
                .isEqualTo(countedSkips);

        // only the first skip's WARN says further skips are logged at DEBUG

        assertThat(count(output, "further skips of this partition are logged at DEBUG"))
                .describedAs("skips logged at WARN")
                .isEqualTo(1);

        await("all records acknowledged")
                .atMost(TIMEOUT)
                .until(() -> member.inFlight.get() == 0);

        assertThat(storedOffset())
                .describedAs("stored offset")
                .hasValue(2L);
    }

    static Stream<Arguments> skipCounting() {
        return Stream.of(
                arguments(named("with meter registry", true), 2L),
                arguments(named("without meter registry", false), 0L));
    }

    @ParameterizedTest
    @MethodSource("competingTransactionOutcomes")
    void appliesEventOnceWhenCompetingTransactionCompletes(
            Consumer<Sinks.Empty<Void>> completion,
            List<Long> expectedProcessedOffsets,
            long expectedSkipped) {
        // Given
        saveEvents(1);

        var first = member(newGroup());
        var second = member(newGroup());

        var firstHolding = new CountDownLatch(1);
        var firstGate = gate();

        subscribe(inTransaction(first.store, e -> hold(e, firstHolding, firstGate)));

        await("first consumer holding its transaction")
                .atMost(TIMEOUT)
                .until(() -> firstHolding.getCount() == 0);

        var secondSubscriber = subscribe(documented(second));

        await("second consumer waiting for the offset row lock")
                .atMost(TIMEOUT)
                .until(() -> lockWaiters() > 0);

        // When
        completion.accept(firstGate);

        // Then
        await("offset 0 processed or skipped by second consumer")
                .atMost(TIMEOUT)
                .until(() -> secondSubscriber.offsets().size() + skipped(second) == 1);
        await("record acknowledged by second consumer")
                .atMost(TIMEOUT)
                .until(() -> second.inFlight.get() == 0);

        assertThat(secondSubscriber.offsets())
                .describedAs("offsets processed by second consumer")
                .isEqualTo(expectedProcessedOffsets);

        assertThat(skipped(second))
                .describedAs("events skipped by second consumer")
                .isEqualTo(expectedSkipped);

        assertThat(projection())
                .describedAs("applied offsets")
                .isEqualTo(Map.of(0L, 1L));
    }

    static Stream<Arguments> competingTransactionOutcomes() {
        Consumer<Sinks.Empty<Void>> commit = Sinks.Empty::tryEmitEmpty;
        Consumer<Sinks.Empty<Void>> rollBack = gate -> gate.tryEmitError(new IllegalStateException("test rollback"));

        return Stream.of(
                arguments(named("competing transaction commits", commit), List.of(), 1L),
                arguments(named("competing transaction rolls back", rollBack), List.of(0L), 0L));
    }

    @Test
    void appliesEventRetriedInsideTransaction() {
        // Given
        saveEvents(2);

        var member = member(newGroup());

        var failures = new AtomicInteger();

        // processing of the first event fails once and is retried inside its
        // transaction

        var retriedInsideTransaction = member.store
                .subscribe(topic)
                .concatMap(event -> event
                        .flatMap(e -> failures.getAndIncrement() == 0
                                ? testFailure()
                                : apply(e))
                        .retry(1)
                        .as(transactionalOperator::transactional));

        // When
        subscribe(retriedInsideTransaction);

        // Then
        await("both events applied")
                .atMost(TIMEOUT)
                .until(() -> projection().size() == 2);

        assertThat(projection())
                .describedAs("applied offsets")
                .isEqualTo(appliedOnce(2));

        assertThat(skipped(member))
                .describedAs("skipped events")
                .isZero();

        assertThat(storedOffset())
                .describedAs("stored offset")
                .hasValue(1L);
    }

    @ParameterizedTest
    @MethodSource("cancelledStatementCompetingTransactionOutcomes")
    void appliesEventOnceWhenStatementIsCancelledDuringRetryInsideTransaction(
            Consumer<Sinks.Empty<Void>> completion,
            List<Long> expectedProcessedOffsets) {
        // Given
        saveEvents(2);

        var holder = member(newGroup());
        var member = member(newGroup());

        var holding = new CountDownLatch(1);
        var holderGate = gate();

        // the holder applies only the first event and keeps its transaction open
        // until the gate opens

        subscribe(inTransaction(holder.store, e -> hold(e, holding, holderGate)).take(1));

        await("transaction held")
                .atMost(TIMEOUT)
                .until(() -> holding.getCount() == 0);

        var timeouts = new AtomicInteger();
        var failures = new CopyOnWriteArrayList<Throwable>();

        // the statement waiting for the offset row lock times out and is retried
        // inside its transaction, and the consumer resubscribes when the event
        // fails

        var retriedAfterCancellation = member.store
                .subscribe(topic)
                .concatMap(event -> event
                        .flatMap(this::apply)
                        .timeout(Duration.ofSeconds(2))
                        .doOnError(TimeoutException.class, e -> timeouts.incrementAndGet())
                        .retryWhen(Retry.max(20).filter(TimeoutException.class::isInstance))
                        .as(transactionalOperator::transactional))
                .doOnError(failures::add)
                .retryWhen(Retry.fixedDelay(Long.MAX_VALUE, Duration.ofSeconds(1)));

        var subscriber = subscribe(retriedAfterCancellation);

        await("consumer waiting for the offset row lock")
                .atMost(TIMEOUT)
                .until(() -> lockWaiters() > 0);
        await("statement waiting for the lock timed out")
                .atMost(TIMEOUT)
                .until(() -> timeouts.get() > 0);

        // When
        completion.accept(holderGate);

        // Then
        await("offset 1 processed")
                .atMost(TIMEOUT)
                .until(() -> subscriber.offsets().contains(1L));

        assertThat(projection())
                .describedAs("applied offsets")
                .isEqualTo(appliedOnce(2));

        assertThat(subscriber.offsets())
                .describedAs("offsets processed by the consumer")
                .isEqualTo(expectedProcessedOffsets);

        assertThat(failures)
                .describedAs("failures the consumer resubscribed after")
                .singleElement()
                .satisfies(failure -> assertThat(failure)
                        .isInstanceOf(IllegalStateException.class)
                        .hasMessageContaining("no earlier attempt was seen to save it"));
    }

    static Stream<Arguments> cancelledStatementCompetingTransactionOutcomes() {
        Consumer<Sinks.Empty<Void>> commit = Sinks.Empty::tryEmitEmpty;
        Consumer<Sinks.Empty<Void>> rollBack = gate -> gate.tryEmitError(new IllegalStateException("test rollback"));

        return Stream.of(
                arguments(named("competing transaction commits", commit), List.of(1L)),
                arguments(named("competing transaction rolls back", rollBack), List.of(0L, 1L)));
    }

    @Test
    void skipsEventRetriedAfterCommit() {
        // Given
        saveEvents(1);

        var member = member(newGroup());

        var failures = new AtomicInteger();

        // the first event fails once after its transaction commits and is retried

        var retriedAfterCommit = member.store
                .subscribe(topic)
                .concatMap(event -> event
                        .flatMap(this::apply)
                        .as(transactionalOperator::transactional)
                        .flatMap(e -> failures.getAndIncrement() == 0
                                ? testFailure()
                                : Mono.just(e))
                        .retry(1));

        // When
        var subscriber = subscribe(retriedAfterCommit);

        // Then
        await("retried event skipped")
                .atMost(TIMEOUT)
                .until(() -> skipped(member) == 1);

        assertThat(projection())
                .describedAs("applied offsets")
                .isEqualTo(Map.of(0L, 1L));

        assertThat(subscriber.offsets())
                .describedAs("processed offsets")
                .isEmpty();
    }

    @ParameterizedTest
    @MethodSource("unusableTransactions")
    void reprocessesEventRetriedOutsideUsableTransaction(
            UnusableTransaction unusableTransaction, CapturedOutput output) {
        // Given
        saveEvents(1);

        var member = member(newGroup());

        var transaction = unusableTransaction.apply(this);

        var failures = new AtomicInteger();

        // the first event fails once after it is applied and is retried, both
        // outside a usable transaction

        var retriedOutsideUsableTransaction = member.store
                .subscribe(topic)
                .concatMap(event -> event
                        .flatMap(this::apply)
                        .flatMap(e -> failures.getAndIncrement() == 0
                                ? testFailure()
                                : Mono.just(e))
                        .retry(1)
                        .as(transaction));

        // When
        var subscriber = subscribe(retriedOutsideUsableTransaction);

        // Then
        await("offset 0 processed")
                .atMost(TIMEOUT)
                .until(() -> subscriber.offsets().contains(0L));

        assertThat(projection())
                .describedAs("applied offsets")
                .isEqualTo(Map.of(0L, 2L));

        assertThat(skipped(member))
                .describedAs("skipped events")
                .isZero();

        assertThat(count(output, "consumed outside a transaction"))
                .describedAs("missing transaction warnings")
                .isEqualTo(1);
    }

    static Stream<Arguments> unusableTransactions() {
        UnusableTransaction noTransaction = test -> UnaryOperator.identity();

        UnusableTransaction otherConnectionFactory = test -> test.otherTransactionalOperator()::transactional;

        UnusableTransaction noSynchronization = test -> event -> event
                .contextWrite(TransactionContextManager.createTransactionContext());

        UnusableTransaction noActualTransaction = test -> TransactionalOperator.create(
                new R2dbcTransactionManager(test.databaseClient.getConnectionFactory()),
                new DefaultTransactionDefinition(TransactionDefinition.PROPAGATION_SUPPORTS))::transactional;

        return Stream.of(
                arguments(named("no transaction", noTransaction)),
                arguments(named("transaction of another ConnectionFactory", otherConnectionFactory)),
                arguments(named("transaction context without synchronization", noSynchronization)),
                arguments(named("no actual transaction", noActualTransaction)));
    }

    /**
     * Consumes an event in a way in which its saved offset does not commit
     * together with the projection.
     */
    interface UnusableTransaction
            extends Function<ReactorKafkaEventStoreHandoffIT, UnaryOperator<Mono<Event<String, SpecificRecord>>>> {
    }

    @Test
    void appliesEventRetriedBeforeProcessingInTransactionOfAnotherConnectionFactory() {
        // Given
        saveEvents(1);

        var member = member(newGroup());

        var otherTransactionalOperator = otherTransactionalOperator();

        var failures = new AtomicInteger();

        // the first attempt saves the offset outside a transaction and fails
        // before applying the event

        var retriedBeforeProcessing = member.store
                .subscribe(topic)
                .concatMap(event -> event
                        .flatMap(e -> failures.getAndIncrement() == 0
                                ? testFailure()
                                : apply(e))
                        .retry(1)
                        .as(otherTransactionalOperator::transactional));

        // When
        var subscriber = subscribe(retriedBeforeProcessing);

        // Then
        await("offset 0 processed")
                .atMost(TIMEOUT)
                .until(() -> subscriber.offsets().contains(0L));

        assertThat(projection())
                .describedAs("applied offsets")
                .isEqualTo(Map.of(0L, 1L));

        assertThat(skipped(member))
                .describedAs("skipped events")
                .isZero();
    }

    @Test
    void doesNotStallWhenEventMonosAreDropped() {
        // Given
        saveEvents(EVENTS_BEYOND_IN_FLIGHT_LIMIT);

        var member = member(newGroup());

        // When
        var received = member.store
                .subscribe(topic)
                .take(EVENTS_BEYOND_IN_FLIGHT_LIMIT)
                .count()
                .block(TIMEOUT);

        // Then
        assertThat(received)
                .describedAs("received events")
                .isEqualTo(EVENTS_BEYOND_IN_FLIGHT_LIMIT);
    }

    @Test
    void processesEventOvertakenByLaterEvent(CapturedOutput output) {
        // Given
        saveEvents(2);

        var member = member(newGroup());

        var laterCommitted = gate();
        var emitted = new AtomicInteger();

        // events are processed concurrently and the first one is processed only
        // after the second one commits

        var firstOvertaken = member.store
                .subscribe(topic)
                .flatMap(
                        event -> emitted.getAndIncrement() == 0
                                ? laterCommitted
                                        .asMono()
                                        .then(event.flatMap(this::apply).as(transactionalOperator::transactional))
                                : event
                                        .flatMap(this::apply)
                                        .as(transactionalOperator::transactional)
                                        .doOnSuccess(e -> laterCommitted.tryEmitEmpty()),
                        2);

        // When
        var subscriber = subscribe(firstOvertaken);

        // Then
        await("both events processed")
                .atMost(TIMEOUT)
                .until(() -> subscriber.offsets().size() == 2);

        assertThat(projection())
                .describedAs("applied offsets")
                .isEqualTo(appliedOnce(2));

        assertThat(storedOffset())
                .describedAs("stored offset")
                .hasValue(1L);

        assertThat(count(output, "a later event of the partition started saving its offset before it completed"))
                .describedAs("overtaken event errors")
                .isEqualTo(1);
    }

    @ParameterizedTest
    @MethodSource("prefetchingOperators")
    void appliesEventOnceWhenLaterEventsArePrefetchedDuringHandoff(
            UnaryOperator<Flux<Mono<Event<String, SpecificRecord>>>> prefetching,
            int concatMapPrefetch) {
        // Given
        saveEvents(2);

        var first = member(newGroup());
        var second = member(newGroup());

        var firstHolding = new CountDownLatch(1);
        var firstGate = gate();

        // the first consumer applies only the first event and keeps its transaction
        // open until the gate opens

        subscribe(inTransaction(first.store, e -> hold(e, firstHolding, firstGate)).take(1));

        await("first consumer holding its transaction")
                .atMost(TIMEOUT)
                .until(() -> firstHolding.getCount() == 0);

        // the second consumer processes events sequentially, but requests later
        // events while the first one waits for the offset row lock

        var prefetched = second.store
                .subscribe(topic)
                .transform(prefetching)
                .concatMap(
                        event -> event.flatMap(this::apply).as(transactionalOperator::transactional),
                        concatMapPrefetch);

        var secondSubscriber = subscribe(prefetched);

        // the partition's position is read at assignment, so the second consumer
        // receives the first event only if it is assigned before the commit

        await("partition assigned to second consumer")
                .atMost(TIMEOUT)
                .until(() -> second.activePartitions.contains(partition));
        await("second consumer waiting for the offset row lock")
                .atMost(TIMEOUT)
                .until(() -> lockWaiters() > 0);

        // When
        // the first consumer commits
        firstGate.tryEmitEmpty();

        // Then
        await("offset 1 processed by second consumer")
                .atMost(TIMEOUT)
                .until(() -> secondSubscriber.offsets().contains(1L));

        assertThat(projection())
                .describedAs("applied offsets")
                .isEqualTo(appliedOnce(2));

        assertThat(skipped(second))
                .describedAs("events skipped by second consumer")
                .isEqualTo(1);
    }

    static Stream<Arguments> prefetchingOperators() {
        UnaryOperator<Flux<Mono<Event<String, SpecificRecord>>>> publishOn = events -> events
                .publishOn(Schedulers.boundedElastic());
        UnaryOperator<Flux<Mono<Event<String, SpecificRecord>>>> limitRate = events -> events.limitRate(16);
        UnaryOperator<Flux<Mono<Event<String, SpecificRecord>>>> onBackpressureBuffer = Flux::onBackpressureBuffer;
        UnaryOperator<Flux<Mono<Event<String, SpecificRecord>>>> none = UnaryOperator.identity();

        return Stream.of(
                arguments(named("publishOn before concatMap", publishOn), 0),
                arguments(named("limitRate before concatMap", limitRate), 0),
                arguments(named("onBackpressureBuffer before concatMap", onBackpressureBuffer), 0),
                arguments(named("concatMap with prefetch", none), 32));
    }

    @ParameterizedTest
    @MethodSource("missingOrLoweredOffsetRows")
    void processesEventsWhenOffsetRowIsMissingOrLowered(
            Consumer<ReactorKafkaEventStoreHandoffIT> offsetRowChange,
            Optional<Long> expectedStoredOffset,
            CapturedOutput output) {
        // Given
        saveEvents(3);

        var member = member(newGroup());

        var firstEmitted = new CountDownLatch(1);
        var offsetSaving = gate();

        // the consumer receives the events but saves their offsets only once the
        // gate opens

        var subscriber = subscribe(member.store
                .subscribe(topic)
                .concatMap(event -> {
                    firstEmitted.countDown();

                    return offsetSaving
                            .asMono()
                            .then(event.flatMap(this::apply).as(transactionalOperator::transactional));
                }));

        await("first event emitted")
                .atMost(TIMEOUT)
                .until(() -> firstEmitted.getCount() == 0);

        // meanwhile the partition's topic_offsets row is deleted, or lowered right
        // after the update of the first offset

        offsetRowChange.accept(this);

        // When
        // the consumer saves the offsets of the events it has received
        offsetSaving.tryEmitEmpty();

        // Then
        await("all events processed")
                .atMost(TIMEOUT)
                .until(() -> subscriber.offsets().size() == 3);

        assertThat(projection())
                .describedAs("applied offsets")
                .isEqualTo(appliedOnce(3));

        assertThat(subscriber.error)
                .describedAs("subscription error")
                .hasNullValue();

        assertThat(storedOffset())
                .describedAs("stored offset")
                .isEqualTo(expectedStoredOffset);

        assertThat(count(output, "its topic_offsets row is missing or was lowered"))
                .describedAs("missing row errors")
                .isEqualTo(1);
    }

    static Stream<Arguments> missingOrLoweredOffsetRows() {
        Consumer<ReactorKafkaEventStoreHandoffIT> deleteRow = ReactorKafkaEventStoreHandoffIT::deleteStoredOffset;
        Consumer<ReactorKafkaEventStoreHandoffIT> lowerRow = ReactorKafkaEventStoreHandoffIT::lowerStoredOffsetAfterUnsavedOffset;

        return Stream.of(
                arguments(named("row deleted", deleteRow), Optional.empty()),
                arguments(named("row lowered", lowerRow), Optional.of(2L)));
    }

    @Test
    void failsWhenStoredOffsetIsBeyondTopicEnd() {
        // Given
        saveEvents(3);

        insertStoredOffset(10);

        var member = member(newGroup());

        // When
        var subscriber = subscribe(documented(member));

        // Then
        await("subscription failed")
                .atMost(TIMEOUT)
                .until(() -> subscriber.error.get() != null);

        assertThat(subscriber.error.get())
                .describedAs("subscription error")
                .isExactlyInstanceOf(IllegalStateException.class)
                .hasMessageContaining("offset 0 of " + partition)
                .hasMessageContaining("position was reset");

        assertThat(projection())
                .describedAs("applied offsets")
                .isEmpty();
    }

    @Test
    void consumesAfterStoredOffsetBeyondTopicEndIsReset() {
        // Given
        saveEvents(3);

        insertStoredOffset(10);

        var member = member(newGroup());

        var subscriber = subscribe(documented(member));

        await("subscription failed")
                .atMost(TIMEOUT)
                .until(() -> subscriber.error.get() != null);

        // an operator resets the offset with consumers stopped

        setStoredOffset(-1);

        // When
        var resubscriber = subscribe(documented(member));

        // Then
        await("all events processed")
                .atMost(TIMEOUT)
                .until(() -> resubscriber.offsets().size() == 3);

        assertThat(projection())
                .describedAs("applied offsets")
                .isEqualTo(appliedOnce(3));
    }

    @Test
    void failsWhenRunningPositionIsRewound() {
        // Given
        saveEvents(3);

        var member = member(newGroup());

        member.rewindOnce = true;

        // When
        var subscriber = subscribe(documented(member));

        // Then
        await("subscription failed")
                .atMost(TIMEOUT)
                .until(() -> subscriber.error.get() != null);

        assertThat(subscriber.error.get())
                .describedAs("subscription error")
                .isExactlyInstanceOf(IllegalStateException.class)
                .hasMessageContaining("position was reset");

        var applied = projection();

        assertThat(applied)
                .describedAs("applied offsets")
                .isEqualTo(appliedOnce(applied.size()));

        assertThat(skipped(member))
                .describedAs("skipped events")
                .isZero();
    }

    @Test
    void waitsForRevokedTransactionBeforeHandingPartitionOver() {
        // Given
        saveEvents(5);

        var group = newGroup();

        var first = member(group, OTHER_INSTANCE_ID, GRACE_PERIOD);
        var second = member(group, PREFERRED_INSTANCE_ID, GRACE_PERIOD);

        var holding = new CountDownLatch(1);
        var gate = gate();

        subscribe(inTransaction(first.store, e -> offset(e) == 1 ? hold(e, holding, gate) : apply(e)));

        await("transaction held")
                .atMost(TIMEOUT)
                .until(() -> holding.getCount() == 0);

        subscribe(documented(second));

        await("revocation of first consumer started")
                .atMost(TIMEOUT)
                .until(() -> first.revocationStarted.getCount() == 0);

        // a held commit window can only make this pass falsely, never fail falsely

        await()
                .during(Duration.ofSeconds(2))
                .atMost(Duration.ofSeconds(3))
                .untilAsserted(() -> assertThat(second.activePartitions)
                        .describedAs("partitions assigned to second consumer while revoked transaction is open")
                        .isEmpty());

        // When
        gate.tryEmitEmpty();

        // Then
        await("partition handed over to second consumer after commit")
                .atMost(FAST_REBALANCE)
                .until(() -> second.activePartitions.contains(partition));

        await("all events applied")
                .atMost(TIMEOUT)
                .until(() -> projection().size() == 5);

        assertThat(projection())
                .describedAs("applied offsets")
                .isEqualTo(appliedOnce(5));

        assertThat(skipped(first) + skipped(second))
                .describedAs("skipped events")
                .isZero();
    }

    @Test
    void fencesRevokedTransactionAfterGracePeriod() {
        // Given
        saveEvents(3);

        var group = newGroup();
        var gracePeriod = Duration.ofSeconds(2);

        var first = member(group, OTHER_INSTANCE_ID, gracePeriod);
        var second = member(group, PREFERRED_INSTANCE_ID, gracePeriod);

        var holding = new CountDownLatch(1);
        var gate = gate();

        subscribe(inTransaction(first.store, e -> offset(e) == 0 ? hold(e, holding, gate) : apply(e)));

        await("transaction held")
                .atMost(TIMEOUT)
                .until(() -> holding.getCount() == 0);

        var offsetSamples = sampleStoredOffsets();

        // the partition is handed over once the grace period ends, while the
        // transaction is still held

        subscribe(documented(second));

        await("partition assigned to second consumer")
                .atMost(TIMEOUT)
                .until(() -> second.activePartitions.contains(partition));
        await("second consumer waiting for the offset row lock")
                .atMost(TIMEOUT)
                .until(() -> lockWaiters() > 0);

        // When
        gate.tryEmitEmpty();

        // Then
        await("offset 0 skipped by second consumer")
                .atMost(TIMEOUT)
                .until(() -> skipped(second) == 1);
        await("all events applied")
                .atMost(TIMEOUT)
                .until(() -> projection().size() == 3);

        assertThat(projection())
                .describedAs("applied offsets")
                .isEqualTo(appliedOnce(3));

        await("stored offset")
                .atMost(TIMEOUT)
                .until(() -> storedOffset().equals(Optional.of(2L)));

        assertThat(offsetSamples)
                .describedAs("stored offsets over time")
                .isSorted();
    }

    @Test
    void doesNotApplyEventTwiceAfterPartitionLoss() throws Exception {
        // Given
        saveEvents(2);

        var group = newGroup();
        var member = member(group);

        var holding = new CountDownLatch(1);
        var gate = gate();

        subscribe(inTransaction(
                member.store,
                e -> offset(e) == 0 && holding.getCount() > 0 ? hold(e, holding, gate) : apply(e)));

        await("transaction held")
                .atMost(TIMEOUT)
                .until(() -> holding.getCount() == 0);

        // the partition is lost while the transaction is held and then reassigned

        removeMembers(group);

        await("partitions lost")
                .atMost(TIMEOUT)
                .until(() -> member.partitionsLost.getCount() == 0);
        await("partition reassigned")
                .atMost(TIMEOUT)
                .until(() -> member.activations.get() >= 2);

        // When
        gate.tryEmitEmpty();

        // Then
        await("all events applied")
                .atMost(TIMEOUT)
                .until(() -> projection().size() == 2);
        await("re-emitted offset 0 skipped")
                .atMost(TIMEOUT)
                .until(() -> skipped(member) == 1);

        assertThat(projection())
                .describedAs("applied offsets")
                .isEqualTo(appliedOnce(2));
    }

    @Test
    void doesNotLoseConcurrentlyProcessedEventAfterPartitionLoss() throws Exception {
        // Given
        saveEvents(2);

        var group = newGroup();
        var member = member(group);

        var emissions = new AtomicInteger();
        var firstStart = gate();
        var secondHolding = new CountDownLatch(1);
        var secondGate = gate();

        // not opened in tear down, so that no further event starts a transaction
        // while the subscription is disposed
        var slotsTaken = Sinks.<Void>empty();

        // the events are processed concurrently and keep their slots, so that only
        // offset 0 is emitted again once the partition is lost. offset 1 holds the
        // offset row and offset 0 then waits for it

        var concurrent = member.store
                .subscribe(topic)
                .flatMap(event -> {
                    var processing = switch (emissions.getAndIncrement()) {
                        case 0 -> firstStart.asMono().then(event.flatMap(this::apply));
                        case 1 -> event.flatMap(e -> hold(e, secondHolding, secondGate));
                        default -> event.flatMap(this::apply);
                    };

                    return Mono.when(processing.as(transactionalOperator::transactional), slotsTaken.asMono());
                }, 3);

        subscriptions.add(concurrent.subscribe());

        await("offset 1 holding its transaction")
                .atMost(TIMEOUT)
                .until(() -> secondHolding.getCount() == 0);

        firstStart.tryEmitEmpty();

        await("offset 0 waiting for the offset row lock")
                .atMost(TIMEOUT)
                .until(() -> lockWaiters() == 1);

        // the partition is lost while both transactions are open and then
        // reassigned, and offset 0 is emitted again

        removeMembers(group);

        await("partitions lost")
                .atMost(TIMEOUT)
                .until(() -> member.partitionsLost.getCount() == 0);
        await("redelivered offset 0 waiting for the offset row lock")
                .atMost(TIMEOUT)
                .until(() -> lockWaiters() == 2);

        // When
        // offset 1 commits
        secondGate.tryEmitEmpty();

        // Then
        await("both copies of offset 0 applied or skipped")
                .atMost(TIMEOUT)
                .until(() -> projection().getOrDefault(0L, 0L) + skipped(member) == 2);

        assertThat(projection())
                .describedAs("applied offsets")
                .containsKeys(0L, 1L);
    }

    @Test
    void skipsStalledEventAppliedByAnotherMemberAfterPartitionReturns(CapturedOutput output) throws Exception {
        // Given
        saveEvents(3);

        var group = newGroup();
        var gracePeriod = Duration.ofSeconds(2);

        var first = member(group, OTHER_INSTANCE_ID, gracePeriod);
        var second = member(group, PREFERRED_INSTANCE_ID, gracePeriod);

        var stalling = new CountDownLatch(1);
        var gate = gate();
        var stalled = new AtomicBoolean();

        // the first event's transaction stalls before the event store saves its offset

        subscribe(first.store
                .subscribe(topic)
                .concatMap(event -> (stalled.compareAndSet(false, true)
                        ? Mono.fromRunnable(stalling::countDown).then(gate.asMono())
                        : Mono.<Void>empty())
                        .then(event.flatMap(this::apply))
                        .as(transactionalOperator::transactional)));

        await("first event's transaction stalled")
                .atMost(TIMEOUT)
                .until(() -> stalling.getCount() == 0);

        var secondSubscriber = subscribe(documented(second));

        await("all events applied by second consumer")
                .atMost(TIMEOUT)
                .until(() -> projection().size() == 3);
        await("stored offset")
                .atMost(TIMEOUT)
                .until(() -> storedOffset().equals(Optional.of(2L)));

        // the partition returns to the first consumer while its transaction is
        // still stalled

        secondSubscriber.disposable.dispose();

        removeMembers(group, PREFERRED_INSTANCE_ID);

        await("partition reassigned to first consumer")
                .atMost(TIMEOUT)
                .until(() -> first.activations.get() >= 2);

        // When
        gate.tryEmitEmpty();

        // Then
        await("stalled event skipped")
                .atMost(TIMEOUT)
                .until(() -> skipped(first) == 1);

        assertThat(projection())
                .describedAs("applied offsets")
                .isEqualTo(appliedOnce(3));

        assertThat(count(output, "it is processed anyway"))
                .describedAs("processed anyway errors")
                .isZero();
    }

    @Test
    void appliesEventOnceWhenRetriedAcrossRebalance() {
        // Given
        saveEvents(3);

        var group = newGroup();

        var first = member(group);
        var second = member(group);

        var failed = new CountDownLatch(1);
        var failures = new AtomicInteger();

        subscribe(inTransaction(
                first.store,
                e -> offset(e) == 0 && failures.getAndIncrement() == 0
                        ? testFailure()
                        : apply(e))
                .doOnError(e -> failed.countDown())
                .retryWhen(Retry.fixedDelay(Long.MAX_VALUE, Duration.ofSeconds(3))));

        await("first consumer failed")
                .atMost(TIMEOUT)
                .until(() -> failed.getCount() == 0);

        // When
        subscribe(documented(second).retryWhen(Retry.fixedDelay(Long.MAX_VALUE, Duration.ofSeconds(1))));

        // Then
        await("all events applied")
                .atMost(TIMEOUT)
                .until(() -> projection().size() == 3);

        assertThat(projection())
                .describedAs("applied offsets")
                .isEqualTo(appliedOnce(3));
    }

    @Test
    void handsPartitionOverEarlyWhenCallerSkipsFailedEvent() {
        // Given
        saveEvents(4);

        var group = newGroup();

        var first = member(group, OTHER_INSTANCE_ID, GRACE_PERIOD);
        var second = member(group, PREFERRED_INSTANCE_ID, GRACE_PERIOD);

        subscribe(first.store
                .subscribe(topic)
                .concatMap(event -> event
                        .flatMap(e -> offset(e) == 1
                                ? testFailure()
                                : apply(e))
                        .as(transactionalOperator::transactional)
                        .onErrorResume(IllegalStateException.class, e -> Mono.empty())));

        await("events applied")
                .atMost(TIMEOUT)
                .until(() -> projection().keySet().equals(Set.of(0L, 2L, 3L)));
        await("all records acknowledged")
                .atMost(TIMEOUT)
                .until(() -> first.inFlight.get() == 0);

        // When
        subscribe(documented(second));

        // Then
        await("partition assigned to second consumer without waiting for the grace period")
                .atMost(FAST_REBALANCE)
                .until(() -> second.activePartitions.contains(partition));
    }

    @Test
    void acknowledgesRecordCancelledDuringLockWait() {
        // Given
        saveEvents(2);

        var holder = member(newGroup());

        var group = newGroup();

        var member = member(group, OTHER_INSTANCE_ID, GRACE_PERIOD);
        var joiner = member(group, PREFERRED_INSTANCE_ID, GRACE_PERIOD);

        var holding = new CountDownLatch(1);
        var holderGate = gate();

        subscribe(inTransaction(holder.store, e -> hold(e, holding, holderGate)).take(1));

        await("transaction held")
                .atMost(TIMEOUT)
                .until(() -> holding.getCount() == 0);

        var timedOut = new CountDownLatch(1);

        subscribe(member.store
                .subscribe(topic)
                .concatMap(event -> event
                        .flatMap(this::apply)
                        .as(transactionalOperator::transactional)
                        .timeout(Duration.ofSeconds(1))
                        .onErrorResume(TimeoutException.class, e -> {
                            timedOut.countDown();

                            return Mono.empty();
                        })));

        await("consumer waiting for the offset row lock")
                .atMost(TIMEOUT)
                .until(() -> lockWaiters() > 0);
        await("transaction timed out")
                .atMost(TIMEOUT)
                .until(() -> timedOut.getCount() == 0);

        // the cancelled transaction rolls back once its statement completes

        holderGate.tryEmitEmpty();

        await("offset 1 applied")
                .atMost(TIMEOUT)
                .until(() -> projection().containsKey(1L));
        await("all records acknowledged")
                .atMost(TIMEOUT)
                .until(() -> member.inFlight.get() == 0);

        // When
        subscribe(documented(joiner));

        // Then
        await("partition assigned to joining consumer without waiting for the grace period")
                .atMost(FAST_REBALANCE)
                .until(() -> joiner.activePartitions.contains(partition));

        assertThat(projection())
                .describedAs("applied offsets")
                .isEqualTo(appliedOnce(2));
    }

    @Test
    void appliesEventsOnceUnderRepeatedRebalancesWithBackpressure() {
        // Given
        var partitionCount = 2;
        var eventCount = 30;

        kafkaAdmin.createOrModifyTopics(TopicBuilder.name(topic).partitions(partitionCount).build());

        saveEvents(eventCount);

        var group = newGroup();

        Consumer<Map<String, Object>> smallPolls = props -> props.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 5);

        var main = member(group, null, GRACE_PERIOD, EVENT_SCHEMA, smallPolls);

        subscribe(slowDocumented(main).retryWhen(Retry.backoff(Long.MAX_VALUE, Duration.ofMillis(500))));

        // members joining and leaving have connections of their own, like members in
        // other processes, so that disposing one while it commits leaks nothing

        Supplier<TestGroupMember> otherMember = () -> unpooledMember(group, smallPolls);

        // When
        // another member joins the group and leaves it again, three times
        rebalanceRepeatedly(main, otherMember, partitionCount, 3);

        // Then
        await("all events applied")
                .atMost(TIMEOUT)
                .until(() -> appliedCounts().size() == eventCount);

        await()
                .during(Duration.ofSeconds(2))
                .atMost(Duration.ofSeconds(3))
                .untilAsserted(() -> assertThat(appliedCounts())
                        .describedAs("times each event was applied")
                        .hasSize(eventCount)
                        .containsOnly(1L));
    }

    @Test
    void acknowledgesEveryRecordOfIntendedUsage() {
        // Given
        saveEvents(10);

        var member = member(newGroup());

        // When
        subscribe(documented(member));

        // Then
        await("all events applied")
                .atMost(TIMEOUT)
                .until(() -> projection().size() == 10);
        await("all records acknowledged")
                .atMost(TIMEOUT)
                .until(() -> member.inFlight.get() == 0);

        assertThat(member.activated)
                .describedAs("activated records")
                .hasValue(10);

        assertThat(member.activePartitions)
                .describedAs("active partitions (acknowledged without revocation)")
                .contains(partition);
    }

    @Test
    void acknowledgesRecordsConsumedOutsideTransaction() {
        // Given
        saveEvents(10);

        var member = member(newGroup());

        // each event is consumed outside a transaction

        var outsideTransaction = member.store
                .subscribe(topic)
                .concatMap(event -> event);

        // When
        var subscriber = subscribe(outsideTransaction);

        // Then
        await("all events consumed")
                .atMost(TIMEOUT)
                .until(() -> subscriber.offsets().size() == 10);
        await("all records acknowledged")
                .atMost(TIMEOUT)
                .until(() -> member.inFlight.get() == 0);

        assertThat(member.activated)
                .describedAs("activated records")
                .hasValue(10);
    }

    @Test
    void keepsMetricsAndReleasesConsumersAcrossResubscriptions() {
        // Given
        saveEvents(1);

        var resubscriptions = 20;
        var attempts = new AtomicInteger();

        var consumerThreadPrefix = consumerThreadPrefix();

        // processing fails 20 times, each failure resubscribing with a new
        // consumer

        var resubscribing = inTransaction(
                eventStore,
                e -> attempts.incrementAndGet() <= resubscriptions
                        ? testFailure()
                        : apply(e))
                .retryWhen(Retry.fixedDelay(Long.MAX_VALUE, Duration.ofMillis(100)));

        // When
        var subscriber = subscribe(resubscribing);

        // Then
        await("event applied after resubscriptions")
                .atMost(Duration.ofMinutes(3))
                .until(() -> projection().size() == 1);

        await("one live consumer")
                .atMost(TIMEOUT)
                .until(() -> threads(consumerThreadPrefix) == 1);
        await("metrics of one consumer")
                .atMost(TIMEOUT)
                .until(() -> consumerInstanceIds().size() == 1);

        subscriber.disposable.dispose();

        await("no live consumer")
                .atMost(TIMEOUT)
                .until(() -> threads(consumerThreadPrefix) == 0);
        await("no consumer metrics")
                .atMost(TIMEOUT)
                .until(() -> consumerInstanceIds().isEmpty());

        assertThat(projection())
                .describedAs("applied offsets")
                .isEqualTo(Map.of(0L, 1L));
    }

    @ParameterizedTest
    @MethodSource("replayStoredOffsets")
    void replaysTopicInPlace(long storedOffset) {
        // Given
        var eventCount = 3;

        saveEvents(eventCount);

        var member = member(newGroup());

        var subscriber = subscribe(documented(member));

        await("all events applied")
                .atMost(TIMEOUT)
                .until(() -> projection().size() == eventCount);

        subscriber.disposable.dispose();

        await("consumer stopped")
                .atMost(TIMEOUT)
                .until(() -> threads(consumerThreadPrefix()) == 0);

        // an operator rebuilds the projection after the stored offset with
        // consumers stopped

        clearProjection();
        setStoredOffset(storedOffset);

        // When
        var replay = subscribe(documented(member));

        // Then
        await("events after the stored offset replayed")
                .atMost(TIMEOUT)
                .until(() -> replay.offsets().size() == eventCount - 1 - storedOffset);

        assertThat(projection())
                .describedAs("applied offsets")
                .isEqualTo(appliedOnce(storedOffset + 1, eventCount));

        assertThat(skipped(member))
                .describedAs("skipped events")
                .isZero();
    }

    static Stream<Arguments> replayStoredOffsets() {
        return Stream.of(
                arguments(named("from the beginning", -1L)),
                arguments(named("after offset 0", 0L)));
    }

    @Test
    void replaysTopicIntoNewSchema() {
        // Given
        createReplaySchema();

        saveEvents(3);

        var running = member(newGroup());

        subscribe(documented(running));

        await("all events applied")
                .atMost(TIMEOUT)
                .until(() -> projection().size() == 3);

        var replay = member(newGroup(), null, GRACE_PERIOD, REPLAY_EVENT_SCHEMA, props -> {
        });

        // When
        subscribe(documented(replay));

        // Then
        await("all events replayed")
                .atMost(TIMEOUT)
                .until(() -> projection(REPLAY_EVENT_SCHEMA).size() == 3);

        assertThat(projection(REPLAY_EVENT_SCHEMA))
                .describedAs("replayed offsets")
                .isEqualTo(appliedOnce(3));

        assertThat(projection())
                .describedAs("offsets applied by running consumer")
                .isEqualTo(appliedOnce(3));

        assertThat(storedOffset())
                .describedAs("stored offset of running consumer")
                .hasValue(2L);

        assertThat(running.activePartitions)
                .describedAs("partitions of running consumer")
                .contains(partition);
    }

    @Test
    void failsSavesAfterClose() {
        // Given
        var sender = new TestSender(kafkaProperties.getBootstrapServers().get(0), Duration.ofSeconds(10));

        sender.store.save(topic, event(0)).block(TIMEOUT);

        // When
        sender.store.destroy();

        // Then
        await("producer closed")
                .atMost(TIMEOUT)
                .until(() -> threads(sender.threadPrefix()) == 0);

        var save = sender.store.save(topic, event(1));

        assertThatThrownBy(() -> save.block(TIMEOUT))
                .describedAs("save after close")
                .isInstanceOf(IllegalStateException.class)
                .hasMessage("Event store is closed");

        assertThat(threads(sender.threadPrefix()))
                .describedAs("producer threads after failed save")
                .isZero();
    }

    @Test
    void closesProducerRecreatedAfterSenderClose() {
        // Given
        var sender = new TestSender(kafkaProperties.getBootstrapServers().get(0), Duration.ofSeconds(10));

        sender.store.save(topic, event(0)).block(TIMEOUT);

        sender.kafkaSender.close();

        await("first producer closed")
                .atMost(TIMEOUT)
                .until(() -> sender.lifecycle.awaitClosed(Duration.ofMillis(100)));

        sender.store.save(topic, event(1)).block(TIMEOUT);

        // When
        sender.store.destroy();

        // Then
        await("recreated producer closed")
                .atMost(TIMEOUT)
                .until(() -> threads(sender.threadPrefix()) == 0);
    }

    @Test
    void closesWithoutProducer() {
        // Given
        var sender = new TestSender(kafkaProperties.getBootstrapServers().get(0), Duration.ofSeconds(10));

        var started = System.nanoTime();

        // When
        sender.store.destroy();

        // Then
        assertThat(Duration.ofNanos(System.nanoTime() - started))
                .describedAs("close time")
                .isLessThan(Duration.ofSeconds(1));
    }

    @Test
    void boundsCloseOfUnreachableProducer() {
        // Given
        var sender = new TestSender("localhost:1", Duration.ofSeconds(1));

        var pendingSave = sender.store.save(topic, event(0)).toFuture();

        await("producer created")
                .atMost(TIMEOUT)
                .until(() -> threads(sender.threadPrefix()) == 1);

        var started = System.nanoTime();

        // When
        sender.store.destroy();

        // Then
        assertThat(Duration.ofNanos(System.nanoTime() - started))
                .describedAs("close time")
                .isLessThan(sender.lifecycle.closeWait().plusSeconds(2));

        await("producer closed")
                .atMost(TIMEOUT)
                .until(() -> threads(sender.threadPrefix()) == 0);
        await("pending save completed")
                .atMost(TIMEOUT)
                .until(pendingSave::isDone);
    }

    /**
     * An event store with its own producer whose timeouts derive from a given
     * request timeout.
     */
    final class TestSender {
        final String clientId = "test-producer-" + System.nanoTime();
        final KafkaSenderLifecycle lifecycle;
        final KafkaSender<Object, byte[]> kafkaSender;
        final ReactorKafkaEventStore<String, SpecificRecord> store;

        TestSender(String bootstrapServers, Duration requestTimeout) {
            var props = ReactorKafkaEventStoreAutoConfiguration.producerProperties(kafkaProperties);

            props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
            props.put(ProducerConfig.CLIENT_ID_CONFIG, clientId);
            props.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, (int) requestTimeout.toMillis());
            props.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, (int) requestTimeout.toMillis());
            props.put(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, (int) requestTimeout.multipliedBy(2).toMillis());

            lifecycle = new KafkaSenderLifecycle(props);

            kafkaSender = KafkaSender.create(KafkaSenderOptions
                    .<Object, byte[]>newBuilder()
                    .producerProperties(props)
                    .closeTimeout(lifecycle.closeTimeout())
                    .producerListenerFactory(lifecycle)
                    .build());

            store = new ReactorKafkaEventStore<>(
                    kafkaSender,
                    lifecycle,
                    KafkaReceiverOptions.<String, byte[]>newBuilder().build(),
                    kafkaProperties,
                    databaseClient,
                    eventTransformer,
                    Optional.empty());
        }

        String threadPrefix() {
            return "atleon-kafka-send-producer-" + clientId;
        }
    }

    /**
     * A consumer group member with its own event store and observable consumer.
     */
    final class TestGroupMember {
        final String schema;
        final MeterRegistry meterRegistry = new SimpleMeterRegistry();

        /**
         * Client of the member's connections, used by its event store and its
         * projection, and the transactional operator of the same connections.
         */
        DatabaseClient databaseClient;
        TransactionalOperator transactionalOperator;

        final CountDownLatch revocationStarted = new CountDownLatch(1);
        final CountDownLatch partitionsLost = new CountDownLatch(1);
        final Set<TopicPartition> activePartitions = ConcurrentHashMap.newKeySet();
        final AtomicInteger activations = new AtomicInteger();
        final AtomicLong activated = new AtomicLong();
        final AtomicLong inFlight = new AtomicLong();

        /**
         * Whether the consumer rewinds its position once after its first records.
         */
        volatile boolean rewindOnce;

        final AtomicBoolean rewound = new AtomicBoolean();

        ReactorKafkaEventStore<String, SpecificRecord> store;

        TestGroupMember(String schema) {
            this.schema = schema;
        }

        ReceptionListener receptionListener() {
            return new ReceptionListener() {
                @Override
                public void onPartitionActivated(TopicPartition partition) {
                    activePartitions.add(partition);
                    activations.incrementAndGet();
                }

                @Override
                public void onPartitionDeactivated(TopicPartition partition) {
                    activePartitions.remove(partition);
                }

                @Override
                public void onRecordsActivated(TopicPartition partition, long count) {
                    activated.addAndGet(count);
                    inFlight.addAndGet(count);
                }

                @Override
                public void onRecordsDeactivated(TopicPartition partition, long count) {
                    inFlight.addAndGet(-count);
                }
            };
        }
    }

    /**
     * Kafka consumer reporting revocations and partition losses to its member,
     * and optionally rewinding its position once.
     */
    final class TestConsumer extends KafkaConsumer<String, byte[]> {
        private final TestGroupMember member;

        TestConsumer(Map<String, Object> config, TestGroupMember member) {
            super(config);

            this.member = member;
        }

        @Override
        public void subscribe(Collection<String> topics, ConsumerRebalanceListener listener) {
            super.subscribe(topics, new ConsumerRebalanceListener() {
                @Override
                public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
                    if (!partitions.isEmpty()) {
                        member.revocationStarted.countDown();
                    }

                    listener.onPartitionsRevoked(partitions);
                }

                @Override
                public void onPartitionsAssigned(Collection<TopicPartition> partitions) {
                    listener.onPartitionsAssigned(partitions);
                }

                @Override
                public void onPartitionsLost(Collection<TopicPartition> partitions) {
                    member.partitionsLost.countDown();

                    listener.onPartitionsLost(partitions);
                }
            });
        }

        @Override
        public ConsumerRecords<String, byte[]> poll(Duration timeout) {
            var records = super.poll(timeout);

            if (member.rewindOnce && !records.isEmpty() && member.rewound.compareAndSet(false, true)) {
                for (var recordPartition : records.partitions()) {
                    seek(recordPartition, 0);
                }
            }

            return records;
        }
    }

    /**
     * Results of a subscription.
     */
    static final class TestSubscriber {
        final List<Event<String, SpecificRecord>> events = new CopyOnWriteArrayList<>();
        final AtomicReference<Throwable> error = new AtomicReference<>();

        Disposable disposable;

        List<Long> offsets() {
            return events.stream().map(ReactorKafkaEventStoreHandoffIT::offset).toList();
        }
    }

    private TestGroupMember member(String group) {
        return member(group, null, GRACE_PERIOD);
    }

    private TestGroupMember member(String group, boolean metered) {
        return member(group, null, GRACE_PERIOD, EVENT_SCHEMA, metered, databaseClient, props -> {
        });
    }

    private TestGroupMember member(String group, String instanceId, Duration gracePeriod) {
        return member(group, instanceId, gracePeriod, EVENT_SCHEMA, props -> {
        });
    }

    private TestGroupMember member(
            String group,
            String instanceId,
            Duration gracePeriod,
            String schema,
            Consumer<Map<String, Object>> customizer) {
        return member(group, instanceId, gracePeriod, schema, true, databaseClient, customizer);
    }

    /**
     * A group member whose connections are not pooled, as if it ran in another
     * process. Releasing a connection closes it, so that a transaction left open
     * by disposing the member while it commits is rolled back rather than kept
     * on a pooled connection that other members reuse.
     */
    private TestGroupMember unpooledMember(String group, Consumer<Map<String, Object>> customizer) {
        return member(
                group,
                null,
                GRACE_PERIOD,
                EVENT_SCHEMA,
                true,
                DatabaseClient.create(unpooledConnectionFactory()),
                customizer);
    }

    private TestGroupMember member(
            String group,
            String instanceId,
            Duration gracePeriod,
            String schema,
            boolean metered,
            DatabaseClient memberClient,
            Consumer<Map<String, Object>> customizer) {
        var member = new TestGroupMember(schema);

        member.databaseClient = memberClient;
        member.transactionalOperator = memberClient == databaseClient
                ? transactionalOperator
                : TransactionalOperator.create(new R2dbcTransactionManager(memberClient.getConnectionFactory()));

        var props = ReactorKafkaEventStoreAutoConfiguration.consumerProperties(kafkaProperties);

        props.put(ConsumerConfig.GROUP_ID_CONFIG, group);
        props.put(ConsumerConfig.HEARTBEAT_INTERVAL_MS_CONFIG, 200);
        props.put(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, 10000);

        if (instanceId != null) {
            props.put(ConsumerConfig.GROUP_INSTANCE_ID_CONFIG, instanceId);
        }

        customizer.accept(props);

        var options = ReactorKafkaEventStoreAutoConfiguration
                .receiverSettings(
                        KafkaReceiverOptions.<String, byte[]>newBuilder(config -> new TestConsumer(config, member)),
                        gracePeriod)
                .consumerProperties(props)
                .receptionListener(member.receptionListener())
                .build();

        var memberProperties = new KafkaProperties();

        memberProperties.getConsumer().setGroupId(group);

        member.store = new ReactorKafkaEventStore<>(
                kafkaSender,
                kafkaSenderLifecycle,
                options,
                memberProperties,
                memberClient,
                eventTransformer,
                metered ? Optional.of(member.meterRegistry) : Optional.empty());

        ReflectionTestUtils.setField(member.store, "eventSchema", schema);

        return member;
    }

    /**
     * Returns a transactional operator of a {@code ConnectionFactory} other than
     * the event store's one, connecting to the same database.
     */
    private TransactionalOperator otherTransactionalOperator() {
        return TransactionalOperator.create(new R2dbcTransactionManager(unpooledConnectionFactory()));
    }

    /**
     * Returns a {@code ConnectionFactory} without a pool, connecting to the same
     * database as the event store's one.
     */
    private ConnectionFactory unpooledConnectionFactory() {
        return ConnectionFactories.get(ConnectionFactoryOptions
                .builder()
                .option(ConnectionFactoryOptions.DRIVER, "postgresql")
                .option(ConnectionFactoryOptions.HOST, postgres.getHost())
                .option(ConnectionFactoryOptions.PORT, postgres.getMappedPort(PostgreSQLContainer.POSTGRESQL_PORT))
                .option(ConnectionFactoryOptions.DATABASE, postgres.getDatabaseName())
                .option(ConnectionFactoryOptions.USER, postgres.getUsername())
                .option(ConnectionFactoryOptions.PASSWORD, postgres.getPassword())
                .build());
    }

    /**
     * Removes static members from a consumer group, or all its members if none
     * are given.
     */
    private void removeMembers(String group, String... instanceIds) throws Exception {
        var members = Arrays.stream(instanceIds).map(MemberToRemove::new).toList();

        var options = members.isEmpty()
                ? new RemoveMembersFromConsumerGroupOptions()
                : new RemoveMembersFromConsumerGroupOptions(members);

        try (var admin = AdminClient.create(kafkaAdmin.getConfigurationProperties())) {
            admin
                    .removeMembersFromConsumerGroup(group, options)
                    .all()
                    .get(TIMEOUT.toSeconds(), TimeUnit.SECONDS);
        }
    }

    private String consumerThreadPrefix() {
        return "atleon-kafka-receive-consumer-consumer-" + topic;
    }

    private String newGroup() {
        return "group_" + System.nanoTime();
    }

    /**
     * Consumes the topic as intended, i.e. sequentially and each event in a
     * transaction of the event store's {@code ConnectionFactory}, processing
     * events with a given function.
     */
    private Flux<Event<String, SpecificRecord>> inTransaction(
            ReactorKafkaEventStore<String, SpecificRecord> store,
            Function<Event<String, SpecificRecord>, Mono<Event<String, SpecificRecord>>> processing) {
        return store
                .subscribe(topic)
                .concatMap(event -> event.flatMap(processing).as(transactionalOperator::transactional));
    }

    /**
     * Consumes the topic as intended with a given member, applying events on the
     * member's connections.
     */
    private Flux<Event<String, SpecificRecord>> documented(TestGroupMember member) {
        return inTransaction(member, e -> apply(member, e));
    }

    private Flux<Event<String, SpecificRecord>> slowDocumented(TestGroupMember member) {
        return inTransaction(member, e -> apply(member, e).delayElement(Duration.ofMillis(50)));
    }

    private Flux<Event<String, SpecificRecord>> inTransaction(
            TestGroupMember member,
            Function<Event<String, SpecificRecord>, Mono<Event<String, SpecificRecord>>> processing) {
        return member.store
                .subscribe(topic)
                .concatMap(event -> event.flatMap(processing).as(member.transactionalOperator::transactional));
    }

    /**
     * Rebalances the group of a given member a given number of times. Each time
     * another member joins and gets a partition, then leaves, and all partitions
     * return to the given member.
     */
    private void rebalanceRepeatedly(
            TestGroupMember main,
            Supplier<TestGroupMember> otherMember,
            int partitionCount,
            int times) {
        for (var i = 0; i < times; i++) {
            var other = otherMember.get();

            var otherSubscription = slowDocumented(other)
                    .retryWhen(Retry.backoff(Long.MAX_VALUE, Duration.ofMillis(500)))
                    .subscribe();

            await("partition assigned to other consumer")
                    .atMost(TIMEOUT)
                    .until(() -> !other.activePartitions.isEmpty());

            otherSubscription.dispose();

            await("all partitions assigned back to main consumer")
                    .atMost(TIMEOUT)
                    .until(() -> main.activePartitions.size() == partitionCount);
        }
    }

    private TestSubscriber subscribe(Flux<Event<String, SpecificRecord>> events) {
        var subscriber = new TestSubscriber();

        subscriber.disposable = events.subscribe(subscriber.events::add, subscriber.error::set);

        subscriptions.add(subscriber.disposable);

        return subscriber;
    }

    private Sinks.Empty<Void> gate() {
        var gate = Sinks.<Void>empty();

        gates.add(gate);

        return gate;
    }

    /**
     * Applies an event and keeps its transaction open until the gate opens.
     */
    private Mono<Event<String, SpecificRecord>> hold(
            Event<String, SpecificRecord> event,
            CountDownLatch holding,
            Sinks.Empty<Void> gate) {
        return apply(event)
                .doOnSuccess(e -> holding.countDown())
                .then(gate.asMono())
                .thenReturn(event);
    }

    /**
     * Fails processing of an event with the error injected by the tests.
     */
    private static <T> Mono<T> testFailure() {
        return Mono.error(new IllegalStateException("test failure"));
    }

    private Mono<Event<String, SpecificRecord>> apply(Event<String, SpecificRecord> event) {
        return apply(EVENT_SCHEMA, event);
    }

    private Mono<Event<String, SpecificRecord>> apply(String schema, Event<String, SpecificRecord> event) {
        return apply(databaseClient, schema, event);
    }

    private Mono<Event<String, SpecificRecord>> apply(TestGroupMember member, Event<String, SpecificRecord> event) {
        return apply(member.databaseClient, member.schema, event);
    }

    private Mono<Event<String, SpecificRecord>> apply(
            DatabaseClient client,
            String schema,
            Event<String, SpecificRecord> event) {
        return client
                .sql("""
                        INSERT INTO %s.test_projection (topic, "partition", "offset")
                        VALUES (:topic, :partition, :offset)
                        """.formatted(schema))
                .bind(TOPIC_COLUMN, topic)
                .bind(PARTITION_COLUMN, (Integer) event.metadata().get("partition"))
                .bind(OFFSET_COLUMN, offset(event))
                .fetch()
                .rowsUpdated()
                .thenReturn(event);
    }

    private void saveEvents(int count) {
        Flux
                .range(0, count)
                .flatMap(i -> eventStore.save(topic, event(i)), 256)
                .blockLast(Duration.ofMinutes(2));
    }

    private static Event<String, SpecificRecord> event(int id) {
        return Event.from("key-" + id, (SpecificRecord) TestPayload.newBuilder().setText("payload " + id).build());
    }

    private static long offset(Event<String, SpecificRecord> event) {
        return (Long) event.metadata().get("offset");
    }

    private static Map<Long, Long> appliedOnce(int count) {
        return appliedOnce(0, count);
    }

    /**
     * Returns offsets from a given one (inclusive) to another (exclusive), each
     * applied once.
     */
    private static Map<Long, Long> appliedOnce(long fromOffset, long toOffset) {
        return LongStream
                .range(fromOffset, toOffset)
                .boxed()
                .collect(Collectors.toMap(offset -> offset, offset -> 1L));
    }

    /**
     * Returns how many times each offset of partition 0 was applied.
     */
    private Map<Long, Long> projection() {
        return projection(EVENT_SCHEMA);
    }

    private Map<Long, Long> projection(String schema) {
        return databaseClient
                .sql("""
                        SELECT "offset", count(*) AS applied
                        FROM %s.test_projection
                        WHERE topic = :topic AND "partition" = 0
                        GROUP BY "offset"
                        """.formatted(schema))
                .bind(TOPIC_COLUMN, topic)
                .map(row -> Map.entry((Long) row.get(OFFSET_COLUMN), (Long) row.get("applied")))
                .all()
                .collectMap(Map.Entry::getKey, Map.Entry::getValue)
                .block(TIMEOUT);
    }

    /**
     * Returns how many times each event of the topic was applied.
     */
    private List<Long> appliedCounts() {
        return databaseClient
                .sql("""
                        SELECT count(*) AS applied
                        FROM events.test_projection
                        WHERE topic = :topic
                        GROUP BY "partition", "offset"
                        """)
                .bind(TOPIC_COLUMN, topic)
                .map(row -> (Long) row.get("applied"))
                .all()
                .collectList()
                .block(TIMEOUT);
    }

    private void clearProjection() {
        databaseClient
                .sql("DELETE FROM events.test_projection WHERE topic = :topic")
                .bind(TOPIC_COLUMN, topic)
                .fetch()
                .rowsUpdated()
                .block(TIMEOUT);
    }

    private void createReplaySchema() {
        databaseClient
                .sql("""
                        CREATE SCHEMA IF NOT EXISTS %1$s;

                        CREATE TABLE IF NOT EXISTS %1$s.topic_offsets (
                            topic text,
                            "partition" integer,
                            "offset" bigint,

                            PRIMARY KEY (topic, "partition")
                        );

                        CREATE TABLE IF NOT EXISTS %1$s.test_projection (
                            topic text,
                            "partition" integer,
                            "offset" bigint
                        );
                        """.formatted(REPLAY_EVENT_SCHEMA))
                .fetch()
                .rowsUpdated()
                .block(TIMEOUT);
    }

    private Optional<Long> storedOffset() {
        return storedOffsetMono().blockOptional(TIMEOUT);
    }

    private Mono<Long> storedOffsetMono() {
        return databaseClient
                .sql("SELECT \"offset\" FROM events.topic_offsets WHERE topic = :topic AND \"partition\" = 0")
                .bind(TOPIC_COLUMN, topic)
                .map(row -> (Long) row.get(OFFSET_COLUMN))
                .one();
    }

    private void setStoredOffset(long offset) {
        databaseClient
                .sql("UPDATE events.topic_offsets SET \"offset\" = :offset WHERE topic = :topic AND \"partition\" = 0")
                .bind(TOPIC_COLUMN, topic)
                .bind(OFFSET_COLUMN, offset)
                .fetch()
                .rowsUpdated()
                .block(TIMEOUT);
    }

    private void insertStoredOffset(long offset) {
        databaseClient
                .sql("INSERT INTO events.topic_offsets (topic, \"partition\", \"offset\") VALUES (:topic, 0, :offset)")
                .bind(TOPIC_COLUMN, topic)
                .bind(OFFSET_COLUMN, offset)
                .fetch()
                .rowsUpdated()
                .block(TIMEOUT);
    }

    private void deleteStoredOffset() {
        databaseClient
                .sql("DELETE FROM events.topic_offsets WHERE topic = :topic")
                .bind(TOPIC_COLUMN, topic)
                .fetch()
                .rowsUpdated()
                .block(TIMEOUT);
    }

    /**
     * Stores offset 2 and lowers the stored offset to -1 once an offset update
     * leaves it unchanged, i.e. right before the event store reads it to decide
     * whether the event was applied. The trigger is dropped by the test DDL.
     */
    private void lowerStoredOffsetAfterUnsavedOffset() {
        setStoredOffset(2);

        databaseClient
                .sql("""
                        CREATE OR REPLACE FUNCTION events.lower_unchanged_offset() RETURNS trigger
                        LANGUAGE plpgsql AS $$
                        BEGIN
                            IF pg_trigger_depth() = 1 AND NOT EXISTS (SELECT FROM updated) THEN
                                UPDATE events.topic_offsets SET "offset" = -1 WHERE topic = '%s';
                            END IF;

                            RETURN NULL;
                        END $$;

                        CREATE TRIGGER lower_unchanged_offset
                        AFTER UPDATE ON events.topic_offsets
                        REFERENCING NEW TABLE AS updated
                        FOR EACH STATEMENT EXECUTE FUNCTION events.lower_unchanged_offset();
                        """.formatted(topic))
                .fetch()
                .rowsUpdated()
                .block(TIMEOUT);
    }

    /**
     * Samples the stored offset every 50 ms until the end of the test.
     */
    private List<Long> sampleStoredOffsets() {
        var samples = new CopyOnWriteArrayList<Long>();

        subscriptions.add(Flux
                .interval(Duration.ofMillis(50))
                .concatMap(tick -> storedOffsetMono())
                .subscribe(samples::add));

        return samples;
    }

    /**
     * Returns the number of statements waiting for a lock on the offset table.
     */
    private long lockWaiters() {
        return databaseClient
                .sql("""
                        SELECT count(*) AS waiting
                        FROM pg_stat_activity
                        WHERE wait_event_type = 'Lock' AND query LIKE '%topic_offsets%'
                        """)
                .map(row -> (Long) row.get("waiting"))
                .one()
                .block(TIMEOUT);
    }

    private long openTransactions() {
        return databaseClient
                .sql("SELECT count(*) AS open FROM pg_stat_activity WHERE state LIKE 'idle in transaction%'")
                .map(row -> (Long) row.get("open"))
                .one()
                .block(TIMEOUT);
    }

    private long skipped(TestGroupMember member) {
        return (long) member.meterRegistry
                .find("event.store.consumer.skipped")
                .counters()
                .stream()
                .mapToDouble(Counter::count)
                .sum();
    }

    private Set<String> consumerInstanceIds() {
        return meterRegistry
                .find("kafka.consumer.connection.count")
                .meters()
                .stream()
                .map(meter -> meter.getId().getTag("consumer.instance.id"))
                .collect(Collectors.toSet());
    }

    private static long threads(String namePrefix) {
        return Thread
                .getAllStackTraces()
                .keySet()
                .stream()
                .filter(thread -> thread.getName().startsWith(namePrefix))
                .count();
    }

    private static long count(CapturedOutput output, String text) {
        return StringUtils.countOccurrencesOf(output.getOut(), text);
    }
}
