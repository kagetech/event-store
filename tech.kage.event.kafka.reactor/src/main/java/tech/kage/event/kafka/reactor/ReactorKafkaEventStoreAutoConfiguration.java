/*
 * Copyright (c) 2025-2026, Dariusz Szpakowski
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

import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicLong;

import org.apache.avro.specific.SpecificRecord;
import org.apache.kafka.clients.CommonClientConfigs;
import org.apache.kafka.clients.consumer.CloseOptions;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.serialization.Serializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.kafka.autoconfigure.KafkaAutoConfiguration;
import org.springframework.boot.kafka.autoconfigure.KafkaConfigBuilder;
import org.springframework.boot.kafka.autoconfigure.KafkaProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Import;

import io.atleon.core.AcknowledgementQueueMode;
import io.atleon.kafka.KafkaReceiverOptions;
import io.atleon.kafka.KafkaSender;
import io.atleon.kafka.KafkaSenderOptions;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Tag;
import io.micrometer.core.instrument.binder.kafka.KafkaClientMetrics;
import tech.kage.event.crypto.EventEncryptor;

/**
 * Auto-configuration of {@link ReactorKafkaEventStore}.
 * 
 * @author Dariusz Szpakowski
 */
@AutoConfiguration(before = KafkaAutoConfiguration.class)
@Import({ ReactorKafkaEventStore.class, ReactorKafkaEventTransformer.class, EventEncryptor.class })
class ReactorKafkaEventStoreAutoConfiguration {
    private static final Logger log = LoggerFactory.getLogger(ReactorKafkaEventStoreAutoConfiguration.class);

    private static final String VALUE_SUBJECT_NAME_STRATEGY_CONFIG = "value.subject.name.strategy";
    private static final String VALUE_SUBJECT_NAME_STRATEGY = "io.confluent.kafka.serializers.subject.RecordNameStrategy";

    private static final String SPECIFIC_AVRO_READER_CONFIG = "specific.avro.reader";

    private static final String KAFKA_AVRO_SERIALIZER_CLASS = "io.confluent.kafka.serializers.KafkaAvroSerializer";
    private static final String KAFKA_AVRO_DESERIALIZER_CLASS = "io.confluent.kafka.serializers.KafkaAvroDeserializer";

    private static final String DEFAULT_PRODUCER_CLIENT_ID = "event-store-producer";
    private static final String DEFAULT_CONSUMER_CLIENT_ID = "event-store-consumer";

    @Bean
    KafkaSender<Object, byte[]> kafkaSender(KafkaSenderOptions<Object, byte[]> kafkaSenderOptions) {
        return KafkaSender.create(kafkaSenderOptions);
    }

    @Bean
    KafkaSenderOptions<Object, byte[]> kafkaSenderOptions(
            KafkaProperties properties,
            KafkaSenderLifecycle kafkaSenderLifecycle) {
        return KafkaSenderOptions
                .<Object, byte[]>newBuilder()
                .producerProperties(producerProperties(properties))
                .closeTimeout(kafkaSenderLifecycle.closeTimeout())
                .producerListenerFactory(kafkaSenderLifecycle)
                .build();
    }

    @Bean
    KafkaSenderLifecycle kafkaSenderLifecycle(KafkaProperties properties) {
        return new KafkaSenderLifecycle(KafkaConfigBuilder.of(properties).producer().build());
    }

    @Bean
    KafkaReceiverOptions<Object, byte[]> kafkaReceiverOptions(
            KafkaProperties properties,
            Optional<MeterRegistry> meterRegistry,
            @Value("${event.revocation-grace-period:60s}") Duration revocationGracePeriod) {
        var props = consumerProperties(properties);

        var maxPollInterval = (Integer) ConsumerConfig
                .configDef()
                .parse(props)
                .get(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG);

        if (revocationGracePeriod.toMillis() >= maxPollInterval) {
            log.warn(
                    "event.revocation-grace-period ({}) is not below max.poll.interval.ms ({} ms), so a slow"
                            + " revocation can get the consumer evicted from its group",
                    revocationGracePeriod,
                    maxPollInterval);
        }

        var builder = meterRegistry.isPresent()
                ? KafkaReceiverOptions.<Object, byte[]>newBuilder(
                        config -> new MeteredKafkaConsumer<>(config, meterRegistry.get()))
                : KafkaReceiverOptions.<Object, byte[]>newBuilder();

        return receiverSettings(builder, revocationGracePeriod)
                .consumerProperties(props)
                .build();
    }

    /**
     * Builds the producer properties used by the {@code kafkaSender} bean.
     * 
     * <p>
     * Atleon enables idempotence unless it is set explicitly, which would reject
     * settings (such as {@code acks=1}) that Kafka otherwise accepts by disabling
     * idempotence. The value Kafka itself would resolve is therefore set
     * explicitly. This also validates the configuration at startup.
     * 
     * @param properties Spring Boot Kafka properties
     * 
     * @return producer properties
     */
    static Map<String, Object> producerProperties(KafkaProperties properties) {
        var props = KafkaConfigBuilder.of(properties).producer().build();

        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class);
        props.putIfAbsent(CommonClientConfigs.CLIENT_ID_CONFIG, DEFAULT_PRODUCER_CLIENT_ID);

        props.putIfAbsent(
                ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG,
                new ProducerConfig(props).getBoolean(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG));

        return props;
    }

    /**
     * Builds the consumer properties used by the {@code kafkaReceiverOptions}
     * bean.
     * 
     * @param properties Spring Boot Kafka properties
     * 
     * @return consumer properties
     */
    static Map<String, Object> consumerProperties(KafkaProperties properties) {
        var props = KafkaConfigBuilder.of(properties).consumer().build();

        props.put(ConsumerConfig.ISOLATION_LEVEL_CONFIG, "read_committed");
        props.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, "false");
        props.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        props.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ByteArrayDeserializer.class);
        props.putIfAbsent(CommonClientConfigs.CLIENT_ID_CONFIG, DEFAULT_CONSUMER_CLIENT_ID);

        return props;
    }

    /**
     * Applies the receiver settings the event store relies on.
     * 
     * <p>
     * Offsets are stored in the database, so nothing is committed to Kafka. Each
     * record is acknowledged when its transaction completes, which only lets a
     * revocation finish early. The in-flight limit is removed and the
     * acknowledgement queue compacted so that callers not following the intended
     * usage (dropping event {@link reactor.core.publisher.Mono Monos} or
     * processing many events in one transaction) do not stall consumption.
     * 
     * @param builder               receiver options builder
     * @param revocationGracePeriod how long a revoked partition waits for its
     *                              in-flight events
     * 
     * @return the given builder
     */
    static <K, V> KafkaReceiverOptions.Builder<K, V> receiverSettings(
            KafkaReceiverOptions.Builder<K, V> builder,
            Duration revocationGracePeriod) {
        return builder
                .commitlessOffsetTracking()
                .maxActiveInFlight(Long.MAX_VALUE)
                .acknowledgementQueueMode(AcknowledgementQueueMode.COMPACT)
                .revocationGracePeriod(revocationGracePeriod);
    }

    @Bean
    Serializer<SpecificRecord> kafkaAvroSerializer(KafkaProperties properties) throws ReflectiveOperationException {
        var serializerConfig = new HashMap<>(properties.getProperties());

        serializerConfig.putIfAbsent(VALUE_SUBJECT_NAME_STRATEGY_CONFIG, VALUE_SUBJECT_NAME_STRATEGY);

        // Construct a new Kafka Avro Serializer instance via reflection because
        // kafka-avro-serializer dependency is not compatible with module-info.java
        // (split package).

        @SuppressWarnings("unchecked")
        var kafkaAvroSerializer = (Serializer<SpecificRecord>) getInstance(KAFKA_AVRO_SERIALIZER_CLASS);

        kafkaAvroSerializer.configure(serializerConfig, false);

        return kafkaAvroSerializer;
    }

    @Bean
    Deserializer<SpecificRecord> kafkaAvroDeserializer(KafkaProperties properties)
            throws ReflectiveOperationException {
        var deserializerConfig = new HashMap<>(properties.getProperties());

        deserializerConfig.putIfAbsent(SPECIFIC_AVRO_READER_CONFIG, "true");
        deserializerConfig.putIfAbsent(VALUE_SUBJECT_NAME_STRATEGY_CONFIG, VALUE_SUBJECT_NAME_STRATEGY);

        // Construct a new Kafka Avro Deserializer instance via reflection because
        // kafka-avro-serializer dependency is not compatible with module-info.java
        // (split package).

        @SuppressWarnings("unchecked")
        var kafkaAvroDeserializer = (Deserializer<SpecificRecord>) getInstance(KAFKA_AVRO_DESERIALIZER_CLASS);

        kafkaAvroDeserializer.configure(deserializerConfig, false);

        return kafkaAvroDeserializer;
    }

    private Object getInstance(String className) throws ReflectiveOperationException {
        return Class.forName(className).getConstructor().newInstance();
    }

    /**
     * Kafka consumer exposing its client metrics in Micrometer while it is open.
     * Bound here rather than in a consumer listener because Atleon passes
     * listeners a proxy usable only from the polling thread.
     */
    private static final class MeteredKafkaConsumer<K, V> extends KafkaConsumer<K, V> {
        private static final String MICROMETER_TAG_INSTANCE_ID = "consumer.instance.id";

        /**
         * Distinguishes consumers sharing a client id so that closing one does not
         * remove the meters of its successor.
         */
        private static final AtomicLong INSTANCE_IDS = new AtomicLong();

        private final KafkaClientMetrics metrics;

        /**
         * Constructs a new {@link MeteredKafkaConsumer} instance and binds its
         * client metrics to a given registry.
         * 
         * @param config        Kafka consumer configuration
         * @param meterRegistry registry the client metrics are bound to
         */
        MeteredKafkaConsumer(Map<String, Object> config, MeterRegistry meterRegistry) {
            super(config);

            metrics = new KafkaClientMetrics(
                    this,
                    List.of(Tag.of(MICROMETER_TAG_INSTANCE_ID, Long.toString(INSTANCE_IDS.incrementAndGet()))));

            metrics.bindTo(meterRegistry);
        }

        @Override
        public void close() {
            try {
                super.close();
            } finally {
                metrics.close();
            }
        }

        // deprecated in Kafka 4, but Atleon still closes its consumers this way
        @Override
        @SuppressWarnings("deprecation")
        public void close(Duration timeout) {
            try {
                super.close(timeout);
            } finally {
                metrics.close();
            }
        }

        @Override
        public void close(CloseOptions option) {
            try {
                super.close(option);
            } finally {
                metrics.close();
            }
        }
    }
}
