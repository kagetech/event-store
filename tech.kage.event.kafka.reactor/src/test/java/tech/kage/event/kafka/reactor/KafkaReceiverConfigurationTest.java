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

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Named.named;
import static org.junit.jupiter.params.provider.Arguments.arguments;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Stream;

import org.apache.kafka.clients.consumer.CloseOptions;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.UUIDDeserializer;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Named;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.springframework.boot.kafka.autoconfigure.KafkaProperties;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;

import io.atleon.core.AcknowledgementQueueMode;
import io.atleon.kafka.OffsetTrackingStrategy;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;

/**
 * Tests of Kafka receiver configuration.
 * 
 * @author Dariusz Szpakowski
 */
@ExtendWith(OutputCaptureExtension.class)
class KafkaReceiverConfigurationTest {
    // UUT
    ReactorKafkaEventStoreAutoConfiguration config = new ReactorKafkaEventStoreAutoConfiguration();

    Consumer<Object, byte[]> consumer;

    @AfterEach
    void tearDown() {
        if (consumer != null) {
            consumer.close();
        }
    }

    @Test
    void createsDefaultReceiverConfiguration() {
        // Given
        var kafkaProperties = new KafkaProperties();

        var expectedIsolationLevel = "read_committed";
        var expectedEnableAutoCommit = "false";
        var expectedAutoOffsetReset = "earliest";
        var expectedKeyDeserializer = StringDeserializer.class;
        var expectedValueDeserializer = ByteArrayDeserializer.class;
        var expectedClientId = "event-store-consumer";

        // When
        var consumerProperties = ReactorKafkaEventStoreAutoConfiguration.consumerProperties(kafkaProperties);

        // Then
        assertThat(consumerProperties.get("isolation.level"))
                .describedAs("isolation level")
                .isEqualTo(expectedIsolationLevel);

        assertThat(consumerProperties.get("enable.auto.commit"))
                .describedAs("enable auto commit")
                .isEqualTo(expectedEnableAutoCommit);

        assertThat(consumerProperties.get("auto.offset.reset"))
                .describedAs("auto offset reset")
                .isEqualTo(expectedAutoOffsetReset);

        assertThat(consumerProperties.get("key.deserializer"))
                .describedAs("key deserializer")
                .isEqualTo(expectedKeyDeserializer);

        assertThat(consumerProperties.get("value.deserializer"))
                .describedAs("value deserializer")
                .isEqualTo(expectedValueDeserializer);

        assertThat(consumerProperties.get("client.id"))
                .describedAs("client id")
                .isEqualTo(expectedClientId);
    }

    @Test
    void createsReceiverOptions() {
        // Given
        var kafkaProperties = new KafkaProperties();

        var revocationGracePeriod = Duration.ofSeconds(15);

        var expectedClientId = "event-store-consumer";
        var expectedMaxActiveInFlight = Long.MAX_VALUE;
        var expectedAcknowledgementQueueMode = AcknowledgementQueueMode.COMPACT;
        var expectedRevocationGracePeriod = revocationGracePeriod;

        // When
        var receiverOptions = config.kafkaReceiverOptions(kafkaProperties, Optional.empty(), revocationGracePeriod);

        // Then
        assertThat(receiverOptions.loadClientId())
                .describedAs("client id")
                .isEqualTo(expectedClientId);

        assertThat(receiverOptions.offsetTrackingStrategy())
                .describedAs("offset tracking strategy")
                .isInstanceOf(OffsetTrackingStrategy.Commitless.class);

        assertThat(receiverOptions.maxActiveInFlight())
                .describedAs("max active in flight")
                .isEqualTo(expectedMaxActiveInFlight);

        assertThat(receiverOptions.acknowledgementQueueMode())
                .describedAs("acknowledgement queue mode")
                .isEqualTo(expectedAcknowledgementQueueMode);

        assertThat(receiverOptions.revocationGracePeriod())
                .describedAs("revocation grace period")
                .isEqualTo(expectedRevocationGracePeriod);
    }

    @ParameterizedTest
    @MethodSource("revocationGracePeriodsNotBelowMaxPollInterval")
    void warnsWhenRevocationGracePeriodIsNotBelowMaxPollInterval(
            Duration revocationGracePeriod, CapturedOutput output) {
        // Given
        var kafkaProperties = new KafkaProperties();

        kafkaProperties.getProperties().put("max.poll.interval.ms", "10000");

        // When
        config.kafkaReceiverOptions(kafkaProperties, Optional.empty(), revocationGracePeriod);

        // Then
        assertThat(output.getOut())
                .describedAs("logged output")
                .contains(
                        "event.revocation-grace-period (" + revocationGracePeriod + ")"
                                + " is not below max.poll.interval.ms (10000 ms)");
    }

    static Stream<Arguments> revocationGracePeriodsNotBelowMaxPollInterval() {
        return Stream.of(
                arguments(named("equal to max.poll.interval.ms", Duration.ofSeconds(10))),
                arguments(named("above max.poll.interval.ms", Duration.ofSeconds(11))));
    }

    @Test
    void doesNotWarnWhenRevocationGracePeriodIsBelowMaxPollInterval(CapturedOutput output) {
        // Given
        var kafkaProperties = new KafkaProperties();

        kafkaProperties.getProperties().put("max.poll.interval.ms", "10000");

        var revocationGracePeriod = Duration.ofMillis(9999);

        // When
        config.kafkaReceiverOptions(kafkaProperties, Optional.empty(), revocationGracePeriod);

        // Then
        assertThat(output.getOut())
                .describedAs("logged output")
                .doesNotContain("event.revocation-grace-period");
    }

    @Test
    void bindsConsumerMetricsIfMeterRegistryIsAvailable() {
        // Given
        var kafkaProperties = new KafkaProperties();
        var meterRegistry = new SimpleMeterRegistry();

        var receiverOptions = config.kafkaReceiverOptions(
                kafkaProperties,
                Optional.of(meterRegistry),
                Duration.ofSeconds(60));

        // When
        consumer = receiverOptions.createConsumer();

        // Then
        assertThat(consumerInstanceIds(meterRegistry))
                .describedAs("consumer instance ids of Kafka consumer meters")
                .singleElement()
                .isNotNull();
    }

    @ParameterizedTest
    @MethodSource("consumerCloses")
    void removesConsumerMetricsWhenClosed(java.util.function.Consumer<Consumer<?, ?>> close) {
        // Given
        var kafkaProperties = new KafkaProperties();
        var meterRegistry = new SimpleMeterRegistry();

        var receiverOptions = config.kafkaReceiverOptions(
                kafkaProperties,
                Optional.of(meterRegistry),
                Duration.ofSeconds(60));

        consumer = receiverOptions.createConsumer();

        var meterCountBeforeClose = meterRegistry.find("kafka.consumer.connection.count").meters().size();

        // When
        close.accept(consumer);

        // Then
        assertThat(meterCountBeforeClose)
                .describedAs("Kafka consumer meters before close")
                .isEqualTo(1);

        assertThat(meterRegistry.find("kafka.consumer.connection.count").meters())
                .describedAs("Kafka consumer meters after close")
                .isEmpty();
    }

    @SuppressWarnings("deprecation") // close(Duration) is still called by Atleon
    static Stream<Named<java.util.function.Consumer<Consumer<?, ?>>>> consumerCloses() {
        return Stream.of(
                named("close()", Consumer::close),
                named("close(Duration)", kafkaConsumer -> kafkaConsumer.close(Duration.ZERO)),
                named("close(CloseOptions)", kafkaConsumer -> kafkaConsumer.close(CloseOptions.timeout(Duration.ZERO))));
    }

    @Test
    void allowsOverridingDefaultReceiverConfiguration() {
        // Given
        var kafkaProperties = new KafkaProperties();

        var isolationLevel = KafkaProperties.IsolationLevel.READ_UNCOMMITTED;
        var enableAutoCommit = true;
        var autoOffsetReset = "latest";
        var specificAvroReader = "true";
        var keyDeserializer = UUIDDeserializer.class;
        var valueDeserializer = ByteArrayDeserializer.class;
        var valueSubjectNameStrategy = "io.confluent.kafka.serializers.subject.TopicNameStrategy";
        var clientId = "test-client";

        var consumerConfig = kafkaProperties.getConsumer();

        consumerConfig.setIsolationLevel(isolationLevel);
        consumerConfig.setEnableAutoCommit(enableAutoCommit);
        consumerConfig.setAutoOffsetReset(autoOffsetReset);
        consumerConfig.setKeyDeserializer(keyDeserializer);
        consumerConfig.setValueDeserializer(valueDeserializer);

        kafkaProperties.setClientId(clientId);

        kafkaProperties
                .getProperties()
                .putAll(
                        Map.of(
                                "specific.avro.reader", specificAvroReader,
                                "value.subject.name.strategy", valueSubjectNameStrategy));

        var expectedIsolationLevel = "read_committed";
        var expectedEnableAutoCommit = "false";
        var expectedAutoOffsetReset = "earliest";
        var expectedSpecificAvroReader = specificAvroReader;
        var expectedKeyDeserializer = UUIDDeserializer.class;
        var expectedClientId = clientId;

        // When
        var consumerProperties = ReactorKafkaEventStoreAutoConfiguration.consumerProperties(kafkaProperties);

        // Then
        assertThat(consumerProperties.get("isolation.level"))
                .describedAs("isolation level")
                .isEqualTo(expectedIsolationLevel);

        assertThat(consumerProperties.get("enable.auto.commit"))
                .describedAs("enable auto commit")
                .isEqualTo(expectedEnableAutoCommit);

        assertThat(consumerProperties.get("auto.offset.reset"))
                .describedAs("auto offset reset")
                .isEqualTo(expectedAutoOffsetReset);

        assertThat(consumerProperties.get("specific.avro.reader"))
                .describedAs("specific avro reader")
                .isEqualTo(expectedSpecificAvroReader);

        assertThat(consumerProperties.get("key.deserializer"))
                .describedAs("key deserializer")
                .isEqualTo(expectedKeyDeserializer);

        assertThat(consumerProperties.get("client.id"))
                .describedAs("client id")
                .isEqualTo(expectedClientId);
    }

    private static List<String> consumerInstanceIds(MeterRegistry meterRegistry) {
        return meterRegistry
                .getMeters()
                .stream()
                .filter(meter -> meter.getId().getName().startsWith("kafka.consumer."))
                .map(meter -> meter.getId().getTag("consumer.instance.id"))
                .distinct()
                .toList();
    }
}
