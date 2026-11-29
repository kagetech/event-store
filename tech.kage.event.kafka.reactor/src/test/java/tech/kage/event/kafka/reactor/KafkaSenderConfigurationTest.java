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
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.time.Duration;

import org.apache.kafka.common.config.ConfigException;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.apache.kafka.common.serialization.UUIDSerializer;
import org.junit.jupiter.api.Test;
import org.springframework.boot.kafka.autoconfigure.KafkaProperties;

/**
 * Tests of Kafka sender configuration.
 * 
 * @author Dariusz Szpakowski
 */
class KafkaSenderConfigurationTest {
    // UUT
    ReactorKafkaEventStoreAutoConfiguration config = new ReactorKafkaEventStoreAutoConfiguration();

    @Test
    void createsDefaultSenderConfiguration() {
        // Given
        var kafkaProperties = new KafkaProperties();

        var expectedKeySerializer = StringSerializer.class;
        var expectedValueSerializer = ByteArraySerializer.class;
        var expectedClientId = "event-store-producer";
        var expectedEnableIdempotence = true;

        // When
        var producerProperties = ReactorKafkaEventStoreAutoConfiguration.producerProperties(kafkaProperties);

        // Then
        assertThat(producerProperties.get("key.serializer"))
                .describedAs("key serializer")
                .isEqualTo(expectedKeySerializer);

        assertThat(producerProperties.get("value.serializer"))
                .describedAs("value serializer")
                .isEqualTo(expectedValueSerializer);

        assertThat(producerProperties.get("client.id"))
                .describedAs("client id")
                .isEqualTo(expectedClientId);

        assertThat(producerProperties.get("enable.idempotence"))
                .describedAs("enable idempotence")
                .isEqualTo(expectedEnableIdempotence);
    }

    @Test
    void allowsOverridingDefaultSenderConfiguration() {
        // Given
        var kafkaProperties = new KafkaProperties();

        var keySerializer = UUIDSerializer.class;
        var valueSerializer = ByteArraySerializer.class;
        var clientId = "test-client";
        var testPropertyValue = "test-value";

        var producerConfig = kafkaProperties.getProducer();

        producerConfig.setKeySerializer(keySerializer);
        producerConfig.setValueSerializer(valueSerializer);

        kafkaProperties.setClientId(clientId);

        kafkaProperties
                .getProperties()
                .put("test.property", testPropertyValue);

        var expectedKeySerializer = UUIDSerializer.class;
        var expectedValueSerializer = ByteArraySerializer.class;
        var expectedClientId = clientId;
        var expectedTestPropertyValue = testPropertyValue;

        // When
        var producerProperties = ReactorKafkaEventStoreAutoConfiguration.producerProperties(kafkaProperties);

        // Then
        assertThat(producerProperties.get("key.serializer"))
                .describedAs("key serializer")
                .isEqualTo(expectedKeySerializer);

        assertThat(producerProperties.get("value.serializer"))
                .describedAs("value serializer")
                .isEqualTo(expectedValueSerializer);

        assertThat(producerProperties.get("client.id"))
                .describedAs("client id")
                .isEqualTo(expectedClientId);

        assertThat(producerProperties.get("test.property"))
                .describedAs("test configuration property value")
                .isEqualTo(expectedTestPropertyValue);
    }

    @Test
    void disablesIdempotenceWhenIncompatibleSettingsAreUsed() {
        // Given
        var kafkaProperties = new KafkaProperties();

        kafkaProperties.getProducer().setAcks("1");

        var expectedEnableIdempotence = false;

        // When
        var producerProperties = ReactorKafkaEventStoreAutoConfiguration.producerProperties(kafkaProperties);

        // Then
        assertThat(producerProperties.get("enable.idempotence"))
                .describedAs("enable idempotence")
                .isEqualTo(expectedEnableIdempotence);
    }

    @Test
    void rejectsExplicitIdempotenceWithIncompatibleSettings() {
        // Given
        var kafkaProperties = new KafkaProperties();

        kafkaProperties.getProducer().setAcks("1");
        kafkaProperties.getProducer().getProperties().put("enable.idempotence", "true");

        // When
        var thrown = assertThrows(
                ConfigException.class,
                () -> ReactorKafkaEventStoreAutoConfiguration.producerProperties(kafkaProperties));

        // Then
        assertThat(thrown)
                .describedAs("thrown exception")
                .hasMessageContaining("idempotence");
    }

    @Test
    void createsSenderOptions() {
        // Given
        var kafkaProperties = new KafkaProperties();

        var expectedClientId = "event-store-producer";
        var expectedCloseTimeout = Duration.ofMinutes(2);

        // When
        var senderOptions = config.kafkaSenderOptions(kafkaProperties, config.kafkaSenderLifecycle(kafkaProperties));

        // Then
        assertThat(senderOptions.loadClientId())
                .describedAs("client id")
                .isEqualTo(expectedClientId);

        assertThat(senderOptions.closeTimeout())
                .describedAs("close timeout")
                .isEqualTo(expectedCloseTimeout);
    }

    @Test
    void derivesSenderTimeoutsFromDefaultProducerConfiguration() {
        // Given
        var kafkaProperties = new KafkaProperties();

        var expectedCloseTimeout = Duration.ofSeconds(120);
        var expectedSendTimeout = Duration.ofSeconds(120 + 60 + 5);
        var expectedCloseWait = Duration.ofSeconds(120 + 60);

        // When
        var lifecycle = config.kafkaSenderLifecycle(kafkaProperties);

        // Then
        assertThat(lifecycle.closeTimeout())
                .describedAs("close timeout")
                .isEqualTo(expectedCloseTimeout);

        assertThat(lifecycle.sendTimeout())
                .describedAs("send timeout")
                .isEqualTo(expectedSendTimeout);

        assertThat(lifecycle.closeWait())
                .describedAs("close wait")
                .isEqualTo(expectedCloseWait);
    }

    @Test
    void derivesSenderTimeoutsFromCustomProducerConfiguration() {
        // Given
        var kafkaProperties = new KafkaProperties();

        kafkaProperties.getProducer().getProperties().put("delivery.timeout.ms", "30000");
        kafkaProperties.getProducer().getProperties().put("max.block.ms", "10000");

        var expectedCloseTimeout = Duration.ofSeconds(30);
        var expectedSendTimeout = Duration.ofSeconds(30 + 10 + 5);
        var expectedCloseWait = Duration.ofSeconds(30 + 10);

        // When
        var lifecycle = config.kafkaSenderLifecycle(kafkaProperties);

        // Then
        assertThat(lifecycle.closeTimeout())
                .describedAs("close timeout")
                .isEqualTo(expectedCloseTimeout);

        assertThat(lifecycle.sendTimeout())
                .describedAs("send timeout")
                .isEqualTo(expectedSendTimeout);

        assertThat(lifecycle.closeWait())
                .describedAs("close wait")
                .isEqualTo(expectedCloseWait);
    }
}
