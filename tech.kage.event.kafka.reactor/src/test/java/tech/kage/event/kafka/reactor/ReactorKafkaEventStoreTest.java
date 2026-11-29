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
import static org.junit.jupiter.api.Named.named;
import static org.junit.jupiter.params.provider.Arguments.arguments;

import java.lang.reflect.Proxy;
import java.util.Map;
import java.util.Optional;
import java.util.stream.Stream;

import org.apache.avro.specific.SpecificRecord;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.ByteArraySerializer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.springframework.boot.kafka.autoconfigure.KafkaProperties;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;
import org.springframework.r2dbc.connection.ConnectionHolder;

import io.atleon.kafka.KafkaReceiverOptions;
import io.atleon.kafka.KafkaSender;
import io.atleon.kafka.KafkaSenderOptions;
import io.r2dbc.spi.Connection;

/**
 * Tests of {@link ReactorKafkaEventStore} that need no Kafka or database.
 * 
 * @author Dariusz Szpakowski
 */
@ExtendWith(OutputCaptureExtension.class)
class ReactorKafkaEventStoreTest {
    @Test
    void warnsWhenProducerDoesNotCloseInTime(CapturedOutput output) {
        // Given
        var lifecycle = new KafkaSenderLifecycle(Map.of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092",
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class,
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class,
                ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 300,
                ProducerConfig.MAX_BLOCK_MS_CONFIG, 0));

        // a producer was created and never reports that it closed

        lifecycle.create(null);

        var store = new ReactorKafkaEventStore<String, SpecificRecord>(
                KafkaSender.create(KafkaSenderOptions.<Object, byte[]>newBuilder().build()),
                lifecycle,
                KafkaReceiverOptions.<String, byte[]>newBuilder().build(),
                new KafkaProperties(),
                null,
                null,
                Optional.empty());

        // When
        store.destroy();

        // Then
        assertThat(output.getOut())
                .describedAs("logged output")
                .contains("Kafka producer did not close within " + lifecycle.closeWait());
    }

    @ParameterizedTest
    @MethodSource("connectionHolders")
    void checksWhetherConnectionIsInDatabaseTransaction(ConnectionHolder holder, boolean expectedInTransaction) {
        // When
        var inTransaction = ReactorKafkaEventStore.inDatabaseTransaction(holder);

        // Then
        assertThat(inTransaction)
                .describedAs("in database transaction")
                .isEqualTo(expectedInTransaction);
    }

    static Stream<Arguments> connectionHolders() {
        return Stream.of(
                arguments(named("connection in a transaction", new ConnectionHolder(connection(false))), true),
                arguments(named("connection in auto-commit mode", new ConnectionHolder(connection(true))), false),
                arguments(named("holder without connection", new ConnectionHolder(null)), false));
    }

    private static Connection connection(boolean autoCommit) {
        return (Connection) Proxy.newProxyInstance(
                Connection.class.getClassLoader(),
                new Class<?>[] { Connection.class },
                (proxy, method, args) -> method.getName().equals("isAutoCommit") ? autoCommit : null);
    }
}
