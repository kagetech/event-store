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

import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.transaction.reactive.TransactionContextManager;
import org.springframework.transaction.reactive.TransactionSynchronization;
import org.springframework.transaction.reactive.TransactionSynchronizationManager;

/**
 * Tests of {@link OffsetTransaction}.
 * 
 * @author Dariusz Szpakowski
 */
class OffsetTransactionTest {
    @Test
    void bindsOneInstancePerTransaction() {
        // Given
        var transaction = newTransaction();

        var first = OffsetTransaction.of(transaction);

        // When
        var second = OffsetTransaction.of(transaction);

        // Then
        assertThat(second)
                .describedAs("offset transaction of the same transaction")
                .isSameAs(first);

        assertThat(transaction.getSynchronizations())
                .describedAs("registered synchronizations")
                .containsExactly(first);
    }

    @Test
    void bindsSeparateInstancesToSeparateTransactions() {
        // Given
        var first = OffsetTransaction.of(newTransaction());

        var otherTransaction = newTransaction();

        // When
        var second = OffsetTransaction.of(otherTransaction);

        // Then
        assertThat(second)
                .describedAs("offset transaction of another transaction")
                .isNotSameAs(first);
    }

    @Test
    void reportsFirstAttempt() {
        // Given
        var offsetTransaction = OffsetTransaction.of(newTransaction());

        // When
        var firstAttempt = offsetTransaction.registerAttempt(consumerRecord("test_events", 0, 5));

        // Then
        assertThat(firstAttempt)
                .describedAs("first attempt")
                .isTrue();
    }

    @Test
    void reportsRetryWithEqualRecord() {
        // Given
        var offsetTransaction = OffsetTransaction.of(newTransaction());

        offsetTransaction.registerAttempt(consumerRecord("test_events", 0, 5));

        // When
        var firstAttempt = offsetTransaction.registerAttempt(consumerRecord("test_events", 0, 5));

        // Then
        assertThat(firstAttempt)
                .describedAs("first attempt of a retry with an equal record")
                .isFalse();
    }

    @ParameterizedTest
    @MethodSource("otherRecords")
    void reportsFirstAttemptOfOtherRecord(ConsumerRecord<Object, byte[]> otherRecord) {
        // Given
        var offsetTransaction = OffsetTransaction.of(newTransaction());

        offsetTransaction.registerAttempt(consumerRecord("test_events", 0, 5));

        // When
        var firstAttempt = offsetTransaction.registerAttempt(otherRecord);

        // Then
        assertThat(firstAttempt)
                .describedAs("first attempt of another record")
                .isTrue();
    }

    static Stream<Arguments> otherRecords() {
        return Stream.of(
                arguments(named("other offset", consumerRecord("test_events", 0, 6))),
                arguments(named("other partition", consumerRecord("test_events", 1, 5))),
                arguments(named("other topic", consumerRecord("other_events", 0, 5))));
    }

    @Test
    void reportsSavedOffset() {
        // Given
        var offsetTransaction = OffsetTransaction.of(newTransaction());

        offsetTransaction.registerSave(consumerRecord("test_events", 0, 5));

        // When
        var saved = offsetTransaction.hasSaved(consumerRecord("test_events", 0, 5));

        // Then
        assertThat(saved)
                .describedAs("offset saved")
                .isTrue();
    }

    @Test
    void reportsAttemptedOffsetAsNotSaved() {
        // Given
        var offsetTransaction = OffsetTransaction.of(newTransaction());

        // the attempt is cancelled before its result is observed

        offsetTransaction.registerAttempt(consumerRecord("test_events", 0, 5));

        // When
        var saved = offsetTransaction.hasSaved(consumerRecord("test_events", 0, 5));

        // Then
        assertThat(saved)
                .describedAs("offset saved")
                .isFalse();
    }

    @ParameterizedTest
    @ValueSource(ints = {
            TransactionSynchronization.STATUS_COMMITTED,
            TransactionSynchronization.STATUS_ROLLED_BACK,
            TransactionSynchronization.STATUS_UNKNOWN })
    void acknowledgesAllRecordsOnCompletion(int status) {
        // Given
        var offsetTransaction = OffsetTransaction.of(newTransaction());

        var acknowledgements = new AtomicInteger();

        offsetTransaction.acknowledgeOnCompletion(acknowledgements::incrementAndGet);
        offsetTransaction.acknowledgeOnCompletion(acknowledgements::incrementAndGet);
        offsetTransaction.acknowledgeOnCompletion(acknowledgements::incrementAndGet);

        var expectedAcknowledgements = 3;

        // When
        offsetTransaction.afterCompletion(status).block();

        // Then
        assertThat(acknowledgements)
                .describedAs("acknowledgements")
                .hasValue(expectedAcknowledgements);
    }

    @Test
    void doesNotAcknowledgeBeforeCompletion() {
        // Given
        var offsetTransaction = OffsetTransaction.of(newTransaction());

        var acknowledgements = new AtomicInteger();

        // When
        offsetTransaction.acknowledgeOnCompletion(acknowledgements::incrementAndGet);

        // Then
        assertThat(acknowledgements)
                .describedAs("acknowledgements")
                .hasValue(0);
    }

    private static TransactionSynchronizationManager newTransaction() {
        return TransactionSynchronizationManager
                .forCurrentTransaction()
                .doOnNext(TransactionSynchronizationManager::initSynchronization)
                .contextWrite(TransactionContextManager.createTransactionContext())
                .contextWrite(TransactionContextManager.getOrCreateContextHolder())
                .block();
    }

    private static ConsumerRecord<Object, byte[]> consumerRecord(String topic, int partition, long offset) {
        return new ConsumerRecord<>(topic, partition, offset, null, new byte[0]);
    }
}
