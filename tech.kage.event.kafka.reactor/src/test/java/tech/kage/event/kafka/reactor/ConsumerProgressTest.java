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
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Named.named;
import static org.junit.jupiter.params.provider.Arguments.arguments;

import java.util.List;
import java.util.regex.Pattern;
import java.util.stream.Stream;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.assertj.core.api.ThrowableAssert.ThrowingCallable;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.springframework.boot.test.system.CapturedOutput;
import org.springframework.boot.test.system.OutputCaptureExtension;

/**
 * Tests of {@link ConsumerProgress}.
 * 
 * @author Dariusz Szpakowski
 */
@ExtendWith(OutputCaptureExtension.class)
class ConsumerProgressTest {
    // UUT
    ConsumerProgress progress = new ConsumerProgress();

    static final String TOPIC = "test_events";

    static final TopicPartition PARTITION = new TopicPartition(TOPIC, 0);

    @Test
    void acceptsRecordsAboveStoredOffset() {
        // Given
        progress.assigned(PARTITION, -1);

        progress.emitted(consumerRecord(0, 0));

        // When
        ThrowingCallable emitRecord = () -> progress.emitted(consumerRecord(0, 1));

        // Then
        assertThatCode(emitRecord)
                .describedAs("emission of the next record")
                .doesNotThrowAnyException();
    }

    @Test
    void acceptsGapsBetweenOffsets() {
        // Given
        progress.assigned(PARTITION, 4);

        progress.emitted(consumerRecord(0, 7));

        // When
        ThrowingCallable emitRecord = () -> progress.emitted(consumerRecord(0, 100));

        // Then
        assertThatCode(emitRecord)
                .describedAs("emission of a record after a gap")
                .doesNotThrowAnyException();
    }

    @Test
    void acceptsRecordOfUnassignedPartition() {
        // Given
        progress.assigned(PARTITION, 10);

        // When
        ThrowingCallable emitRecord = () -> progress.emitted(consumerRecord(1, 0));

        // Then
        assertThatCode(emitRecord)
                .describedAs("emission of a record of a partition without a recorded assignment")
                .doesNotThrowAnyException();
    }

    @ParameterizedTest
    @MethodSource("offsetsAtOrBelowProcessed")
    void failsOnRecordAtOrBelowProcessedOffset(long storedOffset, List<Long> emittedOffsets, long offset) {
        // Given
        progress.assigned(PARTITION, storedOffset);

        emittedOffsets.forEach(emittedOffset -> progress.emitted(consumerRecord(0, emittedOffset)));

        // When
        ThrowingCallable emitRecord = () -> progress.emitted(consumerRecord(0, offset));

        // Then
        assertThatThrownBy(emitRecord)
                .describedAs("thrown exception")
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("offset " + offset + " of " + PARTITION)
                .hasMessageContaining("position was reset");
    }

    static Stream<Arguments> offsetsAtOrBelowProcessed() {
        return Stream.of(
                arguments(named("at stored offset", 5L), List.of(), 5L),
                arguments(named("below stored offset", 5L), List.of(), 0L),
                arguments(named("at emitted offset", -1L), List.of(0L, 1L), 1L),
                arguments(named("below emitted offset", -1L), List.of(0L, 1L), 0L));
    }

    @Test
    void tracksPartitionsSeparately() {
        // Given
        progress.assigned(PARTITION, 10);
        progress.assigned(new TopicPartition(TOPIC, 1), -1);

        // When
        ThrowingCallable emitRecord = () -> progress.emitted(consumerRecord(1, 0));

        // Then
        assertThatCode(emitRecord)
                .describedAs("emission of a record of another partition")
                .doesNotThrowAnyException();
    }

    @Test
    void resetsHighestOffsetOnAssignment() {
        // Given
        progress.assigned(PARTITION, -1);

        progress.emitted(consumerRecord(0, 10));

        progress.assigned(PARTITION, 3);

        // When
        ThrowingCallable emitRecord = () -> progress.emitted(consumerRecord(0, 4));

        // Then
        assertThatCode(emitRecord)
                .describedAs("emission of a record above the new stored offset")
                .doesNotThrowAnyException();
    }

    @Test
    void reportsLastAttemptedRecordAsLatest() {
        // Given
        progress.assigned(PARTITION, -1);

        progress.attempted(consumerRecord(0, 0));
        progress.attempted(consumerRecord(0, 1));

        // When
        var isLatest = progress.isLatest(consumerRecord(0, 1));

        // Then
        assertThat(isLatest)
                .describedAs("last attempted record is latest")
                .isTrue();
    }

    @Test
    void doesNotReportRecordAsLatestAfterLaterAttempt() {
        // Given
        progress.assigned(PARTITION, -1);

        progress.attempted(consumerRecord(0, 0));
        progress.attempted(consumerRecord(0, 1));

        // When
        var isLatest = progress.isLatest(consumerRecord(0, 0));

        // Then
        assertThat(isLatest)
                .describedAs("record attempted before the last one is latest")
                .isFalse();
    }

    @Test
    void reportsAttemptedRecordAsLatestAfterLaterEmission() {
        // Given
        progress.assigned(PARTITION, -1);

        progress.emitted(consumerRecord(0, 0));
        progress.attempted(consumerRecord(0, 0));

        // a prefetching operator receives the next record before the first one
        // completes

        progress.emitted(consumerRecord(0, 1));

        // When
        var isLatest = progress.isLatest(consumerRecord(0, 0));

        // Then
        assertThat(isLatest)
                .describedAs("attempted record is latest after a later record is emitted")
                .isTrue();
    }

    @Test
    void reportsInFlightRecordAsLatestAfterReassignment() {
        // Given
        progress.assigned(PARTITION, -1);

        progress.attempted(consumerRecord(0, 5));

        progress.assigned(PARTITION, 10);

        // When
        var isLatest = progress.isLatest(consumerRecord(0, 5));

        // Then
        assertThat(isLatest)
                .describedAs("in-flight record is latest after its partition is reassigned")
                .isTrue();
    }

    @Test
    void reportsRedeliveredRecordAsLatest() {
        // Given
        progress.assigned(PARTITION, -1);

        progress.attempted(consumerRecord(0, 5));

        progress.assigned(PARTITION, 4);

        progress.attempted(consumerRecord(0, 5));

        // When
        var isLatest = progress.isLatest(consumerRecord(0, 5));

        // Then
        assertThat(isLatest)
                .describedAs("redelivered record is latest")
                .isTrue();
    }

    @Test
    void doesNotReportRedeliveredRecordAsLatestAfterLaterAttempt() {
        // Given
        progress.assigned(PARTITION, -1);

        progress.attempted(consumerRecord(0, 5));
        progress.attempted(consumerRecord(0, 6));

        progress.assigned(PARTITION, 4);

        progress.attempted(consumerRecord(0, 5));

        // When
        var isLatest = progress.isLatest(consumerRecord(0, 5));

        // Then
        assertThat(isLatest)
                .describedAs("record redelivered after a later record was attempted is latest")
                .isFalse();
    }

    @Test
    void reportsHighestAttemptedRecordAsLatestAfterRedeliveryOfLowerRecord() {
        // Given
        progress.assigned(PARTITION, -1);

        progress.attempted(consumerRecord(0, 5));
        progress.attempted(consumerRecord(0, 6));

        progress.assigned(PARTITION, 4);

        progress.attempted(consumerRecord(0, 5));

        // When
        var isLatest = progress.isLatest(consumerRecord(0, 6));

        // Then
        assertThat(isLatest)
                .describedAs("highest attempted record is latest after a lower record is redelivered")
                .isTrue();
    }

    @Test
    void doesNotReportRecordOfUnassignedPartitionAsLatest() {
        // When
        var isLatest = progress.isLatest(consumerRecord(0, 0));

        // Then
        assertThat(isLatest)
                .describedAs("record of unassigned partition is latest")
                .isFalse();
    }

    @Test
    void logsOnlyFirstSkipAtWarn(CapturedOutput output) {
        // Given
        progress.assigned(PARTITION, 7);

        progress.skipped(consumerRecord(0, 5), 7);

        // When
        progress.skipped(consumerRecord(0, 6), 7);

        // Then
        assertThat(count(output, "WARN .* Skipping offset"))
                .describedAs("skips logged at WARN")
                .isEqualTo(1);
    }

    @Test
    void logsSkipAtWarnAgainAfterReassignment(CapturedOutput output) {
        // Given
        progress.assigned(PARTITION, 7);

        progress.skipped(consumerRecord(0, 5), 7);

        progress.assigned(PARTITION, 7);

        // When
        progress.skipped(consumerRecord(0, 5), 7);

        // Then
        assertThat(count(output, "WARN .* Skipping offset"))
                .describedAs("skips logged at WARN")
                .isEqualTo(2);
    }

    @Test
    void logsProceedOnce(CapturedOutput output) {
        // Given
        progress.assigned(PARTITION, -1);

        progress.proceeded(consumerRecord(0, 5), "test reason");

        // When
        progress.proceeded(consumerRecord(0, 6), "test reason");

        // Then
        assertThat(count(output, "ERROR .* could not be saved"))
                .describedAs("proceeds logged at ERROR")
                .isEqualTo(1);
    }

    @Test
    void logsProceedAgainAfterReassignment(CapturedOutput output) {
        // Given
        progress.assigned(PARTITION, -1);

        progress.proceeded(consumerRecord(0, 5), "test reason");

        progress.assigned(PARTITION, -1);

        // When
        progress.proceeded(consumerRecord(0, 7), "test reason");

        // Then
        assertThat(count(output, "ERROR .* could not be saved"))
                .describedAs("proceeds logged at ERROR")
                .isEqualTo(2);
    }

    @Test
    void logsMissingTransactionOncePerSubscription(CapturedOutput output) {
        // Given
        progress.noTransaction(TOPIC);

        // When
        progress.noTransaction(TOPIC);

        // Then
        assertThat(count(output, "WARN .* consumed outside a transaction"))
                .describedAs("missing transaction warnings")
                .isEqualTo(1);
    }

    private static ConsumerRecord<Object, byte[]> consumerRecord(int partition, long offset) {
        return new ConsumerRecord<>(TOPIC, partition, offset, null, new byte[0]);
    }

    private static long count(CapturedOutput output, String regex) {
        return Pattern.compile(regex).matcher(output.getOut()).results().count();
    }
}
