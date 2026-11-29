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

import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicBoolean;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Consumption progress of a single subscription. Shared by the partition
 * assignment listener, which runs on the Kafka polling thread, and the record
 * emission path.
 * 
 * <p>
 * Tracks the highest offset seen per partition, starting from the stored offset
 * at assignment. Offsets strictly increase within an assignment, so a record at
 * or below that offset means the partition's position was reset, e.g. because
 * the topic was recreated or truncated.
 * 
 * <p>
 * Also tracks the highest offset attempted per partition, i.e. whose save has
 * started. It is kept across assignments and never lowered, so that a record
 * still in flight when its partition is reassigned to the same subscription
 * remains the latest one unless a later record has been attempted.
 * 
 * @author Dariusz Szpakowski
 */
class ConsumerProgress {
    private static final Logger log = LoggerFactory.getLogger(ConsumerProgress.class);

    private static final String POSITION_RESET_MESSAGE = """
            Received offset %d of %s at or below offset %d which was already processed or stored. \
            The partition's position was reset, e.g. the topic was recreated or truncated or an \
            unclean leader election occurred. Processing it could apply events twice or skip new \
            ones, so consumption stopped. Stop all consumers of the topic, reconcile the \
            topic_offsets row of the partition with the projection, and resubscribe.""";

    private final Map<TopicPartition, Long> highestOffsets = new ConcurrentHashMap<>();
    private final Map<TopicPartition, Long> highestAttemptedOffsets = new ConcurrentHashMap<>();

    private final Set<TopicPartition> loggedSkips = ConcurrentHashMap.newKeySet();
    private final Set<TopicPartition> loggedProceeds = ConcurrentHashMap.newKeySet();
    private final AtomicBoolean loggedNoTransaction = new AtomicBoolean();

    /**
     * Records the assignment of a partition whose stored offset is
     * {@code storedOffset}.
     * 
     * @param partition    assigned partition
     * @param storedOffset offset of the last event processed from the partition
     */
    void assigned(TopicPartition partition, long storedOffset) {
        highestOffsets.put(partition, storedOffset);

        loggedSkips.remove(partition);
        loggedProceeds.remove(partition);
    }

    /**
     * Records the emission of a record.
     * 
     * @param consumerRecord emitted record
     * 
     * @throws IllegalStateException if the record's offset is not above the
     *                               highest offset seen for its partition
     */
    void emitted(ConsumerRecord<?, ?> consumerRecord) {
        highestOffsets.compute(partition(consumerRecord), (partition, highestOffset) -> {
            if (highestOffset != null && consumerRecord.offset() <= highestOffset) {
                throw new IllegalStateException(
                        POSITION_RESET_MESSAGE.formatted(consumerRecord.offset(), partition, highestOffset));
            }

            return consumerRecord.offset();
        });
    }

    /**
     * Records an attempt to save the offset of a record. Must be called before
     * the offset is saved, so that a later offset saved by this subscription is
     * always seen by {@link #isLatest(ConsumerRecord)}.
     * 
     * @param consumerRecord record whose offset is about to be saved
     */
    void attempted(ConsumerRecord<?, ?> consumerRecord) {
        highestAttemptedOffsets.merge(partition(consumerRecord), consumerRecord.offset(), Long::max);
    }

    /**
     * Returns whether a record is the latest one attempted from its partition.
     * Always true for records processed sequentially, i.e. with
     * {@code concatMap}, even if an operator requests later records ahead, and
     * for a record still in flight when its partition is reassigned.
     * 
     * @param consumerRecord record to check
     * 
     * @return {@code true} if no later record of its partition has been
     *         attempted
     */
    boolean isLatest(ConsumerRecord<?, ?> consumerRecord) {
        var highestAttemptedOffset = highestAttemptedOffsets.get(partition(consumerRecord));

        return highestAttemptedOffset != null && highestAttemptedOffset == consumerRecord.offset();
    }

    /**
     * Logs a record skipped because it was already applied. Logged at WARN for
     * the first skip per partition per assignment and at DEBUG afterwards.
     * 
     * @param consumerRecord skipped record
     * @param storedOffset   stored offset proving the record was applied
     */
    void skipped(ConsumerRecord<?, ?> consumerRecord, long storedOffset) {
        var partition = partition(consumerRecord);

        if (loggedSkips.add(partition)) {
            log.warn(
                    "Skipping offset {} of {} which was already applied (stored offset {}, {} ahead), e.g. by its"
                            + " previous owner; further skips of this partition are logged at DEBUG",
                    consumerRecord.offset(), partition, storedOffset, storedOffset - consumerRecord.offset());
        } else {
            log.debug(
                    "Skipping offset {} of {} which was already applied (stored offset {})",
                    consumerRecord.offset(), partition, storedOffset);
        }
    }

    /**
     * Logs a record processed although its offset could not be saved, once per
     * partition per assignment.
     * 
     * @param consumerRecord processed record
     * @param reason         why it could not be proven that the record was
     *                       applied
     */
    void proceeded(ConsumerRecord<?, ?> consumerRecord, String reason) {
        var partition = partition(consumerRecord);

        if (loggedProceeds.add(partition)) {
            log.error(
                    "Offset {} of {} could not be saved, but it is processed anyway because {}, so it may be"
                            + " applied twice. Logged once per partition assignment",
                    consumerRecord.offset(), partition, reason);
        }
    }

    /**
     * Logs once per subscription that events are consumed outside a transaction
     * of the event store's connection factory.
     * 
     * @param topic subscribed topic
     */
    void noTransaction(String topic) {
        if (loggedNoTransaction.compareAndSet(false, true)) {
            log.warn(
                    "Events of topic {} are consumed outside a transaction of the event store's connection factory,"
                            + " so they are processed at least once rather than exactly once",
                    topic);
        }
    }

    /**
     * Returns the topic partition of a record.
     * 
     * @param consumerRecord record whose topic partition is returned
     * 
     * @return topic partition of the record
     */
    private TopicPartition partition(ConsumerRecord<?, ?> consumerRecord) {
        return new TopicPartition(consumerRecord.topic(), consumerRecord.partition());
    }
}
