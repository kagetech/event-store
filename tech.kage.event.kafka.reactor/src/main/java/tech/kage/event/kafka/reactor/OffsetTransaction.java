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

import java.util.Queue;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentLinkedQueue;

import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.transaction.reactive.TransactionSynchronization;
import org.springframework.transaction.reactive.TransactionSynchronizationManager;

import reactor.core.publisher.Mono;

/**
 * Event store state of a single database transaction: the offsets attempted
 * and saved in it and the acknowledgements of their records. Bound to the
 * transaction as one resource and registered as one synchronization, which
 * keeps registration constant per event in long transactions.
 * 
 * @author Dariusz Szpakowski
 */
class OffsetTransaction implements TransactionSynchronization {
    private static final Object RESOURCE_KEY = new Object();

    private final Set<RecordOffset> attemptedOffsets = ConcurrentHashMap.newKeySet();
    private final Set<RecordOffset> savedOffsets = ConcurrentHashMap.newKeySet();
    private final Queue<Runnable> acknowledgers = new ConcurrentLinkedQueue<>();

    private OffsetTransaction() {
        // created only by of, which binds it to the transaction
    }

    @Override
    public Mono<Void> afterCompletion(int status) {
        return Mono.fromRunnable(() -> acknowledgers.forEach(Runnable::run));
    }

    /**
     * Returns the instance bound to the given transaction, binding and
     * registering a new one if there is none.
     * 
     * @param transaction current transaction with active synchronization
     * 
     * @return the transaction's {@link OffsetTransaction}
     */
    static OffsetTransaction of(TransactionSynchronizationManager transaction) {
        var offsetTransaction = (OffsetTransaction) transaction.getResource(RESOURCE_KEY);

        if (offsetTransaction == null) {
            offsetTransaction = new OffsetTransaction();

            transaction.bindResource(RESOURCE_KEY, offsetTransaction);
            transaction.registerSynchronization(offsetTransaction);
        }

        return offsetTransaction;
    }

    /**
     * Registers an attempt to save a record's offset in this transaction.
     * 
     * @param consumerRecord record whose offset is saved
     * 
     * @return {@code true} if this is the first attempt for the record's offset
     *         in this transaction
     */
    boolean registerAttempt(ConsumerRecord<?, ?> consumerRecord) {
        return attemptedOffsets.add(RecordOffset.of(consumerRecord));
    }

    /**
     * Registers that an attempt observed that it saved a record's offset in
     * this transaction.
     * 
     * @param consumerRecord record whose offset was saved
     */
    void registerSave(ConsumerRecord<?, ?> consumerRecord) {
        savedOffsets.add(RecordOffset.of(consumerRecord));
    }

    /**
     * Returns whether an attempt observed that it saved a record's offset in this
     * transaction. An attempt cancelled before its result was observed may have
     * saved it unseen, which is not reported.
     * 
     * @param consumerRecord record whose offset is checked
     * 
     * @return {@code true} if the offset was observed to be saved
     */
    boolean hasSaved(ConsumerRecord<?, ?> consumerRecord) {
        return savedOffsets.contains(RecordOffset.of(consumerRecord));
    }

    /**
     * Registers an acknowledgement to run when this transaction completes,
     * whatever its outcome.
     * 
     * @param acknowledger record acknowledgement
     */
    void acknowledgeOnCompletion(Runnable acknowledger) {
        acknowledgers.add(acknowledger);
    }

    /**
     * Offset of a record in its topic partition. Identifies the record by its
     * offset rather than by the {@link ConsumerRecord} itself, so that payloads
     * are not retained until the transaction completes.
     * 
     * @param topic     topic of the record
     * @param partition partition of the record
     * @param offset    offset of the record
     */
    private record RecordOffset(String topic, int partition, long offset) {
        static RecordOffset of(ConsumerRecord<?, ?> consumerRecord) {
            return new RecordOffset(consumerRecord.topic(), consumerRecord.partition(), consumerRecord.offset());
        }
    }
}
