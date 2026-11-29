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

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

import org.apache.kafka.clients.producer.ProducerConfig;

import io.atleon.kafka.KafkaSender;
import io.atleon.kafka.ProducerInvocable;
import io.atleon.kafka.ProducerListener;
import io.atleon.kafka.ProducerListenerFactory;
import reactor.core.publisher.Mono;

/**
 * Tracks the producer behind the {@code kafkaSender} bean and derives its
 * timeouts from the producer configuration.
 * 
 * <p>
 * {@link KafkaSender#close()} only signals the current producer to close and
 * does not wait for it, and a send after it creates a new producer. The event
 * store uses this class to wait until the latest producer has closed and to
 * bound sends that could otherwise wait forever on a closed producer.
 * 
 * @author Dariusz Szpakowski
 */
class KafkaSenderLifecycle implements ProducerListenerFactory {
    private static final Duration SEND_TIMEOUT_MARGIN = Duration.ofSeconds(5);

    private final Duration closeTimeout;
    private final Duration sendTimeout;
    private final Duration closeWait;

    /**
     * Close signal of the most recently created producer.
     */
    private final AtomicReference<ProducerListener.Closure> latestProducer = new AtomicReference<>();

    /**
     * Constructs a new {@link KafkaSenderLifecycle} instance.
     * 
     * @param producerProperties Kafka producer properties
     */
    KafkaSenderLifecycle(Map<String, Object> producerProperties) {
        var config = ProducerConfig.configDef().parse(producerProperties);

        var deliveryTimeout = Duration.ofMillis((Integer) config.get(ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG));
        var maxBlock = Duration.ofMillis((Long) config.get(ProducerConfig.MAX_BLOCK_MS_CONFIG));

        this.closeTimeout = deliveryTimeout;
        this.sendTimeout = deliveryTimeout.plus(maxBlock).plus(SEND_TIMEOUT_MARGIN);
        this.closeWait = closeTimeout.plus(maxBlock);
    }

    @Override
    public ProducerListener create(ProducerInvocable invocable) {
        var closure = ProducerListener.closure();

        latestProducer.set(closure);

        return closure;
    }

    /**
     * Returns how long closing a producer may take to flush pending sends, i.e.
     * {@code delivery.timeout.ms}.
     * 
     * @return producer close timeout
     */
    Duration closeTimeout() {
        return closeTimeout;
    }

    /**
     * Returns how long a send may take before its outcome is treated as unknown,
     * i.e. {@code delivery.timeout.ms + max.block.ms} plus a margin.
     * 
     * @return send timeout
     */
    Duration sendTimeout() {
        return sendTimeout;
    }

    /**
     * Returns how long to wait for a producer to close, i.e. the close timeout
     * plus {@code max.block.ms} for a send already blocking the producer.
     * 
     * @return close wait
     */
    Duration closeWait() {
        return closeWait;
    }

    /**
     * Waits for the most recently created producer to close.
     * 
     * @param timeout maximum time to wait
     * 
     * @return {@code true} if no producer was created or the latest one has
     *         closed, {@code false} if the timeout elapsed first
     */
    boolean awaitClosed(Duration timeout) {
        var closure = latestProducer.get();

        if (closure == null) {
            return true;
        }

        return closure
                .closed()
                .thenReturn(true)
                .timeout(timeout, Mono.just(false))
                .block();
    }
}
