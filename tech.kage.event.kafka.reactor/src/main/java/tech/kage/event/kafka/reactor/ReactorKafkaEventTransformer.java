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

import static java.util.Comparator.comparing;
import static java.util.stream.Collectors.toCollection;

import java.net.URI;
import java.security.GeneralSecurityException;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.SequencedMap;

import org.apache.avro.specific.SpecificRecord;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.errors.SerializationException;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.internals.RecordHeader;
import org.apache.kafka.common.serialization.Deserializer;
import org.apache.kafka.common.serialization.Serializer;
import org.springframework.stereotype.Component;

import io.atleon.kafka.KafkaSenderRecord;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;
import tech.kage.event.Event;
import tech.kage.event.EventStore;
import tech.kage.event.crypto.EventEncryptor;

/**
 * Transformer of {@link Event} instances to/from Kafka records.
 * 
 * @author Dariusz Szpakowski
 */
@Component
class ReactorKafkaEventTransformer {
    private static final String METADATA_PARTITION = "partition";
    private static final String METADATA_OFFSET = "offset";
    private static final String METADATA_HEADER_PREFIX = "header.";

    private final Serializer<SpecificRecord> kafkaAvroSerializer;
    private final Deserializer<SpecificRecord> kafkaAvroDeserializer;
    private final EventEncryptor eventEncryptor;

    /**
     * Constructs a new {@link ReactorKafkaEventTransformer} instance.
     *
     * @param kafkaAvroSerializer   an instance of {@link Serializer}
     * @param kafkaAvroDeserializer an instance of {@link Deserializer}
     * @param eventEncryptor        an instance of {@link EventEncryptor}
     */
    ReactorKafkaEventTransformer(
            Serializer<SpecificRecord> kafkaAvroSerializer,
            Deserializer<SpecificRecord> kafkaAvroDeserializer,
            EventEncryptor eventEncryptor) {
        this.kafkaAvroSerializer = kafkaAvroSerializer;
        this.kafkaAvroDeserializer = kafkaAvroDeserializer;
        this.eventEncryptor = eventEncryptor;
    }

    /**
     * Transforms the specified {@link Event} into an Atleon
     * {@link KafkaSenderRecord}.
     * 
     * @param event         event to be transformed
     * @param topic         topic used for schema selection
     * @param encryptionKey encryption key to use
     * 
     * @return a {@link KafkaSenderRecord} created from the given {@link Event}
     */
    Mono<KafkaSenderRecord<Object, byte[], Object>> transform(Event<?, ?> event, String topic, URI encryptionKey) {
        return Mono
                .fromCallable(() -> kafkaAvroSerializer.serialize(topic, event.payload()))
                .subscribeOn(Schedulers.boundedElastic())
                .flatMap(serialized -> encryptionKey != null
                        ? Mono.fromCallable(() -> eventEncryptor.encrypt(
                                serialized, event.key(), event.timestamp(), event.metadata(), encryptionKey))
                        : Mono.just(serialized))
                .map(serialized -> new ProducerRecord<Object, byte[]>(
                        topic,
                        null,
                        event.timestamp().toEpochMilli(),
                        event.key(),
                        serialized,
                        prepareHeaders(event.metadata(), encryptionKey)))
                .map(producerRecord -> KafkaSenderRecord.create(producerRecord, null));
    }

    /**
     * Transforms the specified Kafka {@link ConsumerRecord} into an
     * {@link Event}.
     * 
     * @param message Kafka message to be transformed
     * 
     * @return an {@link Event} created from the given {@link ConsumerRecord}
     * 
     * @throws SerializationException if event payload decryption fails
     */
    <K> Event<K, SpecificRecord> transform(ConsumerRecord<K, byte[]> message) {
        var key = message.key();
        var encryptedPayload = message.value();
        var timestamp = Instant.ofEpochMilli(message.timestamp());

        byte[] decryptedPayload;

        try {
            decryptedPayload = eventEncryptor.decrypt(
                    encryptedPayload, key, timestamp, toSequencedMap(message.headers()));
        } catch (GeneralSecurityException e) {
            throw new SerializationException("Error decrypting event payload", e);
        }

        var deserializedPayload = kafkaAvroDeserializer.deserialize(null, decryptedPayload);

        return Event.from(key, deserializedPayload, timestamp, metadata(message));
    }

    /**
     * Prepares Kafka record headers from the specified {@link Event}'s
     * metadata, adding the encryption key id if the payload is encrypted. The
     * headers are sorted by key.
     * 
     * @param metadata      the {@code Event}'s metadata
     * @param encryptionKey encryption key used, or {@code null} if the payload
     *                      is not encrypted
     * 
     * @return headers of the Kafka record
     * 
     * @throws ClassCastException if the metadata contains a value of type
     *                            different from {@code byte[]}
     */
    private List<Header> prepareHeaders(Map<String, Object> metadata, URI encryptionKey) {
        if (metadata.isEmpty() && encryptionKey == null) {
            return List.of();
        }

        var preparedHeaderList = metadata
                .entrySet()
                .stream()
                .map(e -> new RecordHeader(e.getKey(), (byte[]) e.getValue()))
                .map(Header.class::cast)
                .collect(toCollection(ArrayList::new));

        if (encryptionKey != null) {
            preparedHeaderList.add(new RecordHeader(EventStore.ENCRYPTION_KEY_ID, encryptionKey.toString().getBytes()));
        }

        return preparedHeaderList
                .stream()
                .sorted(comparing(Header::key))
                .toList();
    }

    /**
     * Converts the specified Kafka record headers into the metadata the
     * {@link Event}'s payload is decrypted with, in the headers' order.
     * 
     * @param headers Kafka record headers
     * 
     * @return metadata with the headers' keys and values, including the
     *         encryption key id if the payload is encrypted
     */
    private SequencedMap<String, Object> toSequencedMap(Iterable<Header> headers) {
        var associatedMetadata = new LinkedHashMap<String, Object>();

        for (var header : headers) {
            associatedMetadata.put(header.key(), header.value());
        }

        return associatedMetadata;
    }

    /**
     * Creates the {@link Event}'s metadata of the specified Kafka record: its
     * partition, its offset and its headers, whose keys are prefixed with
     * {@code header.}.
     * 
     * @param message Kafka message whose metadata is created
     * 
     * @return unmodifiable metadata of the {@code Event}
     */
    private Map<String, Object> metadata(ConsumerRecord<?, byte[]> message) {
        var metadataMap = new HashMap<String, Object>();

        metadataMap.put(METADATA_PARTITION, message.partition());
        metadataMap.put(METADATA_OFFSET, message.offset());

        for (var header : message.headers()) {
            metadataMap.put(METADATA_HEADER_PREFIX + header.key(), header.value());
        }

        return Collections.unmodifiableMap(metadataMap);
    }
}
