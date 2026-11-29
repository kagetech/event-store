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

package tech.kage.event.postgres;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

import org.apache.kafka.common.serialization.Serializer;
import org.junit.jupiter.api.Test;
import org.springframework.boot.kafka.autoconfigure.KafkaProperties;
import org.springframework.boot.test.context.FilteredClassLoader;
import org.springframework.boot.test.context.runner.ApplicationContextRunner;
import org.springframework.r2dbc.core.DatabaseClient;

/**
 * Integration tests for {@link PostgresEventStoreAutoConfiguration} with and
 * without {@code spring-boot-kafka} on the classpath.
 * 
 * @author Dariusz Szpakowski
 */
class PostgresEventStoreAutoConfigurationIT {
    ApplicationContextRunner contextRunner = new ApplicationContextRunner()
            .withUserConfiguration(PostgresEventStoreAutoConfiguration.class)
            .withBean(DatabaseClient.class, () -> mock(DatabaseClient.class))
            .withPropertyValues("schema.registry.url=http://localhost:8081");

    @Test
    void configuresSerializerFromKafkaPropertiesIfAvailable() {
        // Given
        var kafkaProperties = new KafkaProperties();

        kafkaProperties.getProperties().put("schema.registry.url", "http://localhost:8081");

        var contextRunnerWithKafkaProperties = contextRunner
                .withBean(KafkaProperties.class, () -> kafkaProperties);

        // When
        contextRunnerWithKafkaProperties.run(context -> {
            // Then
            assertThat(context)
                    .describedAs("application context")
                    .hasSingleBean(Serializer.class)
                    .hasSingleBean(PostgresEventStoreAutoConfiguration.KafkaPropertiesSerializerConfiguration.class);
        });
    }

    @Test
    void configuresSerializerFromSchemaRegistryUrlIfKafkaPropertiesBeanIsNotAvailable() {
        // When
        contextRunner.run(context -> {
            // Then
            assertThat(context)
                    .describedAs("application context")
                    .hasSingleBean(Serializer.class)
                    .doesNotHaveBean(PostgresEventStoreAutoConfiguration.KafkaPropertiesSerializerConfiguration.class);
        });
    }

    @Test
    void configuresSerializerFromSchemaRegistryUrlIfKafkaPropertiesIsNotOnClasspath() {
        // Given
        var contextRunnerWithoutKafkaProperties = contextRunner
                .withClassLoader(new FilteredClassLoader(KafkaProperties.class));

        // When
        contextRunnerWithoutKafkaProperties.run(context -> {
            // Then
            assertThat(context)
                    .describedAs("application context")
                    .hasSingleBean(Serializer.class)
                    .doesNotHaveBean(PostgresEventStoreAutoConfiguration.KafkaPropertiesSerializerConfiguration.class);
        });
    }
}
