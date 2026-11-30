package com.example.kafka

import io.namastack.outbox.annotation.OutboxHandler
import io.namastack.outbox.handler.OutboxRecordMetadata
import org.apache.avro.generic.GenericRecord
import org.apache.kafka.common.serialization.ByteArraySerializer
import org.springframework.beans.factory.annotation.Qualifier
import org.springframework.boot.kafka.autoconfigure.KafkaProperties
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.kafka.core.DefaultKafkaProducerFactory
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.stereotype.Component

@Component
class KafkaOutboxHandler(
    @Qualifier("avroKafkaTemplate") private val kafkaTemplate: KafkaTemplate<String, GenericRecord>,
    @Qualifier("legacyKafkaTemplate") private val legacyKafkaTemplate: KafkaTemplate<String, ByteArray>,
) {
    @OutboxHandler
    fun publish(message: KafkaOutboxMessage, metadata: OutboxRecordMetadata) {
        if (message.schema == null) {
            legacyKafkaTemplate.send(message.topicName, metadata.key, message.event).get()
        } else {
            kafkaTemplate.send(message.topicName, metadata.key, message.decode()).get()
        }
    }
}

@Configuration
class OutboxKafkaConfiguration {
    @Bean
    fun avroKafkaTemplate(kafkaProperties: KafkaProperties): KafkaTemplate<String, GenericRecord> =
        KafkaTemplate(DefaultKafkaProducerFactory(kafkaProperties.buildProducerProperties()))

    @Bean
    fun legacyKafkaTemplate(kafkaProperties: KafkaProperties): KafkaTemplate<String, ByteArray> {
        val properties = kafkaProperties.buildProducerProperties().toMutableMap()
        properties["value.serializer"] = ByteArraySerializer::class.java
        return KafkaTemplate(DefaultKafkaProducerFactory(properties))
    }
}
