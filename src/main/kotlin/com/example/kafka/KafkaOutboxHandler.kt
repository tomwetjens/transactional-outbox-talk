package com.example.kafka

import io.namastack.outbox.annotation.OutboxHandler
import io.namastack.outbox.handler.OutboxRecordMetadata
import org.apache.avro.generic.GenericRecord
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
) {
    @OutboxHandler
    fun publish(message: KafkaOutboxMessage, metadata: OutboxRecordMetadata) {
        kafkaTemplate.send(message.topicName, metadata.key, message.decode()).get()
    }
}

@Configuration
class OutboxKafkaConfiguration {
    @Bean
    fun avroKafkaTemplate(kafkaProperties: KafkaProperties): KafkaTemplate<String, GenericRecord> =
        KafkaTemplate(DefaultKafkaProducerFactory(kafkaProperties.buildProducerProperties()))
}
