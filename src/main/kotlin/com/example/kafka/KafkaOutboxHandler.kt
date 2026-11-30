package com.example.kafka

import io.namastack.outbox.annotation.OutboxHandler
import io.namastack.outbox.handler.OutboxRecordMetadata
import org.apache.avro.generic.GenericRecord
import org.slf4j.Logger
import org.slf4j.LoggerFactory
import org.springframework.beans.factory.annotation.Qualifier
import org.springframework.boot.kafka.autoconfigure.KafkaProperties
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.kafka.core.DefaultKafkaProducerFactory
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.stereotype.Component

val logger: Logger = LoggerFactory.getLogger(KafkaOutboxHandler::class.java)

@Component
class KafkaOutboxHandler(
    @Qualifier("avroKafkaTemplate") private val kafkaTemplate: KafkaTemplate<String, GenericRecord>,
) {
    @OutboxHandler
    fun publish(message: KafkaOutboxMessage, metadata: OutboxRecordMetadata) {
        logger.info("Publishing message to Kafka topic: ${message.topicName}, key: ${metadata.key}")
        kafkaTemplate.send(message.topicName, metadata.key, message.decode()).get()
        logger.info("Message published to Kafka topic: ${message.topicName}, key: ${metadata.key}")
    }
}

@Configuration
class OutboxKafkaConfiguration {
    @Bean
    fun avroKafkaTemplate(kafkaProperties: KafkaProperties): KafkaTemplate<String, GenericRecord> =
        KafkaTemplate(DefaultKafkaProducerFactory(kafkaProperties.buildProducerProperties()))
}
