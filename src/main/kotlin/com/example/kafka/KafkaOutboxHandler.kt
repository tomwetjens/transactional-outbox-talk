package com.example.kafka

import io.namastack.outbox.annotation.OutboxHandler
import io.namastack.outbox.handler.OutboxRecordMetadata
import org.slf4j.LoggerFactory
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.stereotype.Component

private val logger = LoggerFactory.getLogger(KafkaOutboxHandler::class.java)

@Component
class KafkaOutboxHandler(
    private val kafkaTemplate: KafkaTemplate<String, ByteArray>,
) {
    @OutboxHandler
    fun publish(message: KafkaOutboxMessage, metadata: OutboxRecordMetadata) {
        logger.info("Publishing message to Kafka topic: ${message.topicName}, key: ${metadata.key}")
        kafkaTemplate.send(message.topicName, metadata.key, message.event).get()
        logger.info("Message published to Kafka topic: ${message.topicName}, key: ${metadata.key}")
    }
}

