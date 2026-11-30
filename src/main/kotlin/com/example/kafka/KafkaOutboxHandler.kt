package com.example.kafka

import io.namastack.outbox.annotation.OutboxHandler
import io.namastack.outbox.handler.OutboxRecordMetadata
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.stereotype.Component

@Component
class KafkaOutboxHandler(
    private val kafkaTemplate: KafkaTemplate<String, ByteArray>,
) {
    @OutboxHandler
    fun publish(message: KafkaOutboxMessage, metadata: OutboxRecordMetadata) {
        kafkaTemplate.send(message.topicName, metadata.key, message.event).get()
    }
}
