package com.example.kafka

data class KafkaOutboxMessage(
    val topicName: String,
    val event: ByteArray,
)
