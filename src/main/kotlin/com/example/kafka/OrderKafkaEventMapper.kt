package com.example.kafka

import com.example.avro.OrderKafkaEvent
import com.example.avro.OrderKafkaEventType
import com.example.domain.OrderCreatedEvent
import com.example.domain.OrderDeletedEvent
import com.example.domain.OrderEvent
import com.example.domain.OrderUpdatedEvent
import io.confluent.kafka.serializers.KafkaAvroSerializer
import java.time.Instant

class OrderKafkaEventMapper(
    schemaRegistryUrl: String,
) {
    private val serializer = KafkaAvroSerializer().apply {
        configure(mapOf("schema.registry.url" to schemaRegistryUrl), false)
    }

    fun map(event: OrderEvent): KafkaOutboxMessage {
        val record = OrderKafkaEvent.newBuilder()
            .setType(
                when (event) {
                    is OrderCreatedEvent -> OrderKafkaEventType.CREATED
                    is OrderUpdatedEvent -> OrderKafkaEventType.UPDATED
                    is OrderDeletedEvent -> OrderKafkaEventType.DELETED
                }
            )
            .setOrderId(event.order.id)
            .setStatus(event.order.status.name)
            .setShippingAddress(event.order.shippingAddress)
            .setTimestamp(Instant.now())
            .build()

        val topic = "orders"
        val bytes = serializer.serialize(topic, record)
        return KafkaOutboxMessage(topic, bytes)
    }
}
