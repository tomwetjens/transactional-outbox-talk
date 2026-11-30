package com.example.kafka

import com.example.avro.OrderKafkaEvent
import com.example.avro.OrderKafkaEventType
import com.example.domain.OrderCreatedEvent
import com.example.domain.OrderDeletedEvent
import com.example.domain.OrderEvent
import com.example.domain.OrderUpdatedEvent
import java.time.Instant

class OrderKafkaEventMapper {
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
        return KafkaOutboxMessage.of(record, topic)
    }
}
