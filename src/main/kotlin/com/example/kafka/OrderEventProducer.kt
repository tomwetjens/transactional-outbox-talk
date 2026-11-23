package com.example.kafka

import com.example.avro.OrderKafkaEvent
import com.example.avro.OrderKafkaEventType
import com.example.domain.OrderCreatedEvent
import com.example.domain.OrderDeletedEvent
import com.example.domain.OrderUpdatedEvent
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.stereotype.Component
import org.springframework.transaction.event.TransactionalEventListener
import java.time.Instant

@Component
class OrderEventProducer(
    private val kafkaTemplate: KafkaTemplate<String, OrderKafkaEvent>,
) {

    @TransactionalEventListener
    fun onCreated(event: OrderCreatedEvent) {
        kafkaTemplate.send("orders", OrderKafkaEvent.newBuilder()
            .setType(OrderKafkaEventType.CREATED)
            .setOrderId(event.order.id)
            .setStatus(event.order.status.name)
            .setShippingAddress(event.order.shippingAddress)
            .setTimestamp(Instant.now())
            .build())
    }

    @TransactionalEventListener
    fun onUpdated(event: OrderUpdatedEvent) {
        kafkaTemplate.send("orders", OrderKafkaEvent.newBuilder()
            .setType(OrderKafkaEventType.UPDATED)
            .setOrderId(event.order.id)
            .setStatus(event.order.status.name)
            .setShippingAddress(event.order.shippingAddress)
            .setTimestamp(Instant.now())
            .build())
    }

    @TransactionalEventListener
    fun onDeleted(event: OrderDeletedEvent) {
        kafkaTemplate.send("orders", OrderKafkaEvent.newBuilder()
            .setType(OrderKafkaEventType.DELETED)
            .setOrderId(event.order.id)
            .setStatus(event.order.status.name)
            .setShippingAddress(event.order.shippingAddress)
            .setTimestamp(Instant.now())
            .build())
    }

}