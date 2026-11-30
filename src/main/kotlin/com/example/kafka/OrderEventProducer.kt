package com.example.kafka

import com.example.avro.OrderKafkaEvent
import com.example.avro.OrderKafkaEventType
import com.example.domain.OrderCreatedEvent
import com.example.domain.OrderDeletedEvent
import com.example.domain.OrderUpdatedEvent
import org.slf4j.LoggerFactory
import org.springframework.kafka.core.KafkaTemplate
import org.springframework.modulith.events.ApplicationModuleListener
import org.springframework.stereotype.Component
import org.springframework.transaction.event.TransactionalEventListener
import java.time.Instant

private val logger = LoggerFactory.getLogger(OrderEventProducer::class.java)

@Component
class OrderEventProducer(
    private val kafkaTemplate: KafkaTemplate<String, OrderKafkaEvent>,
) {

    private fun send(kafkaEvent: OrderKafkaEvent) {
        logger.info("Producing Kafka event: $kafkaEvent")
        kafkaTemplate.send("orders", kafkaEvent.orderId.toString(),kafkaEvent)
    }

    @TransactionalEventListener
    fun onCreated(event: OrderCreatedEvent) {
        send(
            OrderKafkaEvent.newBuilder()
                .setType(OrderKafkaEventType.CREATED)
                .setOrderId(event.order.id)
                .setStatus(event.order.status.name)
                .setShippingAddress(event.order.shippingAddress)
                .setTimestamp(Instant.now())
                .build()
        )
    }

    @TransactionalEventListener
    fun onUpdated(event: OrderUpdatedEvent) {
        send(
            OrderKafkaEvent.newBuilder()
                .setType(OrderKafkaEventType.UPDATED)
                .setOrderId(event.order.id)
                .setStatus(event.order.status.name)
                .setShippingAddress(event.order.shippingAddress)
                .setTimestamp(Instant.now())
                .build()
        )
    }

    @TransactionalEventListener
    fun onDeleted(event: OrderDeletedEvent) {
        send(
            OrderKafkaEvent.newBuilder()
                .setType(OrderKafkaEventType.DELETED)
                .setOrderId(event.order.id)
                .setStatus(event.order.status.name)
                .setShippingAddress(event.order.shippingAddress)
                .setTimestamp(Instant.now())
                .build()
        )
    }

}