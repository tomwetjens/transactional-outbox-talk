package com.example.kafka

import com.example.avro.OrderKafkaEvent
import com.example.avro.OrderKafkaEventType
import com.example.domain.OrderCreatedEvent
import com.example.domain.OrderDeletedEvent
import com.example.domain.OrderEvent
import com.example.domain.OrderUpdatedEvent
import io.confluent.kafka.serializers.KafkaAvroSerializer
import io.namastack.outbox.Outbox
import org.springframework.beans.factory.annotation.Value
import org.springframework.stereotype.Component
import java.time.Instant

@Component
class OrderOutboxPublisher(
    private val outbox: Outbox,
    @Value("\${spring.kafka.properties.schema.registry.url}") schemaRegistryUrl: String,
) {
    private val serializer = KafkaAvroSerializer().apply {
        configure(mapOf("schema.registry.url" to schemaRegistryUrl), false)
    }

    fun publish(event: OrderEvent) {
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
        outbox.schedule(KafkaOutboxMessage(topic, bytes), event.order.id.toString())
    }
}
