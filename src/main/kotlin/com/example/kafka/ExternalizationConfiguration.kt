package com.example.kafka

import com.example.avro.OrderKafkaEvent
import com.example.avro.OrderKafkaEventType
import com.example.domain.OrderCreatedEvent
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.modulith.events.EventExternalizationConfiguration
import org.springframework.modulith.events.RoutingTarget
import java.time.Instant

@Configuration
class ExternalizationConfiguration {

    //@Bean
    fun eventExternalizationConfiguration(): EventExternalizationConfiguration =
        EventExternalizationConfiguration.externalizing()
            .select(EventExternalizationConfiguration.annotatedAsExternalized())
            .mapping(OrderCreatedEvent::class.java) { event ->
                OrderKafkaEvent.newBuilder()
                    .setType(OrderKafkaEventType.CREATED)
                    .setOrderId(event.order.id)
                    .setStatus(event.order.status.name)
                    .setShippingAddress(event.order.shippingAddress)
                    .setTimestamp(Instant.now())
                    .build()
            }
            .route(OrderKafkaEvent::class.java) { kafkaEvent ->
                RoutingTarget.forTarget("orders").andKey(kafkaEvent.orderId.toString())
            }
            .build()

}