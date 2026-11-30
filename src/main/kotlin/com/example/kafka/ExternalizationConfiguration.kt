package com.example.kafka

import com.example.avro.OrderKafkaEvent
import com.example.avro.OrderKafkaEventType
import com.example.domain.OrderCreatedEvent
import com.example.domain.OrderDeletedEvent
import com.example.domain.OrderEvent
import com.example.domain.OrderUpdatedEvent
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.modulith.events.EventExternalizationConfiguration
import org.springframework.modulith.events.RoutingTarget
import java.time.Instant
import kotlin.jvm.java

@Configuration
class ExternalizationConfiguration {

    @Bean
    fun orderEventExternalization(): EventExternalizationConfiguration =
        EventExternalizationConfiguration.externalizing()
            .selectByType(OrderEvent::class.java)
            .route(OrderEvent::class.java) { event ->
                RoutingTarget.forTarget("orders").andKey(event.order.id.toString())
            }
            .mapping(OrderEvent::class.java) { event ->
                OrderKafkaEvent.newBuilder()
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
            }
            .build()

}