package com.example.kafka

import com.example.domain.OrderEvent
import org.springframework.context.annotation.Bean
import org.springframework.context.annotation.Configuration
import org.springframework.core.env.Environment
import org.springframework.modulith.events.EventExternalizationConfiguration
import org.springframework.modulith.events.RoutingTarget

@Configuration
class ExternalizationConfiguration {

    @Bean
    fun orderEventExternalization(environment: Environment): EventExternalizationConfiguration =
        EventExternalizationConfiguration.externalizing()
            .selectByType(OrderEvent::class.java)
            .route(OrderEvent::class.java) { event ->
                RoutingTarget.forTarget("orders").andKey(event.order.id.toString())
            }
            .mapping(
                OrderEvent::class.java,
                OrderKafkaEventMapper(environment.getRequiredProperty("spring.kafka.properties.schema.registry.url"))::map,
            )
            .build()
}
