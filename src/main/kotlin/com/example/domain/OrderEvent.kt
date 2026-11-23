package com.example.domain

import org.springframework.modulith.events.Externalized

interface OrderEvent { val order: Order }

@Externalized("orders_ext::#{order.id}")
data class OrderCreatedEvent(override val order: Order) : OrderEvent

@Externalized("orders_ext::#{order.id}")
data class OrderUpdatedEvent(override val order: Order) : OrderEvent

@Externalized("orders_ext::#{order.id}")
data class OrderDeletedEvent(override val order: Order) : OrderEvent