package com.example.domain

sealed interface OrderEvent { val order: Order }

data class OrderCreatedEvent(override val order: Order) : OrderEvent

data class OrderUpdatedEvent(override val order: Order) : OrderEvent

data class OrderDeletedEvent(override val order: Order) : OrderEvent