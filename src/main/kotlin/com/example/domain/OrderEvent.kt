package com.example.domain

sealed class OrderEvent(val order: Order)

class OrderCreatedEvent(order: Order) : OrderEvent(order)
class OrderUpdatedEvent(order: Order) : OrderEvent(order)
class OrderDeletedEvent(order: Order) : OrderEvent(order)