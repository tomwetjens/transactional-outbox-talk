package com.example.domain

sealed class OrderEvent

class OrderCreatedEvent : OrderEvent()
class OrderUpdatedEvent : OrderEvent()
class OrderDeletedEvent : OrderEvent()