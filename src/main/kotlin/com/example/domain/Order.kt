package com.example.domain

import jakarta.persistence.Entity
import jakarta.persistence.Id
import java.util.*

@Entity(name = "orders")
class Order(
    @Id
    var id: UUID = UUID.randomUUID(),

    var status: OrderStatus = OrderStatus.PLACED,

    var shippingAddress: String? = null,
)