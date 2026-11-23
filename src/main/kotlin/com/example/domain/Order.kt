package com.example.domain

import jakarta.persistence.Entity
import jakarta.persistence.EnumType
import jakarta.persistence.Enumerated
import jakarta.persistence.Id
import jakarta.persistence.Table
import java.util.*

@Entity
@Table(name = "orders") // "order" is a reserved word in SQL
class Order(
    @Id
    var id: UUID = UUID.randomUUID(),

    @Enumerated(EnumType.STRING)
    var status: OrderStatus = OrderStatus.PLACED,

    var shippingAddress: String? = null,
)