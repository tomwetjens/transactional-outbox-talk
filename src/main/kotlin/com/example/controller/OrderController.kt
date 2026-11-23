package com.example.controller

import com.example.domain.Order
import com.example.domain.OrderService
import org.springframework.web.bind.annotation.*
import java.util.*

@RestController
@RequestMapping("/orders")
class OrderController(
    private val orderService: OrderService,
) {

    @PostMapping
    fun placeOrder() {
        orderService.placeOrder(Order())
    }

    @PutMapping("/{id}/address")
    fun updateShippingAddress(@PathVariable id: UUID, @RequestBody shippingAddress: String) {
        orderService.updateShippingAddress(id, shippingAddress)
    }
}