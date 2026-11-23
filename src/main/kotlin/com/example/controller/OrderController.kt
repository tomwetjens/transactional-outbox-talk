package com.example.controller

import com.example.domain.Order
import com.example.domain.OrderService
import org.springframework.http.ResponseEntity
import org.springframework.web.bind.annotation.*
import java.net.URI
import java.util.*

@RestController
@RequestMapping("/orders")
class OrderController(
    private val orderService: OrderService,
) {

    @PostMapping
    fun placeOrder(@RequestBody request: PlaceOrderRequest): ResponseEntity<Void> {
        val order = Order(shippingAddress = request.shippingAddress)

        orderService.placeOrder(order)

        return ResponseEntity.ok()
            .location(URI.create("/orders/${order.id}"))
            .build()
    }

    @PutMapping("/{id}/address")
    fun updateShippingAddress(@PathVariable id: UUID, @RequestBody request: ShippingAddressRequest) {
        orderService.updateShippingAddress(id, request.shippingAddress)
    }
}