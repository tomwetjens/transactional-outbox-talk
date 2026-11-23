package com.example.domain

import com.example.persistence.OrderRepository
import org.springframework.context.ApplicationEventPublisher
import org.springframework.stereotype.Service
import org.springframework.transaction.annotation.Transactional
import java.util.UUID

@Service
class OrderService(
    private val orderRepository: OrderRepository,
    private val applicationEventPublisher: ApplicationEventPublisher,
) {

    @Transactional
    fun placeOrder(order: Order) {
        orderRepository.save(order)

        applicationEventPublisher.publishEvent(OrderCreatedEvent(order))
    }

    @Transactional
    fun updateShippingAddress(id: UUID, shippingAddress: String) {
        val order = orderRepository.findById(id).orElseThrow()
        order.shippingAddress = shippingAddress

        orderRepository.save(order)

        applicationEventPublisher.publishEvent(OrderUpdatedEvent(order))
    }

}