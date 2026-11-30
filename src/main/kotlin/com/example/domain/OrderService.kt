package com.example.domain

import com.example.persistence.OrderRepository
import com.example.kafka.OrderOutboxPublisher
import org.slf4j.LoggerFactory
import org.springframework.stereotype.Service
import org.springframework.transaction.annotation.Transactional
import java.util.UUID

private val logger = LoggerFactory.getLogger(OrderService::class.java)

@Service
class OrderService(
    private val orderRepository: OrderRepository,
    private val orderOutboxPublisher: OrderOutboxPublisher,
) {

    @Transactional
    fun placeOrder(order: Order) {
        logger.info("Placing order: ${order.id}")

        orderRepository.save(order)

        orderOutboxPublisher.publish(OrderCreatedEvent(order))
    }

    @Transactional
    fun updateShippingAddress(id: UUID, shippingAddress: String) {
        logger.info("Updating shipping address: $id, $shippingAddress")

        val order = orderRepository.findById(id).orElseThrow()
        order.shippingAddress = shippingAddress

        orderRepository.save(order)

        orderOutboxPublisher.publish(OrderUpdatedEvent(order))
    }

}