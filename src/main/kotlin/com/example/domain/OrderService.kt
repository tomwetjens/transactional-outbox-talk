package com.example.domain

import com.example.persistence.OrderRepository
import org.springframework.context.ApplicationEventPublisher
import org.springframework.stereotype.Service
import org.springframework.transaction.annotation.Transactional
import java.util.*

@Service
class OrderService(
    private val orderRepository: OrderRepository,
    private val applicationEventPublisher: ApplicationEventPublisher,
) {

    @Transactional
    fun create() {
        orderRepository.save(Order())

        applicationEventPublisher.publishEvent(OrderCreatedEvent())
    }

    @Transactional
    fun update() {
        orderRepository.save(Order())

        applicationEventPublisher.publishEvent(OrderUpdatedEvent())
    }

    @Transactional
    fun delete(id: UUID) {
        orderRepository.deleteById(id)

        applicationEventPublisher.publishEvent(OrderDeletedEvent())
    }

}