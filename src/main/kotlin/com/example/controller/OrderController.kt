package com.example.controller

import com.example.domain.OrderService
import org.springframework.web.bind.annotation.DeleteMapping
import org.springframework.web.bind.annotation.PathVariable
import org.springframework.web.bind.annotation.PostMapping
import org.springframework.web.bind.annotation.PutMapping
import org.springframework.web.bind.annotation.RequestMapping
import org.springframework.web.bind.annotation.RestController
import java.util.UUID

@RestController
@RequestMapping("/orders")
class OrderController(
    private val orderService: OrderService,
) {

    @PostMapping
    fun create() {
        orderService.create()
    }

    @PutMapping("/{id}")
    fun update(@PathVariable id: UUID) {
        orderService.update()
    }

    @DeleteMapping("/{id}")
    fun delete(@PathVariable id: UUID) {
        orderService.delete(id)
    }

}