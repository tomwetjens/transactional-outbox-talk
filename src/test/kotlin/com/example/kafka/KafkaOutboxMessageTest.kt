package com.example.kafka

import com.example.avro.OrderKafkaEvent
import com.example.avro.OrderKafkaEventType
import io.confluent.kafka.serializers.KafkaAvroDeserializer
import io.confluent.kafka.serializers.KafkaAvroSerializer
import io.namastack.outbox.JacksonOutboxPayloadSerializer
import org.apache.avro.generic.GenericRecord
import org.junit.jupiter.api.Test
import tools.jackson.databind.json.JsonMapper
import java.time.Instant
import java.util.Base64
import java.util.UUID
import kotlin.test.assertContentEquals
import kotlin.test.assertEquals
import kotlin.test.assertFailsWith

class KafkaOutboxMessageTest {
    private val record = OrderKafkaEvent.newBuilder()
        .setType(OrderKafkaEventType.CREATED)
        .setOrderId(UUID.randomUUID())
        .setStatus("PLACED")
        .setShippingAddress("Quay Street 3")
        .setTimestamp(Instant.now())
        .build()

    @Test
    fun `encodes without a registry and delivers in Confluent wire format`() {
        val message = KafkaOutboxMessage.of(record, "orders")
        assertEquals(record.schema.toString(), message.schema)
        assertEquals(record.orderId.toString(), message.decode().get("orderId").toString())

        val config = mapOf("schema.registry.url" to "mock://embedded-schema-test")
        val serializer = KafkaAvroSerializer().apply { configure(config, false) }
        val deserializer = KafkaAvroDeserializer().apply { configure(config, false) }
        try {
            val wireBytes = serializer.serialize(message.topicName, message.decode())
            assertEquals(0, wireBytes[0].toInt())
            val delivered = deserializer.deserialize(message.topicName, wireBytes) as GenericRecord
            assertEquals(record.shippingAddress, delivered.get("shippingAddress").toString())
        } finally {
            serializer.close()
            deserializer.close()
        }
    }

    @Test
    fun `rejects invalid stored schema and trailing bytes`() {
        val message = KafkaOutboxMessage.of(record, "orders")
        assertFailsWith<RuntimeException> {
            KafkaOutboxMessage("orders", message.event, "not a schema").decode()
        }
        assertFailsWith<IllegalArgumentException> {
            KafkaOutboxMessage("orders", message.event + 1, message.schema).decode()
        }
    }

    @Test
    fun `retains branch 4 wire bytes for pending legacy outbox records`() {
        val bytes = byteArrayOf(0, 0, 0, 0, 1, 42)
        val savedPayload = """{"topicName":"orders","event":"${Base64.getEncoder().encodeToString(bytes)}"}"""
        val serializer = JacksonOutboxPayloadSerializer(JsonMapper.builder().build())
        val message = serializer.deserialize(savedPayload, KafkaOutboxMessage::class.java)

        assertEquals(null, message.schema)
        assertContentEquals(bytes, message.event)
        assertFailsWith<IllegalArgumentException> { message.decode() }
    }
}
