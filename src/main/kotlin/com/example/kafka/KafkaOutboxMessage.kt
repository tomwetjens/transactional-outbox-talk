package com.example.kafka

import org.apache.avro.Schema
import org.apache.avro.generic.GenericDatumReader
import org.apache.avro.generic.GenericRecord
import org.apache.avro.io.DecoderFactory
import org.apache.avro.io.EncoderFactory
import org.apache.avro.specific.SpecificDatumWriter
import org.apache.avro.specific.SpecificRecordBase
import java.io.ByteArrayOutputStream

class KafkaOutboxMessage(
    val topicName: String,
    val event: ByteArray,
    val schema: String? = null,
) {
    fun decode(): GenericRecord {
        val savedSchema = requireNotNull(schema) { "Outbox message has no embedded schema" }
        val decoder = DecoderFactory.get().binaryDecoder(event, null)
        val record = GenericDatumReader<GenericRecord>(Schema.Parser().parse(savedSchema)).read(null, decoder)
        require(decoder.isEnd) { "Encoded record has trailing bytes" }
        return record
    }

    companion object {
        fun of(record: SpecificRecordBase, topicName: String): KafkaOutboxMessage {
            require(topicName.isNotBlank()) { "Outbox topic must not be blank" }
            val out = ByteArrayOutputStream()
            val encoder = EncoderFactory.get().binaryEncoder(out, null)
            SpecificDatumWriter<SpecificRecordBase>(record.schema, record.specificData).write(record, encoder)
            encoder.flush()
            return KafkaOutboxMessage(topicName, out.toByteArray(), record.schema.toString())
        }
    }
}
