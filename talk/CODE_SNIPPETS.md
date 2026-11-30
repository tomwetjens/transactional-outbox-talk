# Code snippets

## main: Dual write

Temporary demo edit (not part of the Spring Modulith branch):

```kotlin
@TransactionalEventListener(phase = TransactionPhase.BEFORE_COMMIT)
```

## 1: Spring Modulith

Starting from `main`, apply the following changes to reach this branch's Spring Modulith setup. The `spring-modulith.version` property is already present on `main`; no property or import snippets are needed here.

In `pom.xml`, add this block before `<dependencies>`:

```xml
<dependencyManagement>
    <dependencies>
        <dependency>
            <groupId>org.springframework.modulith</groupId>
            <artifactId>spring-modulith-bom</artifactId>
            <version>${spring-modulith.version}</version>
            <type>pom</type>
            <scope>import</scope>
        </dependency>
    </dependencies>
</dependencyManagement>
```

Add this entry to the existing `<dependencies>` in `pom.xml`. The JDBC starter includes Modulith core and event-publication support and works with this JPA application. The app sends through its own `KafkaTemplate`, so it does not need the Modulith Kafka externalizer:

```xml
<dependency>
    <groupId>org.springframework.modulith</groupId>
    <artifactId>spring-modulith-starter-jdbc</artifactId>
</dependency>
```

In `src/main/kotlin/com/example/kafka/OrderEventProducer.kt`, replace `@TransactionalEventListener` with the following annotation on **each** of `onCreated`, `onUpdated`, and `onDeleted`. Leave the method bodies unchanged:

```kotlin
@ApplicationModuleListener
```

In `src/main/resources/application.yaml`, under the existing `spring:` key, add:

```yaml
  modulith:
    events:
      jdbc:
        schema-initialization:
          enabled: true
      republish-outstanding-events-on-restart: true
```

This enables replay on application restart, but does not add Kafka-send acknowledgment or scheduled replay.

## 2: Externalized Spring Modulith

Starting from the `1-spring-modulith` setup above, add the Kafka externalizer to the existing `<dependencies>` in `pom.xml`. The JDBC starter already supplies the event API; no additional API, actuator, observability, or test dependencies are needed:

```xml
<dependency>
    <groupId>org.springframework.modulith</groupId>
    <artifactId>spring-modulith-events-kafka</artifactId>
    <scope>runtime</scope>
</dependency>
```

In `src/main/kotlin/com/example/domain/OrderEvent.kt`, replace the event declarations with data classes and a common interface:

```kotlin
sealed interface OrderEvent { val order: Order }

data class OrderCreatedEvent(override val order: Order) : OrderEvent

data class OrderUpdatedEvent(override val order: Order) : OrderEvent

data class OrderDeletedEvent(override val order: Order) : OrderEvent
```

- **Delete:** `src/main/kotlin/com/example/kafka/OrderEventProducer.kt` to avoid publishing each event twice.
- **Add:** `src/main/kotlin/com/example/kafka/ExternalizationConfiguration.kt` (package `com.example.kafka`; imports omitted):

```kotlin
@Configuration
class ExternalizationConfiguration {

    @Bean
    fun orderEventExternalization(): EventExternalizationConfiguration =
        EventExternalizationConfiguration.externalizing()
            .selectByType(OrderEvent::class.java)
            .route(OrderEvent::class.java) { event ->
                RoutingTarget.forTarget("orders").andKey(event.order.id.toString())
            }
            .mapping(OrderEvent::class.java) { event ->
                OrderKafkaEvent.newBuilder()
                    .setType(
                        when (event) {
                            is OrderCreatedEvent -> OrderKafkaEventType.CREATED
                            is OrderUpdatedEvent -> OrderKafkaEventType.UPDATED
                            is OrderDeletedEvent -> OrderKafkaEventType.DELETED
                        }
                    )
                    .setOrderId(event.order.id)
                    .setStatus(event.order.status.name)
                    .setShippingAddress(event.order.shippingAddress)
                    .setTimestamp(Instant.now())
                    .build()
            }
            .build()
}
```

- **Do not add:** `@Externalized` annotations; the configuration selects the events directly.

In `src/main/resources/application.yaml`, add the log level under `logging.level` and disable JSON under `spring.modulith.events`:

```yaml
logging:
  level:
    org.springframework.modulith.events: DEBUG

spring:
  modulith:
    events:
      kafka:
        enable-json: false
```

## 3: Spring Modulith Republish

From `2-spring-modulith-externalized`, enable scheduling on `ExampleApplication` in `src/main/kotlin/com/example/ExampleApplication.kt`:

```kotlin
@SpringBootApplication
@EnableKafka
@EnableScheduling
class ExampleApplication
```

Add `src/main/kotlin/com/example/kafka/AutoRepublisher.kt` (package `com.example.kafka`; imports omitted):

```kotlin
@Component
class AutoRepublisher(
    private val incompleteEventPublications: IncompleteEventPublications
) {

    @Scheduled(fixedDelay = 1000)
    fun republish() {
        incompleteEventPublications.resubmitIncompletePublications(ResubmissionOptions.defaults())
    }

}
```

No POM or YAML changes are needed for this step; the restart-replay setting from branch 1 remains enabled. This branch also schedules resubmission on every instance; it does **not** configure a distributed lock or per-order sequencing.

## 3.1: ShedLock republisher

Starting from `3-spring-modulith-republish`, add these two dependencies to `pom.xml`:

```xml
<dependency>
    <groupId>net.javacrumbs.shedlock</groupId>
    <artifactId>shedlock-spring</artifactId>
    <version>7.11.0</version>
</dependency>
<dependency>
    <groupId>net.javacrumbs.shedlock</groupId>
    <artifactId>shedlock-provider-jdbc-template</artifactId>
    <version>7.11.0</version>
</dependency>
```

In `src/main/kotlin/com/example/ExampleApplication.kt`, add the lock annotation and JDBC lock provider to the existing application class:

```kotlin
@SpringBootApplication
@EnableKafka
@EnableScheduling
@EnableSchedulerLock(defaultLockAtMostFor = "PT60S")
class ExampleApplication {

    @Bean
    fun lockProvider(jdbcTemplate: JdbcTemplate): LockProvider {
        return JdbcTemplateLockProvider(jdbcTemplate)
    }
}
```

In `src/main/kotlin/com/example/kafka/AutoRepublisher.kt`, lock the scheduled job:

```kotlin
@Scheduled(fixedDelay = 1000)
@SchedulerLock(name = "republish")
fun republish() {
    incompleteEventPublications.resubmitIncompletePublications(ResubmissionOptions.defaults())
}
```

Add `src/main/resources/db/migration/V2__shedlock.sql`:

```sql
CREATE TABLE shedlock
(
    name       VARCHAR(64)  NOT NULL PRIMARY KEY,
    lock_until TIMESTAMP(3) NOT NULL,
    locked_at  TIMESTAMP(3) NOT NULL,
    locked_by  VARCHAR(255) NOT NULL
);
```

- **Remove:** `spring.modulith.events.republish-outstanding-events-on-restart` from `application.yaml` so replay uses the scheduled job.
- **Keep:** The existing Compose datasource connection; do not add credentials to the YAML.

ShedLock coordinates the scheduled republisher across instances, but it does not order live externalization by order ID. The 60-second lease must exceed the job's runtime to avoid overlapping executions.

## 4: Namastack Outbox

Starting from `3.1-spring-modulith-republish-shedlock`, update `pom.xml`:

- **Keep:** The Spring Modulith BOM and JDBC starter. Remove the `spring-modulith-events-kafka` transport and both ShedLock dependencies.
- **Add:** The `namastack.version` property under `<properties>`, then the Modulith Namastack starter and Namastack API under `<dependencies>`. The starter brings Namastack's JDBC starter at version 1.7.3; its transitive API dependency is runtime-only, so the custom handler needs the API on the compile classpath:

```xml
<namastack.version>1.7.3</namastack.version>
```

```xml
<dependency>
    <groupId>org.springframework.modulith</groupId>
    <artifactId>spring-modulith-starter-namastack</artifactId>
</dependency>
<dependency>
    <groupId>io.namastack</groupId>
    <artifactId>namastack-outbox-api</artifactId>
    <version>${namastack.version}</version>
</dependency>
```

- **Keep:** Modulith's JDBC schema initialization and event log level.
- **Add:** `spring.modulith.events.externalization.mode: outbox` in `application.yaml` to enable outbox externalization.
- **Change:** The Kafka producer's value serializer to `ByteArraySerializer`; leave the schema registry URL for the transaction-time Avro serializer.
- **Add:** Namastack retry settings (the relay's default three retries are too few for the outage demo):

```yaml
spring:
  kafka:
    producer:
      value-serializer: org.apache.kafka.common.serialization.ByteArraySerializer
  modulith:
    events:
      externalization:
        mode: outbox

namastack:
  outbox:
    retry:
      max-retries: 1000
      exponential:
        max-delay: 1m
```

- **Delete:** `AutoRepublisher.kt`; Namastack replaces the scheduled Modulith replay.
- **Remove:** `@EnableScheduling`, `@EnableSchedulerLock`, and the `lockProvider` bean from `ExampleApplication`.
- **Keep:** `V2__shedlock.sql` for Flyway validation on databases already migrated on branch 3.1.
- **Keep:** `OrderService` publishing `OrderEvent` through `ApplicationEventPublisher` in its existing transaction. Do not restore `OrderEventProducer`.

Replace the mapping in `ExternalizationConfiguration.kt` with one that retains the order-ID outbox key and maps events to the message stored by Namastack:

```kotlin
@Bean
fun orderEventExternalization(environment: Environment): EventExternalizationConfiguration =
    EventExternalizationConfiguration.externalizing()
        .selectByType(OrderEvent::class.java)
        .route(OrderEvent::class.java) { event ->
            RoutingTarget.forTarget("orders").andKey(event.order.id.toString())
        }
        .mapping(
            OrderEvent::class.java,
            OrderKafkaEventMapper(environment.getRequiredProperty("spring.kafka.properties.schema.registry.url"))::map,
        )
        .build()
```

Add `src/main/kotlin/com/example/kafka/KafkaOutboxMessage.kt` (package `com.example.kafka`; imports omitted):

```kotlin
data class KafkaOutboxMessage(
    val topicName: String,
    val event: ByteArray,
)
```

Add `src/main/kotlin/com/example/kafka/OrderKafkaEventMapper.kt` (imports omitted):

```kotlin
class OrderKafkaEventMapper(
    schemaRegistryUrl: String,
) {
    private val serializer = KafkaAvroSerializer().apply {
        configure(mapOf("schema.registry.url" to schemaRegistryUrl), false)
    }

    fun map(event: OrderEvent): KafkaOutboxMessage {
        val record = OrderKafkaEvent.newBuilder()
            .setType(
                when (event) {
                    is OrderCreatedEvent -> OrderKafkaEventType.CREATED
                    is OrderUpdatedEvent -> OrderKafkaEventType.UPDATED
                    is OrderDeletedEvent -> OrderKafkaEventType.DELETED
                }
            )
            .setOrderId(event.order.id)
            .setStatus(event.order.status.name)
            .setShippingAddress(event.order.shippingAddress)
            .setTimestamp(Instant.now())
            .build()

        val topic = "orders"
        val bytes = serializer.serialize(topic, record)
        return KafkaOutboxMessage(topic, bytes)
    }
}
```

Add `src/main/kotlin/com/example/kafka/KafkaOutboxHandler.kt` (imports omitted). Waiting for the send result ensures failed sends remain retryable:

```kotlin
@Component
class KafkaOutboxHandler(
    private val kafkaTemplate: KafkaTemplate<String, ByteArray>,
) {
    @OutboxHandler
    fun publish(message: KafkaOutboxMessage, metadata: OutboxRecordMetadata) {
        kafkaTemplate.send(message.topicName, metadata.key, message.event).get()
    }
}
```

The Modulith starter schedules only selected events in Namastack's JDBC outbox within the order transaction; the custom handler is the sole Kafka delivery path. Do not add `spring-modulith-events-kafka`, which registers another outbox handler and cannot route the mapped message. This step deliberately serializes through Schema Registry *inside* the order transaction; a fresh app cannot save a new order while the registry is unavailable. Cached schema IDs can mask this failure. Retries are capped at 1000 with a one-minute backoff cap, not unlimited.

## 5: Embedded Schema

Starting from the starter-based branch 4, keep the outbox topic, order-ID key, retry settings and `V2__shedlock.sql`. No dependency changes are needed.

- **Change:** The `ExternalizationConfiguration` bean method to take no `Environment` parameter, and replace its mapping with `OrderKafkaEventMapper()::map`. Keep its event selection and order-ID routing:

```kotlin
fun orderEventExternalization(): EventExternalizationConfiguration =
```

```kotlin
.mapping(OrderEvent::class.java, OrderKafkaEventMapper()::map)
```

- **Remove:** The `KafkaAvroSerializer` field and registry URL constructor parameter from `OrderKafkaEventMapper`; its class header becomes:

```kotlin
class OrderKafkaEventMapper {
```

- **Replace:** Its `serializer.serialize(...)` and return statement after building the same `OrderKafkaEvent`:

```kotlin
return KafkaOutboxMessage.of(record, topic)
```

Replace `src/main/kotlin/com/example/kafka/KafkaOutboxMessage.kt` with this payload (package `com.example.kafka`; imports omitted):

```kotlin
class KafkaOutboxMessage(
    val topicName: String,
    val event: ByteArray,
    val schema: String,
) {
    fun decode(): GenericRecord {
        val decoder = DecoderFactory.get().binaryDecoder(event, null)
        val record = GenericDatumReader<GenericRecord>(Schema.Parser().parse(schema)).read(null, decoder)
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
```

Replace `src/main/kotlin/com/example/kafka/KafkaOutboxHandler.kt` with the handler and producer configuration below (imports omitted). The Avro template serializes decoded records during delivery:

```kotlin
@Component
class KafkaOutboxHandler(
    @Qualifier("avroKafkaTemplate") private val kafkaTemplate: KafkaTemplate<String, GenericRecord>,
) {
    @OutboxHandler
    fun publish(message: KafkaOutboxMessage, metadata: OutboxRecordMetadata) {
        kafkaTemplate.send(message.topicName, metadata.key, message.decode()).get()
    }
}

@Configuration
class OutboxKafkaConfiguration {
    @Bean
    fun avroKafkaTemplate(kafkaProperties: KafkaProperties): KafkaTemplate<String, GenericRecord> =
        KafkaTemplate(DefaultKafkaProducerFactory(kafkaProperties.buildProducerProperties()))
}
```

In `application.yaml`, change the producer serializer back to Confluent Avro:

```yaml
spring:
  kafka:
    producer:
      value-serializer: io.confluent.kafka.serializers.KafkaAvroSerializer
```

The order transaction now stores plain Avro bytes and the schema without calling Schema Registry. The handler resolves the schema ID at delivery, so Kafka still receives Confluent wire-format Avro.

This simple demo assumes no pending branch-4 records when switching to branch 5. In production, a temporary legacy handler or migration may be needed until those records have been delivered. Retry is capped at 1000 attempts with a one-minute backoff cap; exceptionally long outages still require inspection.
