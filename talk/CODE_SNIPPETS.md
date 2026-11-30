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

Starting from `3.1-spring-modulith-republish-shedlock`, remove the Spring Modulith and ShedLock dependencies, including the Modulith BOM, and add the JDBC outbox starter:

```xml
<dependency>
    <groupId>io.namastack</groupId>
    <artifactId>namastack-outbox-starter-jdbc</artifactId>
    <version>1.7.3</version>
</dependency>
```

Remove `spring.modulith.events` from `application.yaml` and configure the Kafka producer's value serializer as `org.apache.kafka.common.serialization.ByteArraySerializer`. Namastack initializes its JDBC outbox tables on startup.

In `OrderService`, replace `ApplicationEventPublisher.publishEvent` with `OrderOutboxPublisher.publish`, inside the existing `@Transactional` methods. The publisher maps the domain event to `OrderKafkaEvent`, serializes it using `KafkaAvroSerializer` with `spring.kafka.properties.schema.registry.url`, then calls `Outbox.schedule(KafkaOutboxMessage("orders", bytes), orderId)`. Its `@OutboxHandler` sends the stored bytes using `KafkaTemplate<String, ByteArray>` and waits for acknowledgment. Keep `V2__shedlock.sql` for databases that have already migrated. Remove the old externalization configuration and republisher so there is exactly one delivery path.

This is deliberately registry-dependent: the serializer needs a schema ID *inside* the order transaction. With a fresh app instance and an unreachable registry, a new order fails and neither the order nor an outbox record is committed. A previously cached schema ID can mask the failure.

## 5: Embedded Schema

On `5-embedded-schema`, the order transaction still maps `OrderKafkaEvent`, but stores plain Avro bytes and the record's schema in `KafkaOutboxMessage`. The handler decodes using that saved schema, passes the record to `KafkaTemplate` with `KafkaAvroSerializer`, and waits for acknowledgment. Schema Registry is only needed during delivery; Kafka still receives Confluent wire-format Avro.
