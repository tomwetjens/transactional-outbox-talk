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

Delete `src/main/kotlin/com/example/kafka/OrderEventProducer.kt` so the custom listener does not publish the same event a second time. Add `src/main/kotlin/com/example/kafka/ExternalizationConfiguration.kt` (package `com.example.kafka`; imports omitted):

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

The configuration selects the events directly; no `@Externalized` annotations are needed. In `src/main/resources/application.yaml`, add the log level under `logging.level` and disable JSON under `spring.modulith.events`:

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

Remove `spring.modulith.events.republish-outstanding-events-on-restart` from `application.yaml` so replay uses the scheduled job. The existing Compose setup supplies the datasource connection; do not add credentials to the YAML. ShedLock coordinates the scheduled republisher across instances, but it does not order live externalization by order ID. The 60-second lease must exceed the job's runtime to avoid overlapping executions.

## 4: Namastack Outbox

Starting from `3.1-spring-modulith-republish-shedlock`, keep the JDBC starter and the runtime Kafka externalizer in `pom.xml`, remove both ShedLock dependencies, and add the Namastack starter. The JDBC starter also supplies Modulith's event-publication registry; removing it causes startup to fail with a missing `EventPublicationRegistry`:

```xml
<dependency>
    <groupId>org.springframework.modulith</groupId>
    <artifactId>spring-modulith-starter-namastack</artifactId>
</dependency>
```

In `src/main/resources/application.yaml`, keep the existing JDBC settings and add the outbox mode under `spring.modulith.events`:

```yaml
      externalization:
        mode: outbox
```

Delete `src/main/kotlin/com/example/kafka/AutoRepublisher.kt` and remove `@EnableScheduling`, `@EnableSchedulerLock`, and the `lockProvider` bean from `ExampleApplication`; Namastack handles outbox processing and retries. Keep `V2__shedlock.sql` so databases migrated on branch 3.1 continue to pass Flyway validation. Keep the `OrderEvent` declarations, `ExternalizationConfiguration` bean, Kafka topic/key routing, Avro mapping, and `spring.modulith.events.kafka.enable-json: false` from branch 2. Do **not** restore `OrderEventProducer` or add `@Externalized` annotations: the configuration already selects all three events and publishes through one path.

## Next: Embedded Schema
