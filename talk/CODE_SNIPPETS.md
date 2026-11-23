1. Dual write

@TransactionalEventListener(phase = TransactionPhase.BEFORE_COMMIT)

2. Spring Modulith

@ApplicationModuleListener

@Externalized("orders:#{order.id}")

we need mapping to Avro:
ExternalizationConfiguration

3. Namastack Outbox

<dependency>
  <groupId>org.springframework.modulith</groupId>
  <artifactId>spring-modulith-starter-namastack</artifactId>
</dependency>

switch the spring.modulith.events.externalization.mode property to outbox.

supports multi instance out of the box - horizontal scaling
ordering per key
automatic resubmissions and retry
highly configurable: polling strategy, retry mechanism,


4. Embedded Schema

