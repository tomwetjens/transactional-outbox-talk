1. Dual write

@TransactionalEventListener(phase = TransactionPhase.BEFORE_COMMIT)

2. Spring Modulith

@ApplicationModuleListener

@Externalized("orders:#{order.id}")

we need mapping to Avro:
ExternalizationConfiguration

IncompleteEventPublications

ORDER BY PUBLICATION_DATE ASC

republish-outstanding-events-on-restart: true
multi instance -> optimistic locking, but do not coordinate relative events between each other


solution:
resubmitIncompletePublications single instance
e.g. using Shedlock
con: performance, throughput

this gives a correct working solution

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

