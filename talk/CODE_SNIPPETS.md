1. Dual write

@TransactionalEventListener(phase = TransactionPhase.BEFORE_COMMIT)

2. Spring Modulith

@ApplicationModuleListener

@Externalized("orders:#{order.id}")

we need mapping to Avro:
ExternalizationConfiguration

republish-outstanding-events-on-restart: true

3. Namastack Outbox

4. Embedded Schema