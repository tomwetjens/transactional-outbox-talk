# Transactional Outbox — Pair-Programming Runbook

Start with the unmodified order application on `main`. Tom drives the editor. Franke asks questions, suggests changes, and checks that he understood the answer. Use the lines below as prompts, not as a script to read word for word. [STORY.md](STORY.md) is the longer narrative.

**Slides:** Open [outbox-evolution.html](outbox-evolution.html) separately from the editor. Each scene is linked below. Right Arrow plays the next animation beat, then advances to the next scene; R replays. Keep the deck open while editing the same `main` checkout. The other demo branches are useful references, not steps to switch between on stage.

**Setup:** Run `docker compose up -d` and `./mvnw spring-boot:run`. Keep [example.http](../example.http), AKHQ (`http://localhost:9098`), and a PostgreSQL console open. The POST in `example.http` saves its `Location` header as `{{order}}`; run the two PUTs against that order. Use `docker compose exec -T postgres psql -U myuser -d mydatabase -c 'SELECT id, shipping_address FROM orders;'` to inspect orders. Stop/start Kafka with `docker compose stop kafka` / `docker compose start kafka`; use the equivalent commands for `schema-registry` when needed. Restart the app after editing dependencies or configuration. Create a fresh order for each demonstration.

**Prepare the edits before presenting.** The baseline and Kafka outage scenes work on `main` today. The outbox, controlled rollback, retry job, and schema-driven handler below are **code to add**, not existing features of this talk repository. Rehearse each checkpoint before calling it a live demo; otherwise use the linked animation. There is no DELETE endpoint or invoicing consumer in this app: invoicing is shown on the slides, while the live HTTP demo covers create and address updates. Our production services already implement the final schema-driven outbox flow.

## 1. Start with a working order

**Slide:** [Opening — #1](outbox-evolution.html#1), then [Dual write — #2](outbox-evolution.html#2).

**Franke:** "I'm Franke, and this is Tom. We both work at EDSN, where our team helps solve grid congestion. After a long Kafka outage, we started asking how reliable our events really are. Tom, show me your order app."

**Tom:** "A customer places an order. `OrderService` saves it, then publishes `OrderCreatedEvent`. `OrderEventProducer` turns that into an Avro event for Kafka."

**Code/demo:** No edits. Show `OrderController`, `OrderService.placeOrder()` and the `@TransactionalEventListener` in `OrderEventProducer`. POST an order; show its database row and the event on the `orders` topic in AKHQ.

**Franke:** "So the database has the order and Kafka tells other services about it. What if Kafka is down?"

## 2. Break the second write

**Slide:** [Dual write, Kafka down — #3](outbox-evolution.html#3).

**Code/demo:** No edits. Stop Kafka and POST a new order. Show its row in PostgreSQL and the absence of a new Kafka event. Do not promise HTTP 200: even though the transaction has committed, the asynchronous `KafkaTemplate.send()` can fail immediately while the request is finishing.

**Tom:** "The order and Kafka event are two separate writes. The order can commit even when the Kafka send fails. There is no saved event to retry."

**Franke:** "So an invoice service could miss an order. What if we send to Kafka *before* committing the order?"

## 3. Try sending first

**Slide:** [Dual write, commit fails — #4](outbox-evolution.html#4).

**Code to add (temporary demo edit):** Change the listener to `BEFORE_COMMIT`, wait for `KafkaTemplate.send()` to complete, then deliberately fail the transaction *after* Kafka confirms the send. Keep the forced failure behind a demo-only switch and remove it after this scene. This demonstrates a rollback after publication; it is **not** a simulated database commit failure.

**Code/demo:** Restart Kafka. Trigger the forced failure and show the Kafka event but no committed order. If the demo switch is not ready, show the slide instead.

**Tom:** "Now Kafka knows the order, but the database rolled back. We have a ghost order."

**Franke:** "Right. Changing the order of the writes just changes which system is wrong. Can we save the event *with* the order?"

## 4. Save an event for later

**Slide:** [Spring Modulith outbox, Kafka outage — #5](outbox-evolution.html#5).

**Code to add:** Remove the temporary failure. Add Spring Modulith's core and JDBC event-publication starters in `pom.xml`. Change the producer to `@ApplicationModuleListener` and wait for the Kafka send result; a failed send must leave a failed publication, not look like success. Keep `OrderService` publishing inside its existing `@Transactional` method. Add a scheduled resubmission of failed publications with Spring Modulith's `FailedEventPublications` and `ResubmissionOptions` so recovery does not require restarting the app. Use the `origin/1-spring-modulith` branch for the dependency/listener example, but add acknowledgment and replay before demonstrating retries.

**Franke:** "Can we put the order and the event in one database transaction?"

**Tom:** "Yes. Spring Modulith stores a publication with the order. The listener sends it later. If Kafka is down, a failed publication can be retried."

**Code/demo:** Stop Kafka, POST an order, and inspect both `orders` and the event-publication table. Start Kafka; show the scheduled replay sending the event and the publication reaching its completed state. This is a *planned* live demo until the edits above are in place.

**Franke:** "So the order can exist without Kafka being up, and the event can arrive later. Are we done?"

## 5. Find the ordering problem

**Slide:** [Kafka recovers, ordering breaks — #6](outbox-evolution.html#6).

**Code/demo:** Show `updateShippingAddress()` and the three requests in `example.http`: Main St 1, Side St 2, Quay St 3. Use the animation for an old update arriving last. Two PUTs alone do **not** prove a race; a live version needs two instances and a controlled delay or failure on the first update's send.

**Tom:** "Not yet. Two instances can pick up events for the same order at the same time. If Side St 2 is delayed but Quay St 3 succeeds, a retry of Side St 2 can arrive last."

**Franke:** "Wait. Side St 2 was saved first, but its event arrives last because another instance sent Quay St 3 while the first one was waiting. So the consumer may use the old address."

**Tom:** "Exactly. The outbox kept both events safe, but our publishers did not coordinate those sends."

**Franke:** "Looking at `OrderEventProducer`, we're already using the order ID as the Kafka key. Why didn't that help?"

**Tom:** "The key puts both events in the same partition. Kafka keeps their *arrival* order, not the order of our database changes. We have to keep them in sequence *before* Kafka."

**Franke:** "Could every consumer use timestamps to ignore old events?"

**Tom:** "Only if every consumer gets that right. We would rather solve it once when we publish."

**Franke:** "Do we have to send *all* orders one at a time?"

**Tom:** "No. Only events for the same order need that order. We want different orders to keep moving."

**Franke:** "But doesn't Spring Modulith have an option to send events one at a time?"

**Tom:** "Its `serialize-externalization` option applies to its built-in externalizer within one instance. It does not coordinate instances or our custom `KafkaTemplate` listener."

**Franke:** "Could we use a distributed lock and let one instance publish everything?"

**Tom:** "Yes, if all sends go through it and it waits for Kafka's acknowledgment. But one slow order would hold up unrelated orders. We need ordering only *per order ID*. Namastack Outbox can coordinate that across instances."

## 6. Keep one order in sequence

**Slide:** [Namastack Outbox — #7](outbox-evolution.html#7).

**Franke:** "How can we keep Side St 2 before Quay St 3 without making every other order wait?"

**Tom:** "We schedule both events with the same outbox key: their order ID. Namastack finishes one event for that key before processing the next. Other keys can move in parallel."

**Code to add:** Replace the Spring Modulith publication listener and replay job with **one** Namastack path; do not leave both publishing to Kafka. Add the Namastack JDBC starter. While saving an order or address update, map the event to `OrderKafkaEvent` and call `Outbox.schedule` in the same transaction, using the order ID as key. Add an `@OutboxHandler` that sends to Kafka with that same key and waits for the send result. This uses Namastack's direct API, like our production services; Spring Modulith also offers a Namastack integration, but this path lets us control exactly which bytes are saved.

**Code/demo:** Create and update one order; inspect outbox records and Kafka events. Use the slide to explain the cross-instance ordering guarantee unless a two-instance test has been rehearsed. For this intermediate step, prepare Kafka-format Avro bytes using the registry-dependent serializer *inside* the transaction; the handler sends those already-serialized bytes with a producer configured with `ByteArraySerializer`. This intentionally exposes our next problem.

**Franke:** "So the outbox key tells the relay what must stay in order; the same Kafka key keeps those events in one partition. But we now prepare the bytes while saving the order. What does that depend on?"

## 7. Break Schema Registry

**Slide:** [Schema Registry down — #8](outbox-evolution.html#8).

**Tom:** "Our `KafkaAvroSerializer` may need a schema ID from Schema Registry. In this version it runs inside the order transaction."

**Franke:** "What happens if Schema Registry is down? Don't tell me customers cannot place orders again."

**Code/demo:** Stop Schema Registry and POST a fresh order. Show the failed request and the missing order and outbox record. The serializer may cache schema IDs; restart the app to clear the cache before this demo, or use a new schema. If this intermediate serializer is not implemented, use the slide rather than claiming the demo proves it.

**Tom:** "That is exactly what happens. We fixed the two writes and the ordering, but made Schema Registry a dependency of placing an order."

**Franke:** "Let me repeat that. Kafka is no longer needed to *save* an order, but Schema Registry still is. We already have the Avro schema at compile time. Could we save it with the event?"

## 8. Move the registry call out of the transaction

**Slide:** [Embedded schema, registry down — #9](outbox-evolution.html#9), then [Registry back, events flow in order — #10](outbox-evolution.html#10).

**Tom:** "Yes. This is what our services do now. We map the domain event and encode it as plain Avro binary in the transaction. We save the bytes, schema and topic in the outbox, with the order ID as key. No registry call happens while saving the order."

**Code to add:** Replace the transaction-time `KafkaAvroSerializer` call with a small `KafkaOutboxMessage` containing the topic, plain Avro bytes and the schema from the generated record. Keep `Outbox.schedule` in the order transaction. In `@OutboxHandler`, decode the bytes with the saved schema, pass the record to `KafkaTemplate` configured with `KafkaAvroSerializer`, and wait for the send result. The handler now uses Schema Registry and retries if it is unavailable. Do not send plain binary bytes directly to consumers expecting Confluent's wire format.

**Code/demo:** With a fresh app instance, stop Schema Registry. POST an order and run both address updates. Show the committed order and pending outbox items, then restart the registry and show the three events arriving in order. The order demo needs this implementation before these can be live results; otherwise use the animations.

**Franke:** "So customers can keep changing orders. The events wait, and only the delivery step needs Schema Registry. And consumers see the same Kafka format as before."

**Tom:** "Exactly. The schema is stored in the outbox, not sent in every Kafka message. The serializer resolves its ID when we finally publish."

## 9. Finish together

**Slide:** [Thank you — #11](outbox-evolution.html#11). Point to the GitHub link.

**Franke:** "We started with two writes. Then we made events safe, kept them in order per order, and moved Schema Registry out of the business transaction."

**Tom:** "Events may still be delivered more than once, so consumers should handle duplicates. But an outage no longer has to mean a lost order event."

**Franke:** "Thank you for listening. What would you like to ask?"
