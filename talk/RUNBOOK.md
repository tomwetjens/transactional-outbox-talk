# Transactional Outbox — Presentation Runbook

Franke plays the curious colleague: ask what could go wrong, suggest fixes, and sometimes repeat Tom's answer in simpler words. Tom plays the engineer building the order application. Keep the conversation natural; the lines below are cues, not words you must read exactly. The full narrative is in [STORY.md](STORY.md).

## Before the Talk

- Open [the animated slide deck](outbox-evolution.html) from `main`. Its scenes are linked below. Use **Right Arrow** to play the next animation beat, then to move to the next scene. **Left Arrow** goes back; **R** replays a scene. Stop on the scene title before speaking.
- Keep the slide deck available while showing demo branches. The demo branches do **not** contain the current slide deck or its images. Use a separate, stable copy for the slides rather than switching that checkout during the talk.
- Start PostgreSQL, Kafka, Schema Registry and AKHQ with `docker compose up -d`. Start the application with `./mvnw spring-boot:run` on the branch for that demo. Restart the application after changing branches. Use [example.http](../example.http) for the create and two address updates. The POST response has a `Location` header; the HTTP file stores it as `{{order}}` for the PUT requests.
- Use AKHQ at `http://localhost:9098` to inspect Kafka. To check the saved order, use `docker compose exec -T postgres psql -U myuser -d mydatabase -c 'SELECT id, shipping_address FROM orders;'`. Stop and start Kafka with `docker compose stop kafka` and `docker compose start kafka`. Use `docker compose stop schema-registry` and `docker compose start schema-registry` for the registry beats **only after** that live demo is ready. Make a fresh order for each run so old events do not confuse the audience.

**Production versus demo:** Our AMPS services already use the full schema-driven outbox flow. They map events and encode Avro binary inside the business transaction, save the bytes and schema with the outbox item, and send from an outbox handler that waits for Kafka's acknowledgment. The limitations below apply to **this talk's order demo**, not to the production implementation.

**Demo readiness:** `main` shows the basic application, `origin/1-spring-modulith` adds persistent event publications, and `origin/4-namastack` has the Spring Modulith Namastack starter and `mode: outbox`. The later branches also include `@Externalized` events. But this demo repository does not yet have a controlled database-commit failure, a two-instance ordering test, the proposed restart/scheduled replay code, or the schema-driven Avro outbox flow used in AMPS. There is no DELETE endpoint to demo. In `origin/2-spring-modulith-externalized` and later, `ExternalizationConfiguration` has its `@Bean` commented out; the `@Externalized` events target `orders_ext`, while the custom listener sends to `orders`. Also, that listener calls the asynchronous `KafkaTemplate.send()` without waiting for Kafka's acknowledgment. **Do not present a retry, an ordered Kafka trace, or a Schema Registry outage as a proven live result of the order demo until these gaps are fixed and rehearsed.** Use the animations for those beats.

## 1. Meet the Speakers and the Problem

**Slide:** [Opening cover — #1](outbox-evolution.html#1). **Demo:** None.

**Franke:** "Today we're going to talk about the transactional outbox. I'm Franke. I started in QA, then moved into software engineering. These days I work with Kotlin at EDSN, and I'm also interested in AI agents. Tom, would you introduce yourself?"

**Tom:** "I'm Tom. I've worked in software development and architecture for more than fifteen years, mostly with Java, Spring and cloud systems. Franke and I both work at EDSN."

**Franke:** "EDSN is the beating heart of data and IT in the Dutch energy market. Our team works on grid congestion. Last year, a long Kafka outage caused real trouble for our services. Tom, you built a small order application to show what happened. How does it work?"

**Tom:** "A customer places an order. We save it in our database and tell other services about it through Kafka. They can then send an invoice or prepare a shipment. The customer can also update or delete an order."

## 2. Everything Works — Until It Does Not

**Slide:** [Dual write — #2](outbox-evolution.html#2). **Demo:** On `main`, show `OrderService.placeOrder()`, `OrderEventProducer.onCreated()` and `OrderController`. Run the POST in `example.http`; show the order in PostgreSQL and the event in AKHQ on topic `orders`.

**Franke:** "So we save the order and send an event. Nice and simple. What happens if Kafka goes down?"

**Slide:** [Dual write, Kafka down — #3](outbox-evolution.html#3). **Demo:** Stop Kafka, then create another order. Show that the database write can succeed while no event reaches Kafka. Do not promise a particular HTTP status until rehearsed: the producer can also fail while the request is finishing.

**Tom:** "The database and Kafka are two systems. The database can save the order, but the Kafka send can fail. The other services never hear about that order."

**Franke:** "Let me check that I understand. The customer has an order, but invoicing does not know it exists. What if we send to Kafka *before* we commit the database transaction?"

## 3. The Ghost Order

**Slide:** [Dual write, commit fails — #4](outbox-evolution.html#4). **Code cue:** Show the `BEFORE_COMMIT` listener idea in `CODE_SNIPPETS.md`. **Live demo:** Illustration only; there is no controlled commit-failure path in this repository yet.

**Tom:** "Then we can get the opposite problem. Kafka receives the event, but the database commit fails. Invoicing sees an order that is not in the database. That is a ghost order."

**Franke:** "So changing the order of the two writes only changes *which* failure we get. We need the order and the event to be saved together."

**Tom:** "Exactly. That is the dual-write problem."

## 4. Keep the Event Safe in the Database

**Slide:** [Spring Modulith outbox, Kafka outage — #5](outbox-evolution.html#5). **Code cue:** On `origin/1-spring-modulith`, show the Spring Modulith JDBC starter, `@ApplicationModuleListener` in `OrderEventProducer`, and the `event_publication` table. With Kafka stopped, create an order and inspect the saved publication. The slide illustrates eventual delivery when Kafka returns; the current listener must wait for the Kafka send result before that retry claim can be shown reliably live.

**Franke:** "What if we save the event in the same database transaction as the order?"

**Tom:** "That is the outbox idea. Either both are saved, or neither is saved. A separate relay sends the saved event to Kafka. If Kafka is down, the event stays in the database for a later attempt."

**Franke:** "So the event can arrive late, but it does not have to disappear. That solves our first problem. Are we done?"

## 5. The Address Changes Arrive in the Wrong Order

**Slide:** [Kafka recovers, ordering breaks — #6](outbox-evolution.html#6). **Code cue:** Use the POST and both PUT requests in `example.http`: Main Street 1, Side Street 2, Quay Street 3. Show that `OrderService.updateShippingAddress()` saves each update and publishes an event. Use the slide to show an older update arriving last; there is no two-instance failure harness for a live replay.

**Tom:** "Not yet. During an outage, a customer may change the shipping address twice. If two application instances send pending events at the same time, a slow or failed event can be overtaken by a newer one."

**Franke:** "Let me see if I understand. Side Street 2 was saved first, but its event arrives after Quay Street 3. So the consumer may use the old address. Why did the events change places?"

**Tom:** "The two instances pick up different outbox records. The first send is delayed or fails, but nothing stops the second send. A retry of the first event can then arrive last."

**Franke:** "Could we have just one relay send every event, one at a time?"

**Tom:** "Yes, but then one slow order delays every other order. We only need to keep changes to the *same* order in sequence."

**Franke:** "So we give the outbox the order ID as a key? Then it can finish the first event for that order before it starts the next one, while other orders continue."

**Tom:** "Exactly. The relay has to enforce that order before the events reach Kafka."

**Franke:** "But isn't that what the Kafka key already does?"

**Tom:** "Not quite. The Kafka key puts events for one order in the same partition. Kafka keeps the order in which they *arrive*, even if that is the wrong order. We need the outbox to send them in sequence first. Then we use the same order ID as the Kafka key."

**Franke:** "What about timestamps? Could every consumer ignore old updates?"

**Tom:** "It could, but every consumer would need to do that correctly. We prefer to keep the events in order at the producer."

**Franke:** "But doesn't Spring Modulith have an option to send events one at a time?"

**Tom:** "Yes. `serialize-externalization` does that for its built-in externalizer within one instance. It does not coordinate several instances, and it does not control our custom `KafkaTemplate` listener. We need that per-order rule to work across instances."

**Franke:** "Could we use a distributed lock, so only one instance publishes at a time?"

**Tom:** "We could, if all sends go through that publisher and it waits for Kafka to confirm each one. But then an event for one slow order delays every other order. To run different orders in parallel, we would need to build more coordination ourselves. Instead, we can use Namastack Outbox through Spring Modulith."

## 6. Keep Order per Key

**Slide:** [Namastack Outbox — #7](outbox-evolution.html#7). **Code cue:** On `origin/4-namastack`, show `spring-modulith-starter-namastack` in `pom.xml`, `spring.modulith.events.externalization.mode: outbox` in `application.yaml`, and the `@Externalized("orders_ext::#{order.id}")` routing in `OrderEvent.kt`. Point out that this is **Spring Modulith's integration with Namastack**, not a replacement for Spring Modulith. The animation shows an intermediate design that still uses Schema Registry inside the transaction; the production fix comes in scenes #9–10. The order demo only shows the starter and routing; a live Kafka trace needs its remaining wiring finished first.

**Franke:** "Namastack Outbox? How does that keep the order without making every order wait?"

**Tom:** "We give each outbox item the order ID as its key. Namastack waits for one event for that order to finish before it sends the next, even when we run several instances. Meanwhile, it can send events for other orders."

**Franke:** "Right. We do not need one big line for *all* orders. We need a small line for *each* order. And we can use this through Spring Modulith."

**Tom:** "Exactly. We schedule an outbox item with the order ID as its key, in the same transaction as the order change. The handler sends it later. In this version of our journey, we serialize the event with Schema Registry while saving the order. That leads to the next problem."

## 7. A New Point of Failure: Schema Registry

**Slide:** [Schema Registry down — #8](outbox-evolution.html#8). **Code cue:** Show `src/main/avro/OrderKafkaEvent.avsc` and the `KafkaAvroSerializer` setting in `application.yaml`. The slide shows the **earlier approach**: calling the registry-dependent serializer inside the transaction. **Live demo:** Illustration only; this order demo does not implement that version, and our production services no longer work this way.

**Franke:** "That sounds safe. But what if Schema Registry is down when we create the Avro bytes?"

**Tom:** "That is what happened with an earlier approach. If we use `KafkaAvroSerializer` inside the business transaction, it may need a schema ID from Schema Registry. When the registry is down, saving the order fails. We avoid a ghost order, but customers still cannot place orders."

**Franke:** "Let me repeat that: Kafka can be down and the outbox helps us. But now Schema Registry can stop the *whole order*. Could we save the schema instead of asking the registry at that moment?"

## 8. Save the Schema, Send Later

**Slide:** [Embedded schema, registry down — #9](outbox-evolution.html#9). **Demo:** Use the slide to explain the flow already used in AMPS. There is no matching branch in this order demo yet.

**Tom:** "Yes. That is what our services do now. We map the domain event to an Avro record inside the business transaction. We encode it as plain Avro binary and save the bytes, the record's schema and the topic in the outbox. We also save the key, such as the order ID. This step does not contact Schema Registry, so the order can still be saved when the registry is down."

**Franke:** "So the business work continues. The event waits, but we have everything we need to send it later."

**Slide:** [Registry back, events flow in order — #10](outbox-evolution.html#10). **Demo:** Animate the registry returning and the handler sending all three events. The order demo needs the schema-driven outbox flow before this can be shown live; the production AMPS services already have it.

**Tom:** "The handler decodes the saved bytes using the saved schema. It gives the Avro record to `KafkaTemplate` and waits for Kafka to confirm the send. The Kafka serializer uses Schema Registry at this point, not during the business transaction. If the registry is still down, the outbox can retry. When it is back, consumers receive the usual Kafka message. They do not need to change."

## 9. Takeaways and Questions

**Slide:** [Thank you — #11](outbox-evolution.html#11). **Demo:** Point to the GitHub link on the slide.

**Franke:** "So we solved one problem at a time: do not lose events, keep them in order per order ID, and do not let Schema Registry stop new orders."

**Tom:** "That is our journey with the transactional outbox."

**Franke:** "Thank you for listening. The code is on GitHub, and we are happy to answer your questions."
