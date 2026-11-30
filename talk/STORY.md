# The Transactional Outbox

## Who We Are

Today we're going to talk about the transactional outbox. But first, let us introduce ourselves. My name is Franke Telgenhof. I started in IT as a QA engineer. Soon I began to build testing tools. Then I became interested in building software for large companies. I've worked as a software engineer for over eight years. I've used Scala, Java and Spring Boot. I've also built a serverless AWS platform for a mobile app. Today I work at EDSN as a software and DevOps engineer. We write Kotlin, and I also use AI agents in my work.

Tom Wetjens and I both work at EDSN. Tom has worked as a developer and architect for more than fifteen years. He knows Java, Spring, cloud systems and software design.

EDSN is the beating heart of data and IT in the Dutch energy market. Several companies run the electricity grid in the Netherlands. EDSN helps them build software together. Our team works on grid congestion. This happens when too much electricity needs to move through part of the grid. It is a big problem in the Netherlands today.

## Why We Needed an Outbox

So, the transactional outbox: what is it, and why did we need it? Last year, we experienced a major Kafka outage. Many of our services were unavailable for a long time. It was also hard to get everything working again. Today we want to show how we made our system more reliable. We will also show the problems we found on the way.

We will use a simple order application for our story. A customer places an order in a web shop. The application saves the order in a database. Then it sends an event to Kafka, notifying the rest of our environment about the order. Other services read it and can send an invoice, take a payment or prepare a shipment. Customers can also update or delete an order. It sounds simple: save the order, send the event, and move on.

## The Problem with Two Writes

But these are two writes to two different systems. What happens when Kafka is down? In our first version, the app sends the event after it saves the order. The order is in the database, but the event cannot be sent. The other services never hear about the order. No invoice is sent, and no other work starts.

You might say: fine, let's send the event first. But then the database can fail. The other services hear about an order that was never saved. We call this a *ghost order*. This is the dual-write problem. It does not matter which write comes first. The second write can always fail.

## Saving the Event in an Outbox

Our first solution was an outbox relay. We save the order *and its event* in the same database transaction. A transaction is a group of changes: either all changes are saved or none are saved. A separate relay reads the event from the outbox and sends it to Kafka.

If Kafka is down, the event stays in the database. The relay can try again when Kafka is back. It may fail three times and work on the fourth try. The order is still there, and the other services can get the event later.

## Why the Order of Events Matters

But there is another problem: **events saved in the right order may reach Kafka in the wrong order**. Imagine that Kafka is down. A customer places an order and changes the shipping address twice. First, the address changes to Side Street 2. Then it changes to Quay Street 3. All three events wait in the outbox.

When Kafka comes back, two application instances may send events at the same time. One instance tries to send the Side Street update, but it fails or takes a long time. The other instance sends the newer Quay Street update. Then the first instance tries again. Now the *old* address arrives last. The service that reads the events may think Side Street 2 is the current address. Which address should we use for shipping or for the invoice?

We only need events for the *same order* to stay in sequence. So we use the order ID as the outbox key. An order-aware relay must finish sending one event for that key before it sends the next. Events for other orders can move at the same time.

We also use the order ID as the Kafka key, so all events for that order go to the same partition. But Kafka only keeps the order in which they *arrive*. It does not know their database commit order. The outbox must enforce that order before Kafka receives the events.

## What Spring Modulith Can Do

Spring Modulith gives us some options. Its `serialize-externalization` setting sends events one at a time through its built-in externalizer. But it works within one instance. It does not coordinate several instances. It also does not control our own `@ApplicationModuleListener`, which calls `KafkaTemplate` directly.

We could use a distributed lock so only one instance publishes all events at a time. If it waits for Kafka to confirm each send, that can keep the events in order. But then one slow order delays every other order. We want events for different orders to move in parallel. Rather than build that coordination ourselves, we use Namastack Outbox. Spring Modulith also offers an integration with it. For our schema-driven flow, we schedule outbox items directly so we can control what is saved in each transaction.

## Namastack Outbox

Namastack Outbox sends events **in order for each key** across instances. Here, the key is the order ID. Events for different orders can still be sent at the same time.

In our first design, we map each order change to an `OrderKafkaEvent`. We use a registry-dependent Avro serializer inside the database transaction and save the result in the outbox. A separate handler sends it to Kafka and can retry if the send fails. Now the order and both address changes can reach the other services in the right order. But we have introduced a new dependency.

## When Schema Registry Is Down

But then we found another problem. Avro needs to know the format of an event. This format is called a *schema*. Our serializer asks Schema Registry for the schema ID while the order is being saved. If Schema Registry is down, it cannot get the ID. The whole order then fails.

This is better than a ghost order or a lost event. But it is still a problem. Customers cannot place orders just because Schema Registry is down.

Our answer was to save the schema with the event in the outbox. We already know the schema at compile time from the generated Avro classes. We map the event and encode it as plain Avro bytes during the business transaction. We save the bytes, schema and topic in the outbox, using the order ID as the key. We do not need to ask Schema Registry while saving an order.

The handler later decodes the event using the saved schema and sends it through the Kafka serializer. It waits for Kafka to confirm the send. If Schema Registry is down, the outbox keeps the event for a retry. When the registry is back, the serializer gets the right schema ID and sends the event in the usual Kafka format. Other services do not need to change.

## Thank You

So that is our journey. First, we made sure events were not lost. Then we made sure they arrived in the right order. Finally, we made sure that orders could still be saved when Schema Registry was down. The code is on GitHub, and the link is in the slides. Thank you for listening. We are happy to answer your questions.
