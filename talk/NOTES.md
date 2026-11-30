1. Introduction

Franke + Tom introduce themselves briefly.

We work at EDSN, which is a crucial part of the Dutch energy grid and the energy transition.
as it handles the data from all the smart meters for example, and also facilitates managing congestion.

EDSN has many teams building microservices in an event-driven architecture using Kafka. And this is where our story starts.

Let's say you have built a microservice that processes orders.

Your application database is filling up nicely.
And you want to publish events about these orders to other services in your system.

So you start implementing your event-driven architecture, define a topic and make a Kafka producer.
Every time an order is created or updated, an event is being published to the rest of the system. Everything is nicely decoupled and running smoothly.

**Show the vanilla Spring app structure**
**Trigger an order**
**Show that an event is published to Kafka**

But then... Kafka goes down.
**Kill the Kafka container**
**Trigger an order**
**Show that the request does not fail**
**Show that an event is NOT published to Kafka**

And the event will never be published!

Ok, so you say publish the event first and then commit the database transaction.

**Change the code**
**Trigger an order**
**Show that the request fails**

But what if the database commit fails after we've published an event...?


Now things are getting interesting!
You have encountered the dual-write problem.


2. Dual-write problem

This is a common challenge in event-driven architectures.

A service command typically needs to create/update/delete aggregates in the database and send messages/events to a message broker. For example, a service that participates in a saga needs to update business entities and send messages/events. Similarly, a service that publishes a domain event must update an aggregate and publish an event.

The command must atomically update the database and send messages in order to avoid data inconsistencies and bugs. However, it is not viable to use a traditional distributed transaction (2PC) that spans the database and the message broker The database and/or the message broker might not support 2PC. And even if they do, it’s often undesirable to couple the service to both the database and the message broker.

But without using 2PC, sending a message in the middle of a transaction is not reliable. There’s no guarantee that the transaction will commit. Similarly, if a service sends a message after committing the transaction there’s no guarantee that it won’t crash before sending the message.

https://microservices.io/patterns/data/transactional-outbox.html

How to atomically update the database and send messages to a message broker?

- 2PC is not an option. The database and/or the message broker might not support 2PC. Also, it’s often undesirable to couple the service to both the database and the message broker.
- If the database transaction commits then the messages must be sent.
- Conversely, if the database rolls back, the messages must not be sent
- Messages must be sent to the message broker in the order they were sent by the service. This ordering must be preserved across multiple service instances that update the same aggregate.

3. Transactional outbox pattern

The solution is for the service that sends the message to first store the message in the database as part of the transaction that updates the business entities. A separate process then sends the messages to the message broker.

This is called the transactional outbox pattern.

Show a diagram that illustrates the various parts of the transactional outbox pattern.

4. Trying to solve with Spring Modulith

Spring Modulith offers something called persistent events which can be used as a sort of transactional outbox. Let's see how we can that.

**Checkout 1-spring-modulith branch**
**Show the vanilla Spring app structure**
While Kafka is still down
**Trigger an order**
**Show that an event is put into the database**
**Start Kafka**
**Show that an event is eventually published to Kafka**

We can make this even easier with externalized events!

**Checkout 2-spring-modulith-externalized**
**Show externalized event + Kafka routing**

5. Why ordering is the hard part

So what happens when I have multiple successive update events
And Kafka was temporarily down
And when Kafka comes back up my application must start publishing those pending events.

**Checkout 3-spring-modulith-republish**
**Show property for republishing on startup**
**Stop Kafka again**
**Trigger an order**
**Start Kafka again**
**Restart the application**
**Show those events are published**

But I want to start publishing as soon as Kafka is back up, not have to restart my app.

**Remove startup property**
**Add a Scheduled bean for republishing**

Modulith processes pending events in the order they were published.
However, when the application is deployed as multi instances, those instances
will all start processing events in parallel, each claiming the next available record
and could publish them out of order. Unless there is a mechanism to synchronize this.

You might say ok why is this such a problem. Events have timestamps right so just ignore the older ones at the consumer side.
This logic must then be consistently implemented across all consumers to be sure that nothing gets out of sync. Any consumer that forgets this see old data.
At EDSN we have therefore decided to make the producer responsible for publishing the events in the correct order. Kafka will ensure events (on the same partition) arrive at the consumer in the same order.

6. Implementing ordering guarantees

So how can we implement this ordering guarantee in our Modulith outbox?

We could limit the republishing to a single instance!

**Add Shedlock**

This at least guarantees the ordering. 
It has a trade off though and that is performance and throughput, since one instance is not doing all the work sequentially. 

Typically, only events about one entity need to be in relative ordering.
Events about different entities can be published in parallel regardless of ordering.

Instead of coding this ourselves, we can use Namastack Outbox.

7. Namastack Outbox

**Checkout the 4-namastack branch**
**Show namastack deps**
**Show Modulith to Namastack integration**
**Show Namastack routing**
**Start the app**
**Trigger order**
**Show that event is published**

Namastack provides guaranteed ordering of events per key.

For multi instance applications, automatically manages spreading the work across instances.
Therefore there is less performance overhead and better throughput.

It also offers more strategies for retries.
And polling strategies.

It has builtin support for JDBC and MongoDB. But is extensible.

At EDSN we use Namastack Outbox for most of our services where ordering of events is important.

Namastack also provides observability out of the box.
E.g. to monitor the content and processing of the outbox.

8. Trade-offs of serialization in the outbox scheduler

So what data is actually in the outbox.

In the example we chose to serialize the Avro event in the outbox scheduler.
Why?
- Reasons...
- Reasons...

This is a trade off you could also serialize the Avro event in the outbox handler.



9. Production lessons (e.g. migration)

10. Wrap-up and takeaways