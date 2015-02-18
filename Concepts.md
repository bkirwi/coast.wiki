> :warning: **NOTE** :warning: This documentation is a work in progress --
you may want to check back later.

---

`coast` does things a little differently than other streaming frameworks.

`coast`'s data model is patterned closely after Kafka's -- if you're not
familiar with the Kafka project, you'll want to [read through their
introduction first][kafka-intro].

[kafka-intro]: http://kafka.apache.org/documentation.html#introduction

## Topics and Partitions

`coast` borrows the idea of a 'topic' from Kafka.

Topics make up the public API of a streaming job.

Topics are partitioned.

Topics are strongly typed.

Most jobs start by defining a handful of topics, like this:

```scala
val Events = Topic[Long, String]("events")
```

This groups together a topic name -- `"events"` -- together with the key and
value types. (Here, `Long` is the type of the partition key, while `String` is
the type of the values.)

## Streams

A 'read-only' / consumer view of a topic is a stream.

Transforming a stream, maintaining local state, merging streams together, shuffling
messages between partitions -- all of these take one or more streams as input,
and create a new stream as output. `coast` ensures that these derivative streams
have the same guarantees as the streams that are read directly from Kafka,
taking care to preserve ordering and avoid dropping or duplicating messages.

```scala
val eventStream = Flow.source(Events)
```

It's common to define derivative streams as well.

-   Mapping and filtering:
  
    ```scala
    events.filter { _.isValid }.map { _.user }
    ```

-   Maintaining local state for each key:

    ```scala
    events.map { _.actions.size }.sum
    ```

-   Merging multiple streams together:

    ```scala
    Flow.merge("events" -> events, "more" -> moreEvents)
    ```

-   Repartitioning streams by another key:

    ```scala
    events.groupBy { _.userID }
    ```

For the full range of operations, see the other page.

## Ordering and Determinism

`coast` 'preserves' the order between events in the stream.

## Flows

```scala
val copy = Flow.sink(Output) {
  Flow.source(Input)
}
```

Here, `copy` is a `Flow` instance. A Flow just associates stream names to the
