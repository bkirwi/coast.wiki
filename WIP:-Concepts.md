:warning: **WORK IN PROGRESS** :warning:

This document covers the most important concepts for working with `coast`. If
you've looked at Kafka or other 'stream processing frameworks', many of these
ideas will seem familiar -- and if you're not familiar with Kafka, it's worth
reading their [high-level introduction][kafka-intro] first. However, there are a
few places where `coast` makes ususual choices, and we'll look at those in a bit
more detail.

[kafka-intro]: http://kafka.apache.org/documentation.html#introduction

## Topics and Partitions

From a 'black box' perspective, a stream processing job is very simple: data
flows in to a set of inputs, some transformations happen, and new data is
written out to a set of outputs. In `coast`, these inputs and outputs are
represented as *topics*. 

Like in Kafka, a topic consists of multiple partitions, and each partition has
an ordered series of values. A stream can have any number of partitions, each of
which has a unique key. (These keys are multiplexed on to a Kafka topic where
necessary, semantic-partitioning style.)

```scala
val Events = Topic[MyKey, MyEvent]("events")
```

This groups together a topic name -- `"events"` -- together with the key and
value types.

## Streams

Let's start at the top, where `coast` consumes data from an input topic.

```scala
val events = Flow.source(Events)
```

This is a *stream*.

`coast` ensures that these derivative streams
have the same guarantees as the streams that are read directly from Kafka,
taking care to preserve ordering and avoid dropping or duplicating messages.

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
    Flow.merge("events" -> events, "more-events" -> moreEvents)
    ```

-   Repartitioning streams by another key:

    ```scala
    events.groupBy { _.userID }
    ```

For the full range of operations, see the other page.

## Ordering and Determinism

Recall that each partition in a topic 

`coast` 'preserves' the order between events in the stream.

## Flows

So far, we've only described the 'consumer' side of the stream processing job --
reading data from Kafka and doing various transformations. To close the loop,
we'll need to 'produce' data into a topic as well.

```scala
val copyJob = Flow.sink(Output) {
  Flow.source(Input)
}
```

It's useful to think of this like a definition.

A streaming job consists of a bunch of these definitions.
