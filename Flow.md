The `TwitterReach` example covers most of what you need to get started writing
your own jobs. This page goes into detail on some of the less obvious parts of
the API.

## Partitioning and Serialization

In the `wire` package, `coast` introduces a couple of typeclasses:

- `BinaryFormat`: This provides a basic serialization interface. `coast`
  requires an implementation of this anywhere data is getting sent over the
  network -- whether updating state or writing back to Kafka.

- `Partitioner`: This is used to assign a 'logical' partition (indexed by an
  arbitrary key) to a 'physical' partition (indexed by a small integer). This is
  very similar to Kafka's partitioning interface. This is only required for
  keys, and only when writing to Kafka.

The compiler will warn you if you're missing an instance.

## Named Streams and Pools

In the flow API, you can give a specific name to a stream:

```scala
named <- Flow.stream("stream-name") { 
  // stream definition
}
```

On a cluster, this ensures the data is written back out to Kafka.

There are a couple of reasons you might want to do this:

- Sharing: if an intermediate stream is expensive to compute, sending it over
  the network may be cheaper than recomputing it.

- Determinism: when you merge two streams, a variety of interleavings are
  possible. By naming a stream, you ensure that all downstream processing sees
  the same ordering.

- Regrouping: one of the advantages of partitioning is that all state for
  messages with the same key can be maintained on a single node. This means
  that, when you change the partitioning of the stream, you need to shuffle data
  over the network. If you try to do some stateful processing before naming the
  stream, the compiler will warn you about it.
