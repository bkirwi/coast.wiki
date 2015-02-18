`coast` does things a little differently than other streaming frameworks.

`coast`'s data model is patterned closely after Kafka's -- if you're not
familiar with the Kafka project, you'll want to [read through their
introduction first][kafka-intro].

[kafka-intro]: http://kafka.apache.org/documentation.html#introduction

## Data Streams

`coast`'s core abstraction is a **stream**, which is suspiciously similar to a
Kafka topic: a stream is made up of multiple partitions, each of which contains
an ordered series of values. Indeed, a typical `coast` job will start by
streaming data from one or more Kafka topics, and end by writing one or more
streams into another set of topics.

Transforming a stream, maintaining local state, merging streams together, shuffling
messages between partitions -- all of these take one or more streams as input,
and create a new stream as output. `coast` ensures that these derivative streams
have the same guarantees as the streams that are read directly from Kafka,
taking care to preserve ordering and avoid dropping or duplicating messages.

## Dataflow Graphs

`coast` tracks a map of name bindings that pair up a topic name with the stream
that's used to populate it.

