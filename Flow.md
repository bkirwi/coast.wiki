---
pagetitle: flow
---

# Flow API

`coast` defines an idiomatic Scala API for defining streaming graphs.

## Sources and Sinks

Most jobs start by defining a handful of topics, like this:

```scala
val Sentences = Topic[Long, String]("sentences")
```

This groups together a topic -- `"sentences"` -- together with the key and
value types. (Here, `Long` is the type of the partition key, while `String` is
the type of the values.)

If you want to use this topic as an input to your job, you can use it as a
source:

```scala
val sentenceStream = Flow.source(Sentences)
```

As the name suggests, `sentenceStream` is a stream of data. `coast` provides a
bunch of tools for transforming streams and combining them together -- but for
now, we'll just write this stream immediately to another topic.

```scala
val OtherSentences = Topic[Long, String]("sentences-copy")

val copy = Flow.sink(OtherSentences) { sentenceStream }
```

Here, `copy` is a `Flow` instance. A Flow just associates stream names to the
code that produces them. In our case, we're passing through the data from
`Sentences` without any changes at all -- so this just defines a
stream-to-stream copy.

This `Flow` is a complete description of a streaming graph. Typically, you'll
take this description and hand it off to some other code to interpret. If you
hand this graph off to GraphViz, for example, you get this:

![A simple copy job](img/Flow.copy-LR.svg)

Or you can pass it to a Samza job runner, and have it execute on the cluster.
The possibilities are limitless!

## Transforming Streams

Stream instances support many of the convenience methods you know and love from
the Scala collections API:

```scala
val transform = Flow.sink(Output) { 

  Flow.source(Input)
    .filter { _ % 2 == 0 }
    .map { _.toString() }        
    .flatMap { _.toSeq }        
}
```

Don't hesitate to break your stream transformations into small parts like this;
it shouldn't affect performance.

You can also merge two streams together into a single stream:

```scala
val merged = Flow.merge(events, moreEvents)
```

`merged` now contains all the messages from either `events` or `moreEvents`
interleaved together. You can also change the partitioning of a stream:

```scala
val groupedByURL = events.groupBy { _.pageURL }
```

## Pools and Joins

Sometimes, you don't want a stream of discrete events -- you want a value that
changes over time. Enter `Pool`. A pool is like a stream with a current value
for each key -- or, if you prefer, a table with a changelog.

The easiest way to get a pool is to take a stream and give it an initial value:

```scala
val pool = stream.latestOr(initialValue)
```

This pool will start with the given initial state -- each time a new value
appears, that value will be the new state of the pool for that key.

It's also straigtforward to go the other way -- getting the stream of updates to
a pool.

```
val updateStream = pool.updates
```

There are more interesting ways to create pools. For example, this function
'folds' over the input stream, updating the state with each value in turn:

```scala
stream.fold(0) { _ + _ }
```

## Composing Data Flows

All the data flows we defined above are simple, taking one or more inputs and
directly producing a single output stream. On a cluster, these would all compile
to a single-stage job. However, many jobs are not so simple; they might have
multiple stages and produce multiple streams, and some of those streams might
only exist to be inputs to later stages.

Here's a job that's split in two for no particular reason:

```scala
val graph = for {

  intermediate <- Flow.stream("intermediate") {
    Flow.source(Input).map { _ + 3 }
  }

  _ <- Flow.sink(Output) {
    intermediate.map { _ * 2 }
  }
} yield ()
```

You can see two major sections in that `for` block above -- and indeed, this
creates a two-stage graph.

![A simple copy job](img/Flow.multi-LR.svg)

Here, `intermediate` is an 'internal' stream: it's produced and consumed in the
same job. These streams are considered 'implementation details'. In particular,
`coast` assumes this job is the only one accessing these internal streams, so it
may do some optomizations or add extra metadata.

[^regrouping]: There's one case where you *need* to split a job up into multiple stages.
Consider the standard word-count example: you want to split the text up into
words, then group all the examples of the same word together, and count how many
you see. In this case, we need to 'shuffle' the word across the network. (I, the
author, make this mistake all the time.) `Flow. tracks whether or not you've
regrouped the stream, and the compiler will warn you if you've made a mistake.

## Learning More

If you made it this far, you'll want to have a look at some complete jobs: try
the alarmingly well-commented [Twitter reach calculation][twitter-reach], or
[one of the other examples][examples].

[twitter-reach]: https://github.com/bkirwi/coast/blob/master/core/src/main/scala/com/monovore/example/coast/TwitterReach.scala
[examples]: https://github.com/bkirwi/coast/tree/master/core/src/main/scala/com/monovore/example/coast

