:warning: **WORK IN PROGRESS** :warning:

This page goes into more detail about `coast`'s flow-builder API.

## Streams

## Pools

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

## Joins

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

