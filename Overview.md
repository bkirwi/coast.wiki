# Overview

`coast` borrows a lot of terms and concepts from Kafka and other streaming
projects, and introduces some new ideas of its own. In this page, we'll walk
through some of the most important pieces and look at how they fit together. 

## Topics, Streams, and Graphs

Think, for a moment, of a stream processing job as a black box: you have
messages flowing in at the top, some processing happens, and some new data flows
out at the bottom. `coast` refers to these inputs and outputs as **topics**, and
they're likely to be backed by Kafka topics on the cluster. You can think of the
set of input and output topics as your job's "public API" -- other parts of the
system only interact with it by providing it input or consuming the output.

Of course, your job is not really a black box! With `coast`, you describe the
way data flows from input to output by defining **streams**. You can create a
stream my reading data from a topic, by transforming an existing stream, or by
combining multiple streams together. This basic vocablary is expressive enough
to cover a wide variety of stream processing tasks.
Of course, a stream processing job is *not* a black box: as the implementor, you
care quite a bit about what happens in the middle. In `coast`, you describe
this dataflow by defining **streams**. You can create a stream by reading data
from a topic, or by transforming or combining. 
individual flow of messages as a **stream**. [ACK] stream data from an input or
*to* and output; and provides a rich API for manipulating streams, collecting
local state, and performing merges and joins.

A full stream processing job -- with all its inputs, outputs, and arbitrary
topology of internal streams -- is represented as a **graph**. A graph is a
complete description of a streaming job. `coast` includes several utilities
for testing and visualizing these graphs -- and, of course, executing them on a
cluster.

## Partitions and Ordering

Every topic -- and every stream -- is divided up into an arbitrary number of
**partitions**. Each partition in a stream is identified by a unique key, and
holds an unbounded series of messages.

Partitioning is important for `coast` in a number of ways:

- It provides a basic unit for parallelism. Different partitions can be assigned
  to different nodes, so processing can scale easily across a cluster.

- Messages within a partition have a well-defined order, but `coast` defines no
  ordering between messages in different partitions or different streams.

- All state is local to a partition. 

- Streams are merged 'partitionwise' -- partitions with the same key get merged
  together.

Of course, you will sometimes need to bring data from multiple partitions
together, and `coast` has some repartitioning operations for that.

