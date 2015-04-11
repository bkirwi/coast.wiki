`coast` can compile a flow down to a set of Samza jobs, which can be run
locally or on the cluster.

At the moment, there are actually two Samza backends: the `Safe` backend, which
preserves all of `coast`'s semantics when a task or whatever fails, and
`Simple`, which avoids all extra coordination overhead in favour of the best
possible performance. Currently, the overhead of the `Safe` backend is
non-negligible. In the near future, the coordination overhead should be reduced
significantly.

> **NB**: Some of the improvements involve changing the serialization and
> location of data in Kafka, so jobs written against the `Safe` backend might
> not be forward-compatible.

## The Basics

This backend borrows a lot of Samza's infrastructure: the deployment model,
state management, etc. You'll be much happier if you've read Samza's
documentation first.

The Samza backends have a very simple structure:

```scala
Config => Graph => Map[String, Config]
```

Which is to say: the backend takes a 'base' config and a streaming graph, and
returns a collection of new configs, one for each resulting Samza job. A single
`Config` object is enough to define an entire Samza job, so this ends up being a
pretty flexible arrangement: it's simple to launch that Samza job directly
(locally or on the cluster) or save the configs to disk to be run later.

## Configuration

- `coast.system.name`: At the moment, `coast` expects all inputs and outputs to
  be part of the same Samza 'system'. The default value is `kafka`.
- `coast.default.stores.*`: `coast` may generate multiple 'stores' per Samza job,
  one for each element of state. All keys with this prefix will be used as the
  default values for each of these stores. You probably want to specify a
  storage factory here -- the in-memory store or the RocksDB backed storage are
  both good choices.

## Simple Backend

The 'simple' backend just does a direct mapping between `coast` and Samza
concepts:

- Every component in the flow is compiled to a single Samza job
- Topics map to Samza's streams
- Each element of state in a coast job is stored in a KeyValueStorage

This is a pleasantly direct translation, and it avoids any `coast`-specific
overhead. If you can live without exactly-once messaging, this might be an
appealing choice.

## Implementation Notes

Every component in a streaming graph compiles to a single Samza job.

The dataflow graph inside a single component is always a tree: data flows from
inputs, is merged and transformed, and written to some output stream.

Minimal amount of data:

- Stateless transform
  - input offset, output offset

- Stateful transform 
  - input offset, state offset
  - state offset, output offset

- Merge / stateless
  - all input offsets, merge stream offset, output stream offset
