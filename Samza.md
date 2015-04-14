`coast` can compile a flow down to a set of Samza jobs, which can be run
locally or on the cluster.

## Backends

There are currently two distinct Samza backends:

- `SimpleBackend`: This backend maps directly between `coast`'s streaming model
  and Samza's primitives. This gives you roughly the same flexibility and
  performance as a raw Samza job, along with the same guarantees -- in
  particular, messages might be sent more than once if a task fails.

- `SafeBackend`: As the name suggests, this backend provides stronger
  guarantees -- including exactly-once state updates and message delivery in the
  presence of failure. However, this backend currently comes with a few
  additional limitations, and has a minor performance cost.

These two backends share the same basic structure; we'll look at some of the
differences later on.

## The Basics

`coast` leverages a lot of Samza's infrastructure, from its deployment model to
its state management approach. We'll touch on a few of the key points of the
design here, but you probably want to read the Samza documentation.

Samza's job definitions are based on configuration: a single config file specifies
all the classes and metadata necessary to run the job. `coast`'s Samza backends
take advantage of this: given a 'base' config and a streaming graph, `coast`
generates a seperate config for each component of the graph. By writing this
config back to a file, you can take advantage of an existing Samza deployment
setup -- or, you can hand the generated config directly to YARN and start all
the resulting jobs on the cluster.

## Configuration

`coast` respects most of Samza's existing config, and defines a few properties
of its own:

- `coast.system.name`: At the moment, `coast` expects all inputs and outputs to
  be part of the same Samza 'system'. The default value is `kafka`.

- `coast.default.stores.*`: `coast` may generate multiple 'stores' per Samza job,
  one for each element of state. All keys with this prefix will be used as the
  default values for each of these stores. You probably want to specify a
  storage factory here -- the in-memory store or the RocksDB backed storage are
  both good choices.

