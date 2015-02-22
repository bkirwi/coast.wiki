Coast can compile its dataflow graphs down to Samza jobs, which can be run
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

## Implementation Notes

Minimal amount of data:

- Stateless transform
  - input offset, output offset

- Stateful transform 
  - input offset, state offset
  - state offset, output offset

- Merge / stateless
  - all input offsets, merge stream offset, output stream offset
