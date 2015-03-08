This page documents some of the implementation details of `coast`'s 'safe' Samza backend.

## Chooser

The message chooser is responsible for ensuring the same messages are always delivered to the task in the same order. On job start, the chooser always passes through three stages:

- *Bootstrap*: The merge streams are configured as bootstrap streams, so this data will appear first. The chooser records the (stream, offset) pairs internally, and passes the envelopes on to the task. (Where it is ignored.) This stage ends when the first non-merge-stream message appears, since this guarantees that the merge stream is fully consumed.
- *Recovery*: In this stage, the messages are chosen in the order that they appear in the merge stream.
- *Normal operation*: Messages can be chosen in any order.