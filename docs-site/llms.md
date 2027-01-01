# Replicos

> Real-time replication of a Java application's data from a leader JVM to its followers over TCP.

Replicos is a library for Java 11 and up. An application appends records to streams on the leader, and each follower applies
them into its own storage. A write can wait until the followers received or applied it, and a follower missing history catches
up from the leader's log or by snapshot. It allocates nothing on the write path and can encrypt its connections.

- Maven Central: `org.lolaf.replicos:replicos`, with `replicos-testkit` at test scope to test your own streams and sinks.
- Entry points: `ReplicationNode.builder()`, and the interfaces of `org.lolaf.replicos.spi` the application implements:
  `SnapshotSource`, `ReplicaSinks` and `ReplicaSink`.
- It does not elect a leader: the application's election says which node leads, and under which epoch.
- The application stores a record before it appends it, and replicos never reads the record's bytes.
- Source: https://github.com/lolaf-org/replicos, Apache License 2.0.

## Docs

- [Overview](index.md): what Replicos is, what it offers, how to run a node and the rules the application keeps
- [Examples](examples.md): Which program can I run to see a leader and its followers at work?
- [How replication works](how-it-works.md): What happens to a record, how does a follower catch up, and what does each choice cost?
- [Configuration](configuration.md): Which settings are there, and what are their defaults?
- [Benchmarks](benchmarks.md): What are the measured latency and throughput, and how were they measured?
- [Protocol](protocol.md): What goes over the wire, frame by frame, encryption included?
