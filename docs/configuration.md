# Configuration

Every setting of a node, and its default. The javadoc of each setting says more.

## The node, `ReplicationNode.builder()`

What both roles read. Give every node of a cluster the same log capacity, encryption and catch-up.

| setting | default | what it does |
|---|---|---|
| `nodeId` | required | names this node to its peers in the handshake, in their logs and their monitoring |
| `cluster` | required | the cluster's name, the same on every node: a peer of another cluster is refused |
| `leader` | none | `LeaderSettings`, needed for the node to lead |
| `follower` | none | `FollowerSettings`, needed for the node to follow |
| `logCapacity` | 16 MiB | off-heap bytes of each lane's log, a power of two; the longest payload is half of it |
| `encryption` | disabled | `ReplicationEncryptionSettings`, [below](#encryption-replicationencryptionsettings) |
| `catchUp` | `CatchUp.fullCopy()` | what a follower missing history is sent, see [how-it-works.md](how-it-works.md#6-failover-divergence-and-the-catchup-settings) |
| `selectStrategy` | betty's `WakeupSelectStrategy`, 10 ms | how the network threads wait; between hosts, betty's [`BusyPollSelectStrategy`](https://betty.lolaf.org/select-strategies/#busypollselectstrategy) spares the network card's interrupt |
| `clock` | `ReplicationClock.SYSTEM` | where the replication reads the time; a test can control it |
| `metrics` | `ReplicationMetrics.NONE` | the latency recorders, see the README's Monitoring |

## The leader, `LeaderSettings`

| setting | default | what it does |
|---|---|---|
| `bindAddress` | required | where the node accepts its followers |
| `lanes` | 1 | the streams are split over this many lanes, each its own log, sender thread and connection per follower |
| `logFullTimeout` | 1 s | how long an append waits for a sync follower a whole log behind, before dropping it as too slow |
| `slowFollowerHoldOff` | 1 s | how long a follower dropped as too slow is refused, doubled at each drop up to a minute |
| `heartbeatInterval` | 1 s | how often an idle leader tells its followers where its log ends |
| `followerStallTimeout` | 10 s | how long a follower owing an ack may stay silent before it is dropped; zero never drops |
| `asyncBatchDelay` | 0 | how long the records no write waits for may be held, to send them in fewer, larger writes |
| `asyncAckInterval` | 1 ms | how often a follower is asked to ack the records of `ASYNC` streams; zero asks in every batch |
| `sendBuffers` | 4 | send buffers per follower lane, a power of two; more help a follower far away |
| `snapshotChunkBytes` | 64 KiB | the most bytes of a snapshot sent between two batches of the lane's other records |
| `senderIdleStrategy` | `BackoffIdleStrategy` | how each sender thread waits for records to send; `new BackoffIdleStrategy(0, 0, 50_000, 1_000_000)` sleeps at once, which uses less CPU but slows appends at high rates |
| `ackIdleStrategy` | `BackoffIdleStrategy` | how `awaitAck` waits, on the appending thread |
| `syncFollowers` | every follower | the node ids a `SYNC` append waits for; the others replicate as if `ASYNC` |

## The follower, `FollowerSettings`

| setting | default | what it does |
|---|---|---|
| `sinks` | required | the `ReplicaSinks` the leader's streams are applied into |
| `reconnectInterval` | 1 s | the wait between two attempts to connect to the leader |
| `checkInterval` | 1 s | how often the sinks' pending writes are reported, and a refused stream checked again |
| `sinkWriterThreads` | 0 | threads writing into the sinks; 0 writes on each lane's network thread |
| `sinkWriterIdleStrategy` | `BackoffIdleStrategy` | how a sink writer thread waits for what to write |

## A stream, `StreamSettings`

| setting | default | what it does |
|---|---|---|
| `name` | required | what a follower finds its own copy of the stream by, unique to the node |
| `replicationMode` | required | `ASYNC`, `SYNC_RECEIVED`, `SYNC_APPLIED`, or `NONE` not to replicate it |
| `snapshotSource` | required | asked for a `SnapshotSource` as each snapshot of the stream starts |
| `storageIdentity` | none | where the leader stores the stream, so a follower storing there refuses it; without it, each follower's sink decides |

`RegisteredStream.reconfigure` changes the mode and the storage identity of a registered stream.

## Encryption, `ReplicationEncryptionSettings`

| setting | default | what it does |
|---|---|---|
| `mode` | `DISABLED` | `PREFERRED` encrypts when the peer does, `REQUIRED` refuses a peer that does not |
| `secret` | required to encrypt | the secret every node shares, at least 16 bytes |
| `cipher` | `AES/CTR/NoPadding` | or `AES/GCM/NoPadding`, `ChaCha20`, `ChaCha20-Poly1305` |
| `keyBits` | 256 | 128, 192 or 256 for AES, 256 for ChaCha20 |
| `mac` | `HmacSHA256` | authenticates each frame of a stream cipher; ignored with an AEAD |
| `provider` | the JVM's choice | the JCE provider of the cipher and the MAC |
