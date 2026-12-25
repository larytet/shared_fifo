# shared_fifo

A broadcast FIFO in shared memory, in Go. Several writers and several readers, in one process or in many,
share one ring. Every reader sees every message. No dependencies outside the standard library.

The design is explained, with animations, in
[One Feed, Many Readers: Replacing ZeroMQ With a FIFO in Shared Memory](https://medium.com/@ark5612/one-feed-many-readers-replacing-zeromq-with-a-fifo-in-shared-memory-69863f036ab5?source=friends_link&sk=4bcda82fd3f7058fd20550458e2c8f9e).

```go
sharedfifo.Create("/dev/shm/feed", 65536, 256) // slots (a power of two), largest message in bytes

// any number of writers, on any core, in any process
writer, err := sharedfifo.OpenWriter("/dev/shm/feed")
position, err := writer.Publish([]byte("hello"))

// any number of readers, each with its own cursor
reader, err := sharedfifo.OpenReader("/dev/shm/feed")
buffer := make([]byte, reader.MaxMessage())
for {
	message, status := reader.Read(buffer)
	switch status {
	case sharedfifo.OK:
		handle(message)
	case sharedfifo.Lapped:
		log.Printf("too slow, lost %d messages so far", reader.Lost())
	case sharedfifo.Empty, sharedfifo.Allocated:
		runtime.Gosched() // nothing to read yet
	}
}
```

## How it works

A writer claims a slot with one atomic add on the tail. No two writers can get the same slot, so they copy their
messages in parallel. The slot header is one 64-bit word:

```
sequence (48 bits) | owner (13 bits) | ABANDONED | READY | ALLOCATED
```

1. The writer claims a position: `tail.Add(1)`.
2. It sets `ALLOCATED` with the new sequence and its own number, `READY` is unset. The slot has an owner, everybody else keeps out.
3. It copies the message.
4. It sets `READY`. Only now may readers take the message.

A reader checks the sequence and `READY`, copies the message, and checks the header again. If the header changed, a
writer has taken the slot meanwhile, and the reader throws the copy away.

## What to expect

- Writers never wait for readers. A slow reader is lapped, and counts the messages it lost.
- Messages come in the order of the claims. A slow writer therefore holds back the readers, even if the messages after
  its own are ready.
- A writer that is stopped, but not dead, keeps its slot. Readers wait for it, and so do writers one lap later.
- `Read` never blocks. How to wait (spin, yield, sleep) is up to the caller.
- All processes must run on the same machine, with the same byte order. Linux and macOS.
- The file is created with mode 0600. Use `os.Chmod` to let other users in.
- At most 8191 writers at a time. The sequence numbers last for nine years at a million messages a second.

## When a writer dies

A writer that dies between the claim and `READY` leaves a hole, and readers do not go past it. To repair it, call
`Recover` from time to time in any process that has a `Writer`:

```go
for range time.Tick(100 * time.Millisecond) {
	if count := writer.Recover(5 * time.Millisecond); count > 0 {
		log.Printf("gave up %d positions of dead writers", count)
	}
}
```

- **It died while it was filling the slot.** The slot is given up only if the owner is gone. Every writer holds a lock
  on the file, and the kernel releases it when the process ends, even after `kill -9`. Process numbers are not used, so
  this works between containers that share the file.
- **It died before it marked the slot.** Nobody knows who it was, so `Recover` waits for the grace period. A mistake is
  harmless: a writer that was only slow finds out before it writes anything, and takes another position.

`Publish` does the same for the one slot it needs, so writers do not get stuck even if nobody calls `Recover`. Readers
step over the holes and count them in `Abandoned`.

On macOS only the second case is repaired.

## Speed

By default the payload is copied with atomic words, so there is no data race in the sense of the Go memory model. On
x86 there is a faster way, a plain copy:

```
go build -tags sharedfifo_fastcopy
```

Strictly speaking this is a data race when a writer overtakes a reader in the middle of a copy. The reader detects it
and throws the copy away, and x86 keeps the order that this needs, but the Go memory model does not promise anything.
On other processors the tag has no effect. Processes with and without the tag can share a FIFO.

Messages of 256 bytes on a laptop (i7-10750H), one writer:

- Default: about 1.1 microseconds to publish, 1.3 to publish and read back.
- `sharedfifo_fastcopy`: about 0.29 microseconds to publish, 0.38 to publish and read back.

## Similar projects

The ideas are not new. What to look at, starting with the closest matches (as of December 2026):

**Several writers, every reader sees every message, slow readers lose messages**

- [Data::PubSub::Shared](https://metacpan.org/dist/Data-PubSub-Shared) (Perl, XS). The closest one: a ring in `mmap`
  memory, private cursors, overflow counters. Integers are published with an atomic fetch-add, strings under a mutex.
  Readers can block on a futex.
- [photon-ring](https://github.com/userFRM/photon-ring) (Rust). Stamped slots, one or many producers, payload copied as
  atomic words. Documented for threads, not for processes.
- [golang-cz/ringbuf](https://github.com/golang-cz/ringbuf) (Go). Many writers, many subscribers, inside one process.

**One writer, many readers, in shared memory**

- [SPMC_Queue](https://github.com/MengRao/SPMC_Queue) and [PubSubQueue](https://github.com/MengRao/PubSubQueue) (C++).
  The writer is not aware of the readers. PubSubQueue has variable-size messages and "key messages" for late joiners.
- [msgq](https://github.com/commaai/msgq) (C++, C, Python). Pub/sub between processes, by comma.ai.
- [bcast](https://github.com/HaveFunTrading/bcast) (Rust). A broadcast buffer for shared memory.
- [Firedancer tango](https://github.com/firedancer-io/firedancer/tree/main/src/tango) (C). A ring of metadata, with the
  payload in a separate cache.

**Shared memory, but each message goes to one reader**

- [shaq](https://github.com/anza-xyz/shaq) (Rust) and [shaq-go](https://github.com/tanmay4l/shaq-go) (Go). SPSC and MPMC
  queues, with the same memory layout in both languages.
- [shmring](https://github.com/oguzhankynk/shmring) (C++). SPSC and MPMC queues, plus a broadcast ring with one writer.
  Documents what happens when a process dies.
- [Agrona ManyToOneRingBuffer](https://github.com/aeron-io/agrona) (Java). Many writers, one reader. Its `unblock()`
  skips a message that a dead writer has claimed and never finished.

**Complete messaging systems**

- [Aeron](https://github.com/aeron-io/aeron) (Java, C, C++). IPC and UDP, with flow control, recording and replay.
- [iceoryx2](https://github.com/eclipse-iceoryx/iceoryx2) (Rust, with bindings). Zero-copy IPC middleware.
- [LMAX Disruptor](https://github.com/LMAX-Exchange/disruptor) (Java) and
  [go-disruptor](https://github.com/smarty/go-disruptor) (Go). Between threads of one process. The producers wait for
  the slowest consumer, so nothing is lost.

**Articles**

- [Nanosecond IPC: A Lock-Free Shared Memory Broadcast Bus in Rust](https://bangnbx.github.io/posts/nanosecond-ipc-a-lock-free-shared-memory-broadcast-bus-in-rust.html)
- [Efficient Inter-Process Pub-Sub in C++: A Lock-Free, Low-Latency SPMC Queue](https://medium.com/@manojddesilva/efficient-inter-process-pub-sub-in-c-a-lock-free-low-latency-spmc-queue-9ee06f916827)

## Tests

```
go test ./...
go test -bench . -run xxx
```

`TestManyProcesses` runs three writers and two readers as separate processes and checks every byte, the order of the
messages of each writer, and that received + lost adds up. `TestKillWriters` does the same while writers are killed at
random moments.

## License

MIT
