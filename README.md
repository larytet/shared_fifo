# shared_fifo

A broadcast FIFO in shared memory, in Go. Several writers and several readers, in one process or in many,
share one ring. Every reader sees every message. No dependencies outside the standard library.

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
sequence << 2 | READY | ALLOCATED
```

1. The writer claims a position: `tail.Add(1)`.
2. It sets `ALLOCATED` with the new sequence, `READY` is unset. The slot has an owner, everybody else keeps out.
3. It copies the message.
4. It sets `READY`. Only now may readers take the message.

A reader checks the sequence and `READY`, copies the message, and checks the header again. If the header changed, a
writer has taken the slot meanwhile, and the reader throws the copy away.

## What to expect

- Writers never wait for readers. A slow reader is lapped, and counts the messages it lost.
- Messages come in the order of the claims. A slow writer therefore holds back the readers, even if the messages after
  its own are ready.
- A writer that dies between the claim and `READY` leaves a hole. Readers stop there with the status `Allocated` (or
  `Empty`, if it died before it set the flag), and writers stop one lap later. There is no automatic recovery: detect
  it, and create a new FIFO.
- `Read` never blocks. How to wait (spin, yield, sleep) is up to the caller.
- All processes must run on the same machine, with the same byte order. Linux and macOS.
- The file is created with mode 0600. Use `os.Chmod` to let other users in.
- The payload is copied with atomic words, so there is no data race in the sense of the Go memory model. The price is
  speed: about 0.9 microseconds to publish 256 bytes on a laptop (i7-10750H), one writer.

## Tests

```
go test ./...
go test -bench . -run xxx
```

`TestManyProcesses` runs three writers and two readers as separate processes and checks every byte, the order of the
messages of each writer, and that received + lost adds up.
