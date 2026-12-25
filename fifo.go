//go:build linux || darwin

// Package sharedfifo is a broadcast FIFO in shared memory. Several writers and
// several readers, in one process or in many, share one ring. Every reader sees
// every message.
//
// A writer claims a slot with one atomic add on the tail. The slot header then
// tells everybody else what is going on:
//
//	ALLOCATED  a writer owns the slot and is filling it
//	READY      the owner has finished, readers may take the message
//
// Writers never wait for readers. A reader that is too slow is lapped, and it
// knows exactly how many messages it lost.
//
// A writer can die before it sets READY. See Writer.Recover.
package sharedfifo

import (
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sync/atomic"
	"syscall"
	"time"
	"unsafe"
)

// A slot header is one word: sequence | owner | flags. The sequence of a message
// is its position in the FIFO plus one, so that a slot full of zeros has never
// been used. The owner is the number of the writer, see lock_linux.go. It is in
// the same word, because a writer can die at any moment, and there must be no
// moment when a slot is allocated and nobody knows by whom.
const (
	allocated uint64 = 1 // a writer owns the slot
	ready     uint64 = 2 // the owner has finished
	abandoned uint64 = 4 // set by recovery with ready: there is no message here

	flagBits      = 3
	ownerBits     = 13
	sequenceShift = flagBits + ownerBits
	maxOwner      = 1<<ownerBits - 1
	maxPosition   = 1<<(64-sequenceShift) - 2 // nine years at a million messages a second
)

func makeHeader(sequence, owner, flags uint64) uint64 {
	return sequence<<sequenceShift | owner<<flagBits | flags
}

func headerSequence(header uint64) uint64 { return header >> sequenceShift }

func headerOwner(header uint64) uint64 { return header >> flagBits & maxOwner }

const (
	magic          uint64 = 0x324f464946524853 // "SHRFIFO2"
	fileHeaderSize        = 128                // two cache lines, see fileHeader
	slotHeaderSize        = 16                 // header word and message size
	cacheLine             = 64
	wordSize              = 8
	spinsPerYield         = 128

	// How long Publish waits for a slot before it suspects that somebody died.
	stallTimeout = 10 * time.Millisecond
)

var (
	// ErrTooLarge means that the message does not fit in a slot.
	ErrTooLarge = errors.New("sharedfifo: message is larger than a slot")
	// ErrNotFIFO means that the file is not a FIFO of this version.
	ErrNotFIFO = errors.New("sharedfifo: not a FIFO file")
	// ErrTooManyWriters means that 8191 writers have the FIFO open.
	ErrTooManyWriters = errors.New("sharedfifo: too many writers")
	// ErrExhausted means that the FIFO has run out of sequence numbers.
	ErrExhausted = errors.New("sharedfifo: out of sequence numbers, create a new FIFO")
)

// fileHeader is at the start of the file. The tail has a cache line of its own,
// because all the writers fight over it.
type fileHeader struct {
	magic      uint64
	capacity   uint64
	maxMessage uint64
	_          [cacheLine - 3*wordSize]byte
	tail       atomic.Uint64
	_          [cacheLine - wordSize]byte
}

// ring is a mapping of the file.
type ring struct {
	memory     []byte
	file       *fileHeader
	capacity   uint64
	maxMessage int
	slotSize   uintptr
}

// slot is a view of one slot in the mapping.
type slot struct {
	header  *atomic.Uint64
	size    *atomic.Uint64
	payload []atomic.Uint64
}

func roundUp(size, unit int) int { return (size + unit - 1) / unit * unit }

func slotBytes(maxMessage int) int { return roundUp(slotHeaderSize+maxMessage, cacheLine) }

// Create makes a new FIFO file. The capacity is the number of slots and must be
// a power of two. Use a path in /dev/shm to stay off the disk. Create fails if
// the file exists.
func Create(path string, capacity, maxMessage int) error {
	if capacity < 2 || capacity&(capacity-1) != 0 {
		return fmt.Errorf("sharedfifo: capacity %d is not a power of two", capacity)
	}
	if maxMessage < 1 || maxMessage > 1<<30 {
		return fmt.Errorf("sharedfifo: bad message size %d", maxMessage)
	}
	// Prepare the file under another name: nobody can open a half-made FIFO.
	file, err := os.CreateTemp(filepath.Dir(path), filepath.Base(path)+".*.tmp")
	if err != nil {
		return err
	}
	defer os.Remove(file.Name())
	defer file.Close()
	if err := file.Truncate(int64(fileHeaderSize) + int64(capacity)*int64(slotBytes(maxMessage))); err != nil {
		return err
	}
	var header [3 * wordSize]byte
	binary.NativeEndian.PutUint64(header[0:], magic)
	binary.NativeEndian.PutUint64(header[8:], uint64(capacity))
	binary.NativeEndian.PutUint64(header[16:], uint64(maxMessage))
	if _, err := file.WriteAt(header[:], 0); err != nil {
		return err
	}
	return os.Link(file.Name(), path)
}

func openRing(path string, openFlag, protection int) (*ring, error) {
	file, err := os.OpenFile(path, openFlag, 0)
	if err != nil {
		return nil, err
	}
	defer file.Close() // the mapping stays
	info, err := file.Stat()
	if err != nil {
		return nil, err
	}
	if info.Size() < fileHeaderSize {
		return nil, ErrNotFIFO
	}
	memory, err := syscall.Mmap(int(file.Fd()), 0, int(info.Size()), protection, syscall.MAP_SHARED)
	if err != nil {
		return nil, fmt.Errorf("sharedfifo: mmap: %w", err)
	}
	header := (*fileHeader)(unsafe.Pointer(&memory[0]))
	capacity, maxMessage := header.capacity, header.maxMessage
	valid := header.magic == magic && capacity >= 2 && capacity&(capacity-1) == 0 &&
		maxMessage >= 1 && maxMessage <= 1<<30 &&
		capacity == uint64(info.Size()-fileHeaderSize)/uint64(slotBytes(int(maxMessage)))
	if !valid {
		syscall.Munmap(memory)
		return nil, ErrNotFIFO
	}
	return &ring{
		memory:     memory,
		file:       header,
		capacity:   capacity,
		maxMessage: int(maxMessage),
		slotSize:   uintptr(slotBytes(int(maxMessage))),
	}, nil
}

func (r *ring) slot(position uint64) slot {
	offset := fileHeaderSize + uintptr(position&(r.capacity-1))*r.slotSize
	base := unsafe.Pointer(&r.memory[offset])
	return slot{
		header:  (*atomic.Uint64)(base),
		size:    (*atomic.Uint64)(unsafe.Add(base, wordSize)),
		payload: unsafe.Slice((*atomic.Uint64)(unsafe.Add(base, slotHeaderSize)), (r.slotSize-slotHeaderSize)/wordSize),
	}
}

// Close unmaps the FIFO. The file stays, remove it with os.Remove.
func (r *ring) Close() error {
	memory := r.memory
	if memory == nil {
		return nil
	}
	r.memory, r.file = nil, nil
	return syscall.Munmap(memory)
}

// Capacity is the number of slots.
func (r *ring) Capacity() int { return int(r.capacity) }

// MaxMessage is the size of the largest message in bytes.
func (r *ring) MaxMessage() int { return r.maxMessage }

// Tail is the number of slots claimed since the FIFO was created.
func (r *ring) Tail() uint64 { return r.file.tail.Load() }

// Writer publishes messages. It is safe for concurrent use, and any number of
// processes can have a Writer for the same FIFO.
type Writer struct {
	*ring
	identity identity
}

// OpenWriter maps an existing FIFO for writing.
func OpenWriter(path string) (*Writer, error) {
	r, err := openRing(path, os.O_RDWR, syscall.PROT_READ|syscall.PROT_WRITE)
	if err != nil {
		return nil, err
	}
	identity, err := newIdentity(path)
	if err != nil {
		r.Close()
		return nil, err
	}
	w := &Writer{ring: r, identity: identity}
	w.dropInherited()
	return w, nil
}

// Close unmaps the FIFO. The file stays, remove it with os.Remove.
func (w *Writer) Close() error {
	return errors.Join(w.ring.Close(), w.identity.close())
}

// Publish appends a message and returns its position in the FIFO.
//
// It never waits for readers. It waits only if the slot still belongs to a
// writer that is a full lap behind. If that writer is dead, Publish takes the
// slot away from it.
func (w *Writer) Publish(message []byte) (uint64, error) {
	if len(message) > w.maxMessage {
		return 0, ErrTooLarge
	}
	if w.file.tail.Load() >= maxPosition-maxOwner {
		return 0, ErrExhausted
	}
	position := w.claim()
	w.fill(position, message)
	w.commit(position)
	return position, nil
}

// claim takes the next slot and marks it allocated, but not ready.
func (w *Writer) claim() uint64 {
	for {
		position := w.file.tail.Add(1) - 1
		if w.mark(position) {
			return position
		}
	}
}

// mark puts the name of this writer on a slot that it got from the tail. It
// fails if the writer was so slow that recovery has given the position up. This
// is harmless, nothing is written yet: take another position.
func (w *Writer) mark(position uint64) bool {
	header := w.slot(position).header
	sequence := position + 1
	mine := makeHeader(sequence, w.identity.owner, allocated)
	var waitingSince time.Time
	var stalled uint64
	for spins := 1; ; spins++ {
		current := header.Load()
		if headerSequence(current) >= sequence {
			return false
		}
		if w.nextPosition(position, current) == position {
			// The owner from the previous lap has finished.
			if header.CompareAndSwap(current, mine) {
				return true
			}
			continue
		}
		if spins%spinsPerYield != 0 {
			continue
		}
		runtime.Gosched()
		if now := time.Now(); waitingSince.IsZero() || current != stalled {
			waitingSince, stalled = now, current
		} else if now.Sub(waitingSince) > stallTimeout {
			w.abandon(position, current)
			waitingSince = now
		}
	}
}

// nextPosition tells which position a slot is waiting for. While an owner is
// filling the slot, it is the position of that owner.
func (r *ring) nextPosition(position, header uint64) uint64 {
	sequence := headerSequence(header)
	switch {
	case sequence == 0: // never used
		return position & (r.capacity - 1)
	case header&ready == 0:
		return sequence - 1
	}
	return sequence - 1 + r.capacity
}

// fill copies the message. A slow reader can be copying the same slot right
// now. It will notice the new header and throw its copy away.
func (w *Writer) fill(position uint64, message []byte) {
	s := w.slot(position)
	s.size.Store(uint64(len(message)))
	store(s.payload, message)
}

// commit hands the slot over to the readers. A plain store is enough: nobody
// else touches a slot that belongs to a live writer.
func (w *Writer) commit(position uint64) {
	w.slot(position).header.Store(makeHeader(position+1, w.identity.owner, allocated|ready))
}

// Status is the result of Reader.Read.
type Status int

const (
	// OK means that Read returned a message.
	OK Status = iota
	// Empty means that nobody has marked the next slot yet.
	Empty
	// Allocated means that a writer owns the next slot and has not finished.
	// If this lasts, the writer is stuck or dead, see Writer.Recover.
	Allocated
	// Lapped means that the reader was too slow and lost messages. Read has
	// already moved the reader forward, see Lost.
	Lapped
)

func (s Status) String() string {
	switch s {
	case OK:
		return "ok"
	case Empty:
		return "empty"
	case Allocated:
		return "allocated"
	case Lapped:
		return "lapped"
	}
	return fmt.Sprintf("Status(%d)", int(s))
}

// Reader follows the FIFO with a private cursor. The mapping is read-only, a
// reader cannot damage the FIFO. A Reader is not safe for concurrent use, open
// one for each goroutine.
type Reader struct {
	*ring
	cursor    uint64
	lost      uint64
	abandoned uint64
}

// OpenReader maps an existing FIFO for reading. The reader starts at the tail
// and sees only new messages. Call Rewind to start with the old ones.
func OpenReader(path string) (*Reader, error) {
	r, err := openRing(path, os.O_RDONLY, syscall.PROT_READ)
	if err != nil {
		return nil, err
	}
	return &Reader{ring: r, cursor: r.file.tail.Load()}, nil
}

// Rewind moves the reader to the oldest message that is still in the ring.
func (r *Reader) Rewind() {
	r.cursor = 0
	if tail := r.file.tail.Load(); tail > r.capacity {
		r.cursor = tail - r.capacity
	}
}

// Position is the position of the next message to read.
func (r *Reader) Position() uint64 { return r.cursor }

// Lost is the number of positions this reader missed because it was lapped.
func (r *Reader) Lost() uint64 { return r.lost }

// Abandoned is the number of positions this reader stepped over because their
// writer died, or was given up by recovery, before it published a message.
func (r *Reader) Abandoned() uint64 { return r.abandoned }

// Read copies the next message into buffer and returns it. It never blocks. If
// the buffer is smaller than MaxMessage, Read allocates a new one. The returned
// message is valid only with status OK.
func (r *Reader) Read(buffer []byte) ([]byte, Status) {
	for {
		header := r.slot(r.cursor).header.Load()
		switch sequence, expected := headerSequence(header), r.cursor+1; {
		case sequence < expected:
			return nil, Empty
		case sequence > expected:
			return nil, r.skipLost()
		case header&ready == 0:
			return nil, Allocated
		case header&abandoned != 0:
			r.cursor++
			r.abandoned++
		default:
			return r.copyMessage(header, buffer)
		}
	}
}

func (r *Reader) copyMessage(before uint64, buffer []byte) ([]byte, Status) {
	s := r.slot(r.cursor)
	size := s.size.Load()
	if size > uint64(r.maxMessage) { // cannot happen unless the file is damaged
		size = uint64(r.maxMessage)
	}
	if cap(buffer) < int(size) {
		buffer = make([]byte, r.maxMessage)
	}
	message := buffer[:size]
	load(message, s.payload)

	// If a writer has taken the slot meanwhile, the copy is a mix of two messages.
	if s.header.Load() != before {
		return nil, r.skipLost()
	}
	r.cursor++
	return message, OK
}

// skipLost moves a lapped reader to the middle of the ring. The oldest message
// would be a bad choice: it is the next one to be overwritten.
func (r *Reader) skipLost() Status {
	next := r.file.tail.Load() - r.capacity/2
	r.lost += next - r.cursor
	r.cursor = next
	return Lapped
}
