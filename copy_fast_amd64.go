//go:build (linux || darwin) && sharedfifo_fastcopy

package sharedfifo

import (
	"sync/atomic"
	"unsafe"
)

// The plain copy is several times faster. When a writer overwrites a slot that
// a slow reader is copying, this is a data race, and the Go memory model gives
// no promises. It relies on two facts outside of the model: x86 does not reorder
// the copy with the accesses to the slot header around it, and neither does the
// compiler. The reader checks the header after the copy, as always, and throws a
// mixed copy away. Do not extend this to ARM, where the first fact is not true.

func store(payload []atomic.Uint64, message []byte) {
	copy(payloadBytes(payload, len(message)), message)
}

func load(message []byte, payload []atomic.Uint64) {
	copy(message, payloadBytes(payload, len(message)))
}

func payloadBytes(payload []atomic.Uint64, size int) []byte {
	return unsafe.Slice((*byte)(unsafe.Pointer(&payload[0])), size)
}
