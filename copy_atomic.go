//go:build (linux || darwin) && !(amd64 && sharedfifo_fastcopy)

package sharedfifo

import (
	"encoding/binary"
	"sync/atomic"
)

// A writer can overwrite a slot while a slow reader is copying it. With atomic
// words this is not a data race.

func store(payload []atomic.Uint64, message []byte) {
	word := 0
	for ; len(message) >= wordSize; word++ {
		payload[word].Store(binary.NativeEndian.Uint64(message))
		message = message[wordSize:]
	}
	if len(message) > 0 {
		var last [wordSize]byte
		copy(last[:], message)
		payload[word].Store(binary.NativeEndian.Uint64(last[:]))
	}
}

func load(message []byte, payload []atomic.Uint64) {
	word := 0
	for ; len(message) >= wordSize; word++ {
		binary.NativeEndian.PutUint64(message, payload[word].Load())
		message = message[wordSize:]
	}
	if len(message) > 0 {
		var last [wordSize]byte
		binary.NativeEndian.PutUint64(last[:], payload[word].Load())
		copy(message, last[:])
	}
}
