//go:build linux || darwin

package sharedfifo

import "time"

// Recover steps over the holes that dead writers have left, so that readers and
// writers can go on. It returns the number of positions it gave up. Call it from
// time to time in any process that has a Writer, or when a reader reports
// Allocated or Empty for too long. It is safe to call it at any time, from many
// processes at once.
//
// There are two kinds of holes:
//
// A writer died while it was filling a slot. Recover gives the slot up only if
// the owner is gone. The operating system tells: every writer holds a lock on
// the file, and loses it when its process ends, whatever the reason. A writer
// that is alive but stuck keeps its slot, because it can wake up and go on
// writing. This needs Linux.
//
// A writer died after it moved the tail, but before it marked the slot. Nobody
// knows who it was, so Recover waits for the grace period and then gives the
// position up. A mistake is harmless: a writer that was only slow finds out
// before it writes anything, and takes another position. A few milliseconds are
// enough. Recover does not sleep if there are no such positions.
func (w *Writer) Recover(grace time.Duration) int {
	total := 0
	for {
		count := w.recoverOnce(grace)
		if count == 0 {
			return total
		}
		total += count // there can be another hole in the same slot, a lap later
	}
}

func (w *Writer) recoverOnce(grace time.Duration) int {
	type suspect struct{ position, header uint64 }
	var unmarked []suspect
	count := 0
	tail := w.file.tail.Load()
	for i := uint64(0); i < w.capacity && i < tail; i++ {
		header := w.slot(i).header.Load()
		switch {
		case w.nextPosition(i, header) >= tail: // up to date
		case header&(allocated|ready) == allocated:
			if w.abandon(i, header) {
				count++
			}
		default:
			unmarked = append(unmarked, suspect{i, header})
		}
	}
	if len(unmarked) == 0 {
		return count
	}
	time.Sleep(grace)
	for _, s := range unmarked {
		if w.abandon(s.position, s.header) {
			count++
		}
	}
	return count
}

// abandon gives up the position that a slot is waiting for. The caller has seen
// this header for a while. If it has changed, there is nothing to repair.
func (w *Writer) abandon(position, header uint64) bool {
	if header&(allocated|ready) == allocated && w.identity.alive(headerOwner(header)) {
		return false
	}
	sequence := w.nextPosition(position, header) + 1
	return w.slot(position).header.CompareAndSwap(header, makeHeader(sequence, 0, allocated|ready|abandoned))
}

// dropInherited gives up the slots of a dead writer that had the same number.
// Nobody else can do it any more: from now on the number belongs to a live
// writer.
func (w *Writer) dropInherited() {
	if w.identity.owner == unknownOwner {
		return
	}
	for i := uint64(0); i < w.capacity; i++ {
		header := w.slot(i).header.Load()
		if header&(allocated|ready) == allocated && headerOwner(header) == w.identity.owner {
			w.slot(i).header.CompareAndSwap(header, header|ready|abandoned)
		}
	}
}
