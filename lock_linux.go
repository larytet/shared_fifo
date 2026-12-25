package sharedfifo

import (
	"errors"
	"io"
	"os"
	"syscall"
)

const (
	unknownOwner = 0

	// Open file description locks, see fcntl(2). Unlike the older kinds of
	// locks they work between two Writers of one process, and closing another
	// descriptor of the same file does not drop them.
	fcntlGetLock = 36 // F_OFD_GETLK
	fcntlSetLock = 37 // F_OFD_SETLK

	// The locks are on bytes far behind the end of the file.
	lockOffset = 1 << 62
)

// identity is the number of a writer, and the lock that proves that the writer
// is alive. The kernel releases the lock when the process ends. This works
// between containers too, where process numbers mean nothing.
type identity struct {
	owner uint64
	file  *os.File
}

func ownerLock(owner uint64) *syscall.Flock_t {
	return &syscall.Flock_t{Type: syscall.F_WRLCK, Whence: io.SeekStart, Start: lockOffset + int64(owner), Len: 1}
}

func fcntlLock(file *os.File, command int, lock *syscall.Flock_t) error {
	for {
		err := syscall.FcntlFlock(file.Fd(), command, lock)
		if !errors.Is(err, syscall.EINTR) {
			return err
		}
	}
}

// newIdentity takes the first free number.
func newIdentity(path string) (identity, error) {
	file, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		return identity{}, err
	}
	for owner := uint64(unknownOwner + 1); owner <= maxOwner; owner++ {
		err := fcntlLock(file, fcntlSetLock, ownerLock(owner))
		if err == nil {
			return identity{owner, file}, nil
		}
		if !errors.Is(err, syscall.EAGAIN) && !errors.Is(err, syscall.EACCES) {
			file.Close()
			return identity{}, os.NewSyscallError("fcntl", err)
		}
	}
	file.Close()
	return identity{}, ErrTooManyWriters
}

// alive tells if a writer exists. When in doubt, it does.
func (i identity) alive(owner uint64) bool {
	if owner == i.owner || owner == unknownOwner {
		return true
	}
	lock := ownerLock(owner)
	if err := fcntlLock(i.file, fcntlGetLock, lock); err != nil {
		return true
	}
	return lock.Type != syscall.F_UNLCK
}

func (i identity) close() error {
	if err := i.file.Close(); err != nil && !errors.Is(err, os.ErrClosed) {
		return err
	}
	return nil
}
