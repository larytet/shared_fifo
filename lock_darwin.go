package sharedfifo

const unknownOwner = 0

// identity is not implemented: a writer is always considered alive.
type identity struct{ owner uint64 }

func newIdentity(string) (identity, error) { return identity{unknownOwner}, nil }

func (identity) alive(uint64) bool { return true }

func (identity) close() error { return nil }
