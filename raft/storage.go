package raft

import "fmt"

// Storage persists a node's hard state, log and latest snapshot.
//
// Writes may be buffered; nothing counts as durable until Sync returns. The
// driver must call Sync before sending any message the node produced, because
// a vote or an AppendEntries acknowledgement is a promise about disk state.
type Storage interface {
	// Load returns everything that was durable at the last Sync.
	Load() (HardState, Snapshot, []Entry, error)
	SetHardState(HardState) error
	// Append writes ents, replacing any stored entries with index >= ents[0].Index.
	Append(ents []Entry) error
	// SaveSnapshot stores snap and discards entries below keepFrom
	// (keepFrom <= snap.Index+1). If the stored entry at snap.Index has a
	// different term, all entries are dropped.
	SaveSnapshot(snap Snapshot, keepFrom uint64) error
	Sync() error
}

// memState is one copy of everything a Storage holds.
type memState struct {
	hs   HardState
	snap Snapshot
	ents []Entry
}

func (s memState) clone() memState {
	c := s
	c.ents = append([]Entry(nil), s.ents...)
	return c
}

// MemStorage is an in-memory Storage that models fsync: it keeps a volatile
// copy (what the process has written) and a durable copy (what had been
// synced). Crash throws the volatile copy away. The simulator uses it.
type MemStorage struct {
	vol, dur memState
	Syncs    int
}

func NewMemStorage() *MemStorage { return &MemStorage{} }

func (m *MemStorage) Load() (HardState, Snapshot, []Entry, error) {
	d := m.dur.clone()
	return d.hs, d.snap, d.ents, nil
}

func (m *MemStorage) SetHardState(hs HardState) error { m.vol.hs = hs; return nil }

func (m *MemStorage) Append(ents []Entry) error {
	if len(ents) == 0 {
		return nil
	}
	var err error
	m.vol.ents, err = spliceEntries(m.vol.snap, m.vol.ents, ents)
	return err
}

func (m *MemStorage) SaveSnapshot(snap Snapshot, keepFrom uint64) error {
	m.vol.ents = compactEntries(m.vol.ents, snap, keepFrom)
	m.vol.snap = snap
	return nil
}

func (m *MemStorage) Sync() error {
	m.dur = m.vol.clone()
	m.Syncs++
	return nil
}

// Crash discards everything written since the last Sync.
func (m *MemStorage) Crash() { m.vol = m.dur.clone() }

// spliceEntries applies Append's replace-the-suffix rule.
func spliceEntries(snap Snapshot, have, ents []Entry) ([]Entry, error) {
	first := ents[0].Index
	last := snap.Index
	if len(have) > 0 {
		last = have[len(have)-1].Index
	}
	if first > last+1 {
		return nil, fmt.Errorf("raft storage: gap: appending %d after %d", first, last)
	}
	if first <= snap.Index {
		return nil, fmt.Errorf("raft storage: append at %d overlaps snapshot %d", first, snap.Index)
	}
	keep := 0
	for keep < len(have) && have[keep].Index < first {
		keep++
	}
	out := append(have[:keep:keep], ents...)
	return out, nil
}

// compactEntries applies SaveSnapshot's rule to an entry slice.
func compactEntries(ents []Entry, snap Snapshot, keepFrom uint64) []Entry {
	keepFrom = min(keepFrom, snap.Index+1)
	for _, e := range ents {
		if e.Index == snap.Index {
			if e.Term != snap.Term {
				return nil
			}
			var out []Entry
			for _, e := range ents {
				if e.Index >= keepFrom {
					out = append(out, e)
				}
			}
			return out
		}
	}
	if len(ents) > 0 && ents[0].Index == snap.Index+1 {
		// Re-saving the snapshot the entries already follow.
		return append([]Entry(nil), ents...)
	}
	return nil
}
