// Package raft is a from-scratch implementation of the Raft consensus
// algorithm (Ongaro & Ousterhout, 2014): leader election, log replication,
// persistence, snapshots with log compaction, and ReadIndex reads.
//
// The Node is a deterministic state machine with no goroutines, timers or
// I/O of its own. The caller drives it with Tick (logical time), Step
// (incoming messages) and Propose, then collects outgoing messages and
// committed entries. That is what lets the same code run inside the
// deterministic simulator (package sim) and the real server (package server).
package raft

import "fmt"

// MsgType identifies a Raft RPC.
type MsgType uint8

const (
	MsgVote     MsgType = iota + 1 // RequestVote
	MsgVoteResp                    // RequestVote response
	MsgApp                         // AppendEntries (also the heartbeat)
	MsgAppResp                     // AppendEntries response
	MsgSnap                        // InstallSnapshot
)

func (t MsgType) String() string {
	switch t {
	case MsgVote:
		return "Vote"
	case MsgVoteResp:
		return "VoteResp"
	case MsgApp:
		return "App"
	case MsgAppResp:
		return "AppResp"
	case MsgSnap:
		return "Snap"
	}
	return fmt.Sprintf("MsgType(%d)", t)
}

// EntryType distinguishes client commands from the no-op a new leader appends.
type EntryType uint8

const (
	EntryNormal EntryType = iota
	EntryNoop
)

// Entry is one log entry.
type Entry struct {
	Term  uint64    `json:"t"`
	Index uint64    `json:"i"`
	Type  EntryType `json:"y,omitempty"`
	Data  []byte    `json:"d,omitempty"`
}

// Snapshot is the state machine's state as of Index, plus the term of Index.
type Snapshot struct {
	Index uint64 `json:"index"`
	Term  uint64 `json:"term"`
	Data  []byte `json:"data,omitempty"`
}

// HardState is what must be on disk before a node answers any RPC.
type HardState struct {
	Term uint64 `json:"term"`
	Vote int    `json:"vote"` // 0 = voted for nobody this term
}

// Message is a single RPC or RPC response. One struct for all types keeps the
// simulator's network and the HTTP transport trivial.
type Message struct {
	Type MsgType `json:"type"`
	From int     `json:"from"`
	To   int     `json:"to"`
	Term uint64  `json:"term"`

	// MsgVote: the candidate's last log position.
	LastIndex uint64 `json:"last_index,omitempty"`
	LastTerm  uint64 `json:"last_term,omitempty"`
	// MsgVoteResp
	Granted bool `json:"granted,omitempty"`

	// MsgApp
	PrevIndex uint64  `json:"prev_index,omitempty"`
	PrevTerm  uint64  `json:"prev_term,omitempty"`
	Entries   []Entry `json:"entries,omitempty"`
	Commit    uint64  `json:"commit,omitempty"`
	// MsgAppResp
	Success bool   `json:"success,omitempty"`
	Match   uint64 `json:"match,omitempty"` // on success: highest index known to match the leader
	Hint    uint64 `json:"hint,omitempty"`  // on rejection: the next index the leader should try

	// Seq is the leader's heartbeat sequence number, echoed in responses.
	// ReadIndex uses it to know a quorum heard from this leader *after* a
	// read arrived.
	Seq uint64 `json:"seq,omitempty"`

	// MsgSnap
	Snap *Snapshot `json:"snap,omitempty"`
}

func (m Message) String() string {
	return fmt.Sprintf("%s %d->%d t%d prev=%d/%d n=%d commit=%d ok=%v match=%d hint=%d seq=%d",
		m.Type, m.From, m.To, m.Term, m.PrevIndex, m.PrevTerm, len(m.Entries), m.Commit,
		m.Success || m.Granted, m.Match, m.Hint, m.Seq)
}

// Role is a node's role in the current term.
type Role uint8

const (
	Follower Role = iota
	Candidate
	Leader
)

func (r Role) String() string {
	switch r {
	case Follower:
		return "follower"
	case Candidate:
		return "candidate"
	case Leader:
		return "leader"
	}
	return "?"
}

// ReadState says a linearizable read registered with ReadIndex may be served
// once the state machine has applied Index.
type ReadState struct {
	Ctx   uint64
	Index uint64
}

// Bugs are deliberately wrong behaviours that can be switched on to prove the
// simulator and checkers catch them. All false in production.
type Bugs struct {
	// VoteIgnoresLog grants votes without the "candidate's log is at least as
	// up-to-date as mine" check (Raft §5.4.1).
	VoteIgnoresLog bool
	// CommitPrevTerm lets a leader commit an entry from an earlier term just
	// by counting replicas (the Figure 8 scenario, Raft §5.4.2).
	CommitPrevTerm bool
	// SkipNoop: a new leader doesn't append a no-op entry for its term. On
	// its own that's only slower (reads wait for the first proposal); with
	// CommitPrevTerm it widens the Figure 8 window from milliseconds to the
	// gap between client writes.
	SkipNoop bool
}
