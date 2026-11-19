package raft

import (
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
)

var (
	// ErrNotLeader: only the leader accepts proposals and reads.
	ErrNotLeader = errors.New("raft: not the leader")
	// ErrNotReady: a new leader can't serve ReadIndex until its no-op entry
	// commits, because until then it doesn't know the commit index.
	ErrNotReady = errors.New("raft: leader has not committed an entry in its term yet")
)

// Config configures a Node.
type Config struct {
	ID    int
	Peers []int // every voting member, including ID
	// ElectionTick: the election timeout is drawn uniformly from
	// [ElectionTick, 2*ElectionTick) ticks, re-drawn at every reset.
	ElectionTick  int
	HeartbeatTick int
	// MaxEntriesPerMsg caps an AppendEntries batch. 0 means 64.
	MaxEntriesPerMsg int
	// CompactKeep is how many entries to keep in the log behind a
	// snapshot, so followers that are slightly behind catch up from the
	// log instead of receiving the whole snapshot.
	CompactKeep uint64
	// CheckQuorum makes a leader step down if it hasn't heard from a quorum
	// within an election timeout, so a partitioned leader stops accepting work.
	CheckQuorum bool
	Storage     Storage
	Rand        *rand.Rand
	Bugs        Bugs
}

type readReq struct {
	ctx   uint64
	index uint64
	seq   uint64
}

// Node is one Raft participant. It is not safe for concurrent use; the
// driver serializes every call.
type Node struct {
	cfg     Config
	id      int
	peers   []int // sorted, excluding id
	storage Storage
	rnd     *rand.Rand

	term uint64
	vote int
	role Role
	lead int

	// ents[0] is a sentinel holding the index and term of the last entry
	// dropped from the log; real entries follow it. With CompactKeep > 0
	// the log keeps entries behind the snapshot (sentinel <= snap.Index),
	// so a follower a little behind gets entries, not the whole snapshot.
	ents        []Entry
	snap        Snapshot
	commit      uint64
	applied     uint64
	pendingSnap *Snapshot

	electionElapsed  int
	heartbeatElapsed int
	randTimeout      int

	votes     map[int]bool
	next      map[int]uint64
	match     map[int]uint64
	active    map[int]bool
	termStart uint64

	hbSeq      uint64
	ackSeq     map[int]uint64
	snapSentAt map[int]int // follower -> tick a snapshot was last sent
	ticks      int
	reads      []readReq
	readStates []ReadState

	msgs []Message

	// Counters for metrics.
	ElectionsStarted uint64
	UnknownSenders   uint64 // messages dropped because the sender isn't a peer
	StaleRejections  uint64 // AppendEntries rejections ignored as out of date
	SnapshotsSent    uint64
}

// NewNode restores a node from its storage.
func NewNode(cfg Config) (*Node, error) {
	if cfg.ElectionTick <= cfg.HeartbeatTick || cfg.HeartbeatTick <= 0 {
		return nil, fmt.Errorf("raft: need 0 < HeartbeatTick < ElectionTick")
	}
	if cfg.MaxEntriesPerMsg == 0 {
		cfg.MaxEntriesPerMsg = 64
	}
	if cfg.Rand == nil {
		cfg.Rand = rand.New(rand.NewPCG(uint64(cfg.ID), 0x5eed))
	}
	seen := map[int]bool{}
	for _, p := range cfg.Peers {
		if p <= 0 || seen[p] {
			return nil, fmt.Errorf("raft: bad peer list %v", cfg.Peers)
		}
		seen[p] = true
	}
	if !seen[cfg.ID] {
		return nil, fmt.Errorf("raft: node %d is not in its own peer list %v", cfg.ID, cfg.Peers)
	}
	hs, snap, ents, err := cfg.Storage.Load()
	if err != nil {
		return nil, err
	}
	n := &Node{cfg: cfg, id: cfg.ID, storage: cfg.Storage, rnd: cfg.Rand}
	for _, p := range cfg.Peers {
		if p != cfg.ID {
			n.peers = append(n.peers, p)
		}
	}
	slices.Sort(n.peers)
	n.ents = []Entry{{Index: snap.Index, Term: snap.Term}}
	if len(ents) > 0 && ents[0].Index <= snap.Index {
		// Entries retained behind the snapshot: use them if they reach
		// the snapshot with the right term, otherwise ignore them.
		if i := snap.Index - ents[0].Index; i < uint64(len(ents)) && ents[i].Term == snap.Term {
			n.ents = []Entry{{Index: ents[0].Index, Term: ents[0].Term}}
			ents = ents[1:]
		}
	}
	for _, e := range ents {
		if e.Index > n.lastIndex() {
			if e.Index != n.lastIndex()+1 {
				return nil, fmt.Errorf("raft: stored log has a gap at %d", e.Index)
			}
			n.ents = append(n.ents, e)
		}
	}
	n.snap = snap
	n.commit, n.applied = snap.Index, snap.Index
	if snap.Index > 0 {
		s := snap
		n.pendingSnap = &s
	}
	n.term, n.vote = hs.Term, hs.Vote
	n.role = Follower
	n.resetElection()
	return n, nil
}

// ---- accessors ----

func (n *Node) ID() int                         { return n.id }
func (n *Node) Term() uint64                    { return n.term }
func (n *Node) Role() Role                      { return n.role }
func (n *Node) Leader() int                     { return n.lead }
func (n *Node) CommitIndex() uint64             { return n.commit }
func (n *Node) AppliedIndex() uint64            { return n.applied }
func (n *Node) LastIndex() uint64               { return n.lastIndex() }
func (n *Node) SnapshotIndex() uint64           { return n.snap.Index }
func (n *Node) Vote() int                       { return n.vote }
func (n *Node) quorum() int                     { return (len(n.peers)+1)/2 + 1 }
func (n *Node) lastIndex() uint64               { return n.ents[len(n.ents)-1].Index }
func (n *Node) lastTerm() uint64                { return n.ents[len(n.ents)-1].Term }
func (n *Node) LogTerm(i uint64) (uint64, bool) { return n.termAt(i) }

func (n *Node) termAt(i uint64) (uint64, bool) {
	off := n.ents[0].Index
	if i < off || i > n.lastIndex() {
		return 0, false
	}
	return n.ents[i-off].Term, true
}

// slice returns a copy of entries [lo, hi).
func (n *Node) slice(lo, hi uint64) []Entry {
	off := n.ents[0].Index
	return append([]Entry(nil), n.ents[lo-off:hi-off]...)
}

// ---- outputs ----

// Messages returns and clears the outbox. The caller must Sync storage first.
func (n *Node) Messages() []Message {
	m := n.msgs
	n.msgs = nil
	return m
}

// TakeSnapshot returns a snapshot the state machine must restore before
// applying any further entries, or nil.
func (n *Node) TakeSnapshot() *Snapshot {
	s := n.pendingSnap
	n.pendingSnap = nil
	return s
}

// TakeCommitted returns entries that are committed but not yet handed out,
// and marks them applied.
func (n *Node) TakeCommitted() []Entry {
	if n.commit <= n.applied {
		return nil
	}
	ents := n.slice(n.applied+1, n.commit+1)
	n.applied = n.commit
	return ents
}

// TakeReadStates returns reads whose leadership check has passed.
func (n *Node) TakeReadStates() []ReadState {
	r := n.readStates
	n.readStates = nil
	return r
}

// ---- inputs ----

// Tick advances logical time by one tick.
func (n *Node) Tick() {
	n.ticks++
	switch n.role {
	case Leader:
		n.heartbeatElapsed++
		n.electionElapsed++
		if n.electionElapsed >= n.cfg.ElectionTick {
			n.electionElapsed = 0
			if n.cfg.CheckQuorum {
				act := 1
				for _, p := range n.peers {
					if n.active[p] {
						act++
					}
				}
				if act < n.quorum() {
					n.becomeFollower(n.term, 0)
					return
				}
				clear(n.active)
			}
		}
		if n.heartbeatElapsed >= n.cfg.HeartbeatTick {
			n.heartbeatElapsed = 0
			n.bcastAppend()
		}
	default:
		n.electionElapsed++
		if n.electionElapsed >= n.randTimeout {
			n.campaign()
		}
	}
}

// Propose appends commands to the leader's log and returns the index of the
// first one.
func (n *Node) Propose(data ...[]byte) (uint64, uint64, error) {
	if n.role != Leader {
		return 0, 0, ErrNotLeader
	}
	first := n.lastIndex() + 1
	ents := make([]Entry, len(data))
	for i, d := range data {
		ents[i] = Entry{Term: n.term, Index: first + uint64(i), Type: EntryNormal, Data: d}
	}
	n.appendLocal(ents)
	n.bcastAppend()
	n.maybeCommit()
	return first, n.term, nil
}

// ReadIndex registers linearizable reads. Each ctx comes back in a ReadState
// once a quorum has confirmed this node is still leader after the call.
func (n *Node) ReadIndex(ctxs ...uint64) error {
	if n.role != Leader {
		return ErrNotLeader
	}
	if n.commit < n.termStart {
		return ErrNotReady
	}
	if n.quorum() == 1 {
		for _, c := range ctxs {
			n.readStates = append(n.readStates, ReadState{Ctx: c, Index: n.commit})
		}
		return nil
	}
	n.hbSeq++
	for _, c := range ctxs {
		n.reads = append(n.reads, readReq{ctx: c, index: n.commit, seq: n.hbSeq})
	}
	n.bcastAppend()
	return nil
}

// Compact records a snapshot of the state machine as of index (which must
// be applied) and drops the log up to it.
func (n *Node) Compact(index uint64, data []byte) error {
	if index > n.applied {
		return fmt.Errorf("raft: compact %d beyond applied %d", index, n.applied)
	}
	if index <= n.snap.Index {
		return nil
	}
	t, _ := n.termAt(index)
	n.snap = Snapshot{Index: index, Term: t, Data: data}
	// Drop the log only up to index-CompactKeep.
	cut := n.ents[0].Index
	if index > n.cfg.CompactKeep {
		cut = max(cut, index-n.cfg.CompactKeep)
	}
	if cut > n.ents[0].Index {
		off := n.ents[0].Index
		ct, _ := n.termAt(cut)
		rest := n.ents[cut-off+1:]
		n.ents = append([]Entry{{Index: cut, Term: ct}}, rest...)
	}
	n.must(n.storage.SaveSnapshot(n.snap, n.ents[0].Index+1))
	return nil
}

// Step processes one incoming message.
func (n *Node) Step(m Message) {
	if !slices.Contains(n.peers, m.From) {
		// A sender outside our configuration means the cluster's peer lists
		// disagree. Never let it influence us; count it so it alerts.
		n.UnknownSenders++
		return
	}
	switch {
	case m.Term > n.term && m.Type == MsgVote:
		// Adopt the term, but only a granted vote resets the election
		// timer (Raft Figure 2). Resetting it on a refused vote let a
		// lagging node that can never win keep the up-to-date node from
		// ever campaigning: 7 failed elections, 3.4 s without a leader, in
		// the demo (docs/dev-notes/slow-failover.md).
		elapsed, timeout := n.electionElapsed, n.randTimeout
		n.becomeFollower(m.Term, 0)
		if !n.handleVote(m) {
			n.electionElapsed, n.randTimeout = elapsed, timeout
		}
		return
	case m.Term > n.term:
		lead := 0
		if m.Type == MsgApp || m.Type == MsgSnap {
			lead = m.From
		}
		n.becomeFollower(m.Term, lead)
	case m.Term < n.term:
		// Tell a stale leader or candidate about the newer term.
		switch m.Type {
		case MsgApp, MsgSnap:
			n.send(Message{Type: MsgAppResp, To: m.From})
		case MsgVote:
			n.send(Message{Type: MsgVoteResp, To: m.From})
		}
		return
	}

	switch m.Type {
	case MsgVote:
		n.handleVote(m)
	case MsgVoteResp:
		if n.role == Candidate {
			n.handleVoteResp(m)
		}
	case MsgApp, MsgSnap:
		if n.role != Follower {
			n.becomeFollower(n.term, m.From)
		}
		n.lead = m.From
		n.electionElapsed = 0
		if m.Type == MsgApp {
			n.handleAppend(m)
		} else {
			n.handleSnapshot(m)
		}
	case MsgAppResp:
		if n.role == Leader {
			n.handleAppResp(m)
		}
	}
}

// ---- role transitions ----

func (n *Node) resetElection() {
	n.electionElapsed = 0
	n.heartbeatElapsed = 0
	n.randTimeout = n.cfg.ElectionTick + n.rnd.IntN(n.cfg.ElectionTick)
}

func (n *Node) setTerm(t uint64) {
	if t != n.term {
		n.term = t
		n.vote = 0
		n.persistHardState()
	}
}

func (n *Node) persistHardState() {
	n.must(n.storage.SetHardState(HardState{Term: n.term, Vote: n.vote}))
}

func (n *Node) becomeFollower(term uint64, lead int) {
	n.setTerm(term)
	n.role = Follower
	n.lead = lead
	n.reads = nil
	n.resetElection()
}

func (n *Node) campaign() {
	n.role = Candidate
	n.setTerm(n.term + 1)
	n.vote = n.id
	n.persistHardState()
	n.lead = 0
	n.votes = map[int]bool{n.id: true}
	n.reads = nil
	n.ElectionsStarted++
	n.resetElection()
	if n.quorum() == 1 {
		n.becomeLeader()
		return
	}
	for _, p := range n.peers {
		n.send(Message{Type: MsgVote, To: p, LastIndex: n.lastIndex(), LastTerm: n.lastTerm()})
	}
}

func (n *Node) becomeLeader() {
	n.role = Leader
	n.lead = n.id
	n.next = map[int]uint64{}
	n.match = map[int]uint64{}
	n.active = map[int]bool{}
	n.ackSeq = map[int]uint64{}
	n.snapSentAt = map[int]int{}
	for _, p := range n.peers {
		n.next[p] = n.lastIndex() + 1
	}
	n.resetElection()
	// The no-op lets the leader commit (and so learn the commit index for)
	// entries from earlier terms, which it may not commit by counting.
	if n.cfg.Bugs.SkipNoop {
		n.termStart = n.lastIndex() + 1
	} else {
		n.appendLocal([]Entry{{Term: n.term, Index: n.lastIndex() + 1, Type: EntryNoop}})
		n.termStart = n.lastIndex()
	}
	n.bcastAppend()
	n.maybeCommit()
}

// ---- RPC handlers ----

func (n *Node) handleVote(m Message) bool {
	canVote := n.vote == m.From || (n.vote == 0 && n.lead == 0)
	upToDate := m.LastTerm > n.lastTerm() ||
		(m.LastTerm == n.lastTerm() && m.LastIndex >= n.lastIndex())
	if n.cfg.Bugs.VoteIgnoresLog {
		upToDate = true
	}
	grant := canVote && upToDate
	if grant {
		n.vote = m.From
		n.persistHardState()
		n.electionElapsed = 0
	}
	n.send(Message{Type: MsgVoteResp, To: m.From, Granted: grant})
	return grant
}

func (n *Node) handleVoteResp(m Message) {
	n.votes[m.From] = m.Granted
	yes, no := 0, 0
	for _, g := range n.votes {
		if g {
			yes++
		} else {
			no++
		}
	}
	if yes >= n.quorum() {
		n.becomeLeader()
	} else if no >= n.quorum() {
		n.becomeFollower(n.term, 0)
	}
}

func (n *Node) handleAppend(m Message) {
	resp := Message{Type: MsgAppResp, To: m.From, Seq: m.Seq}
	snapIdx := n.ents[0].Index
	prev, prevTerm, ents := m.PrevIndex, m.PrevTerm, m.Entries

	if prev < snapIdx {
		// Everything up to snapIdx is committed and compacted here, so it
		// matches the leader. Skip that part of the batch.
		skip := 0
		for skip < len(ents) && ents[skip].Index <= snapIdx {
			skip++
		}
		if skip == len(ents) {
			resp.Success = true
			resp.Match = prev + uint64(len(ents))
			n.send(resp)
			return
		}
		prev, prevTerm = ents[skip-1].Index, ents[skip-1].Term
		ents = ents[skip:]
	}

	t, ok := n.termAt(prev)
	if !ok || t != prevTerm {
		if prev > n.lastIndex() {
			resp.Hint = n.lastIndex() + 1
		} else {
			// Skip back over our whole conflicting term in one round trip.
			hint := prev
			for hint-1 > snapIdx && hint-1 > n.commit {
				if tt, _ := n.termAt(hint - 1); tt != t {
					break
				}
				hint--
			}
			resp.Hint = hint
		}
		n.send(resp)
		return
	}

	for i, e := range ents {
		if e.Index <= n.lastIndex() {
			if tt, _ := n.termAt(e.Index); tt == e.Term {
				continue
			}
			if e.Index <= n.commit {
				panic(fmt.Sprintf("raft: node %d told to overwrite committed entry %d (term %d) with term %d",
					n.id, e.Index, mustTerm(n.termAt(e.Index)), e.Term))
			}
			n.ents = n.ents[:e.Index-n.ents[0].Index]
		}
		n.appendLocal(append([]Entry(nil), ents[i:]...))
		break
	}

	match := prev + uint64(len(ents))
	if c := min(m.Commit, match); c > n.commit {
		n.commit = c
	}
	resp.Success = true
	resp.Match = match
	n.send(resp)
}

func mustTerm(t uint64, _ bool) uint64 { return t }

func (n *Node) handleSnapshot(m Message) {
	s := *m.Snap
	resp := Message{Type: MsgAppResp, To: m.From, Seq: m.Seq, Success: true, Match: s.Index}
	if s.Index <= n.commit {
		n.send(resp)
		return
	}
	if t, ok := n.termAt(s.Index); ok && t == s.Term {
		off := n.ents[0].Index
		rest := n.ents[s.Index-off+1:]
		n.ents = append([]Entry{{Index: s.Index, Term: s.Term}}, rest...)
	} else {
		n.ents = []Entry{{Index: s.Index, Term: s.Term}}
	}
	n.snap = s
	n.commit = s.Index
	if n.applied < s.Index {
		n.applied = s.Index
		n.pendingSnap = &s
	}
	n.must(n.storage.SaveSnapshot(s, s.Index+1))
	n.send(resp)
}

func (n *Node) handleAppResp(m Message) {
	from := m.From
	n.active[from] = true
	if m.Seq > n.ackSeq[from] {
		n.ackSeq[from] = m.Seq
	}
	if m.Success {
		if m.Match > n.match[from] {
			n.match[from] = m.Match
		}
		if n.next[from] < n.match[from]+1 {
			n.next[from] = n.match[from] + 1
		}
		if n.maybeCommit() {
			n.bcastAppend()
		} else if n.next[from] <= n.lastIndex() {
			n.sendAppend(from)
		}
	} else {
		hint := m.Hint
		if hint <= n.match[from] {
			// The follower already acknowledged everything below hint, so
			// this rejection is stale: an answer to an older request,
			// reordered or duplicated. Ignore it and DON'T resend. Answering
			// it (the old code clamped next to match+1 and resent) creates a
			// request/rejection loop that never ends if the follower really
			// did lose acknowledged entries, and every duplicate forks
			// another loop (docs/postmortems/2026-11-19-bug-hunt-memory-runaway.md).
			n.StaleRejections++
			n.advanceReads()
			return
		}
		n.next[from] = min(hint, n.lastIndex()+1)
		n.sendAppend(from)
	}
	n.advanceReads()
}

// ---- leader helpers ----

func (n *Node) appendLocal(ents []Entry) {
	n.ents = append(n.ents, ents...)
	n.must(n.storage.Append(ents))
}

func (n *Node) maybeCommit() bool {
	if n.role != Leader {
		return false
	}
	ms := []uint64{n.lastIndex()}
	for _, p := range n.peers {
		ms = append(ms, n.match[p])
	}
	slices.Sort(ms)
	slices.Reverse(ms)
	mci := ms[n.quorum()-1]
	if mci <= n.commit {
		return false
	}
	if t, _ := n.termAt(mci); t != n.term && !n.cfg.Bugs.CommitPrevTerm {
		// Raft §5.4.2: never commit an earlier term's entry by counting.
		return false
	}
	n.commit = mci
	return true
}

func (n *Node) bcastAppend() {
	for _, p := range n.peers {
		n.sendAppend(p)
	}
}

func (n *Node) sendAppend(to int) {
	next := n.next[to]
	if next < 1 {
		next = 1
	}
	prev := next - 1
	prevTerm, ok := n.termAt(prev)
	if !ok {
		// The follower needs entries we've compacted away. A snapshot can
		// be large, so send it at most every 2 heartbeats per follower
		// rather than on every heartbeat and every reply
		// (docs/postmortems/2026-11-19-snapshot-storm.md).
		if last, sent := n.snapSentAt[to]; sent && n.ticks-last < 2*n.cfg.HeartbeatTick {
			return
		}
		n.snapSentAt[to] = n.ticks
		n.SnapshotsSent++
		s := n.snap
		n.send(Message{Type: MsgSnap, To: to, Snap: &s, Seq: n.hbSeq})
		return
	}
	hi := min(n.lastIndex()+1, next+uint64(n.cfg.MaxEntriesPerMsg))
	var ents []Entry
	if next <= n.lastIndex() {
		ents = n.slice(next, hi)
	}
	n.send(Message{Type: MsgApp, To: to, PrevIndex: prev, PrevTerm: prevTerm,
		Entries: ents, Commit: n.commit, Seq: n.hbSeq})
}

func (n *Node) advanceReads() {
	for len(n.reads) > 0 {
		r := n.reads[0]
		acks := 1
		for _, p := range n.peers {
			if n.ackSeq[p] >= r.seq {
				acks++
			}
		}
		if acks < n.quorum() {
			return
		}
		n.readStates = append(n.readStates, ReadState{Ctx: r.ctx, Index: r.index})
		n.reads = n.reads[1:]
	}
}

func (n *Node) send(m Message) {
	m.From = n.id
	m.Term = n.term
	n.msgs = append(n.msgs, m)
}

func (n *Node) must(err error) {
	if err != nil {
		panic(fmt.Sprintf("raft: node %d storage: %v", n.id, err))
	}
}
