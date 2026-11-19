package raft

import (
	"math/rand/v2"
	"testing"
)

type testCluster struct {
	nodes  map[int]*Node
	stores map[int]*MemStorage
	cut    map[int]bool // isolated nodes
}

func newTestCluster(t *testing.T, n int, bugs Bugs) *testCluster {
	t.Helper()
	c := &testCluster{nodes: map[int]*Node{}, stores: map[int]*MemStorage{}, cut: map[int]bool{}}
	var peers []int
	for i := 1; i <= n; i++ {
		peers = append(peers, i)
	}
	for _, id := range peers {
		st := NewMemStorage()
		nd, err := NewNode(Config{ID: id, Peers: peers, ElectionTick: 10, HeartbeatTick: 2,
			Storage: st, Rand: rand.New(rand.NewPCG(uint64(id), 1)), Bugs: bugs, CheckQuorum: true})
		if err != nil {
			t.Fatal(err)
		}
		c.nodes[id], c.stores[id] = nd, st
	}
	return c
}

// deliver passes messages until none are left (synchronously, in order).
func (c *testCluster) deliver() {
	for round := 0; round < 1000; round++ {
		var msgs []Message
		for id := 1; id <= len(c.nodes); id++ {
			c.stores[id].Sync()
			msgs = append(msgs, c.nodes[id].Messages()...)
		}
		if len(msgs) == 0 {
			return
		}
		for _, m := range msgs {
			if c.cut[m.From] || c.cut[m.To] {
				continue
			}
			c.nodes[m.To].Step(m)
		}
	}
}

func (c *testCluster) tickUntilLeader(t *testing.T) *Node {
	t.Helper()
	for i := 0; i < 500; i++ {
		for id := 1; id <= len(c.nodes); id++ {
			c.nodes[id].Tick()
		}
		c.deliver()
		for id := 1; id <= len(c.nodes); id++ {
			if n := c.nodes[id]; n.Role() == Leader && !c.cut[id] {
				return n
			}
		}
	}
	t.Fatal("no leader elected")
	return nil
}

func TestElectionAndReplication(t *testing.T) {
	c := newTestCluster(t, 3, Bugs{})
	l := c.tickUntilLeader(t)
	idx, _, err := l.Propose([]byte("a"), []byte("b"))
	if err != nil {
		t.Fatal(err)
	}
	c.deliver()
	for _, id := range []int{1, 2, 3} {
		c.nodes[id].Tick()
	}
	c.deliver()
	for id, n := range c.nodes {
		if n.CommitIndex() < idx+1 {
			t.Fatalf("node %d commit %d, want >= %d", id, n.CommitIndex(), idx+1)
		}
		got := n.TakeCommitted()
		if len(got) == 0 || string(got[len(got)-1].Data) != "b" {
			t.Fatalf("node %d committed %+v", id, got)
		}
	}
}

// A voter must refuse a candidate whose log is behind its own (§5.4.1);
// the injected bug grants the vote anyway.
func TestVoteRequiresUpToDateLog(t *testing.T) {
	for _, bug := range []bool{false, true} {
		c := newTestCluster(t, 3, Bugs{VoteIgnoresLog: bug})
		v := c.nodes[1]
		v.appendLocal([]Entry{{Term: 1, Index: 1}, {Term: 2, Index: 2}})
		v.setTerm(2)
		v.Step(Message{Type: MsgVote, From: 2, To: 1, Term: 3, LastIndex: 5, LastTerm: 1})
		ms := v.Messages()
		if len(ms) != 1 || ms[0].Type != MsgVoteResp {
			t.Fatalf("messages %+v", ms)
		}
		if ms[0].Granted != bug {
			t.Fatalf("bug=%v: granted=%v", bug, ms[0].Granted)
		}
	}
}

// Figure 8: a leader may not commit an entry from an earlier term because
// it's on a majority; only an entry from its own term, once replicated,
// commits it indirectly (§5.4.2).
func TestNoCommitOfEarlierTermByCounting(t *testing.T) {
	for _, bug := range []bool{false, true} {
		c := newTestCluster(t, 3, Bugs{CommitPrevTerm: bug, SkipNoop: true})
		l := c.nodes[1]
		l.appendLocal([]Entry{{Term: 2, Index: 1}})
		l.setTerm(4)
		l.becomeLeader() // SkipNoop: no entry of term 4 yet
		l.Messages()
		l.Step(Message{Type: MsgAppResp, From: 2, To: 1, Term: 4, Success: true, Match: 1})
		committed := l.CommitIndex() == 1
		if committed != bug {
			t.Fatalf("bug=%v: commit index %d", bug, l.CommitIndex())
		}
		if !bug {
			// Once an entry of term 4 reaches the majority, both commit.
			l.Propose([]byte("x"))
			l.Step(Message{Type: MsgAppResp, From: 2, To: 1, Term: 4, Success: true, Match: 2})
			if l.CommitIndex() != 2 {
				t.Fatalf("commit %d after current-term entry replicated", l.CommitIndex())
			}
		}
	}
}

// ReadIndex must not count acknowledgements to heartbeats sent before the
// read arrived: those don't prove leadership at read time.
func TestReadIndexNeedsFreshQuorum(t *testing.T) {
	c := newTestCluster(t, 3, Bugs{})
	l := c.tickUntilLeader(t)
	c.deliver()
	// Isolate the leader, then ask for a read.
	c.cut[l.ID()] = true
	old := l.hbSeq
	if err := l.ReadIndex(99); err != nil {
		t.Fatal(err)
	}
	other := 1 + l.ID()%3
	l.Step(Message{Type: MsgAppResp, From: other, To: l.ID(), Term: l.Term(), Success: true, Match: l.LastIndex(), Seq: old})
	if rs := l.TakeReadStates(); len(rs) != 0 {
		t.Fatalf("read confirmed by a stale heartbeat ack: %+v", rs)
	}
	l.Step(Message{Type: MsgAppResp, From: other, To: l.ID(), Term: l.Term(), Success: true, Match: l.LastIndex(), Seq: old + 1})
	if rs := l.TakeReadStates(); len(rs) != 1 || rs[0].Ctx != 99 {
		t.Fatalf("read not confirmed by a fresh quorum: %+v", rs)
	}
}

// A leader cut off from the majority steps down within an election timeout
// (CheckQuorum), so it stops accepting writes it can't commit.
func TestIsolatedLeaderStepsDown(t *testing.T) {
	c := newTestCluster(t, 3, Bugs{})
	l := c.tickUntilLeader(t)
	c.cut[l.ID()] = true
	for i := 0; i < 3*10; i++ {
		l.Tick()
		c.deliver()
	}
	if l.Role() == Leader {
		t.Fatal("isolated leader still thinks it leads")
	}
}

// Postmortem 2026-11-19-partial-peer-list: a node must not accept messages
// from outside its configuration, or start with a config that omits itself.
func TestUnknownSenderIgnoredAndBadConfigRejected(t *testing.T) {
	st := NewMemStorage()
	n, err := NewNode(Config{ID: 1, Peers: []int{1}, ElectionTick: 10, HeartbeatTick: 2, Storage: st})
	if err != nil {
		t.Fatal(err)
	}
	n.Step(Message{Type: MsgApp, From: 3, To: 1, Term: 5})
	if n.Term() != 0 || n.UnknownSenders != 1 {
		t.Fatalf("term %d unknown %d", n.Term(), n.UnknownSenders)
	}
	if _, err := NewNode(Config{ID: 4, Peers: []int{1, 2, 3}, ElectionTick: 10, HeartbeatTick: 2, Storage: NewMemStorage()}); err == nil {
		t.Fatal("config without self accepted")
	}
}

// A follower that's behind the leader's snapshot gets the snapshot.
func TestSnapshotCatchUp(t *testing.T) {
	c := newTestCluster(t, 3, Bugs{})
	l := c.tickUntilLeader(t)
	lag := 1 + l.ID()%3
	c.cut[lag] = true
	for i := 0; i < 20; i++ {
		l.Propose([]byte{byte(i)})
		c.deliver()
	}
	for _, n := range c.nodes {
		n.TakeCommitted()
	}
	if err := l.Compact(l.AppliedIndex(), []byte("snap")); err != nil {
		t.Fatal(err)
	}
	c.cut[lag] = false
	for i := 0; i < 5; i++ {
		l.Tick()
		c.deliver()
	}
	f := c.nodes[lag]
	s := f.TakeSnapshot()
	if s == nil || string(s.Data) != "snap" || f.CommitIndex() < s.Index {
		t.Fatalf("follower didn't install snapshot: %+v commit %d", s, f.CommitIndex())
	}
}

// A rejection at or below what the follower already acknowledged is stale
// (reordered or duplicated). The leader must ignore it without resending:
// answering it looped forever when a follower had really lost acknowledged
// entries (postmortem 2026-11-19-bug-hunt-memory-runaway).
func TestStaleRejectionIgnoredWithoutResend(t *testing.T) {
	c := newTestCluster(t, 3, Bugs{})
	l := c.tickUntilLeader(t)
	for i := 0; i < 5; i++ {
		l.Propose([]byte{byte(i)})
	}
	c.deliver()
	f := 1 + l.ID()%3
	match, next := l.match[f], l.next[f]
	if match < 4 {
		t.Fatalf("follower match %d", match)
	}
	l.Messages()
	l.Step(Message{Type: MsgAppResp, From: f, To: l.ID(), Term: l.Term(), Hint: 3})
	if ms := l.Messages(); len(ms) != 0 {
		t.Fatalf("leader answered a stale rejection: %+v", ms)
	}
	if l.match[f] != match || l.next[f] != next || l.StaleRejections != 1 {
		t.Fatalf("match %d next %d stale %d", l.match[f], l.next[f], l.StaleRejections)
	}
}

// With CompactKeep, a follower slightly behind the snapshot catches up from
// the retained log; and a follower that does need the snapshot gets it at
// most once per two heartbeats (postmortem 2026-11-19-snapshot-storm).
func TestCompactKeepAndSnapshotThrottle(t *testing.T) {
	for _, keep := range []uint64{0, 10} {
		c := newTestCluster(t, 3, Bugs{})
		for _, n := range c.nodes {
			n.cfg.CompactKeep = keep
		}
		l := c.tickUntilLeader(t)
		lag := 1 + l.ID()%3
		c.deliver()
		c.cut[lag] = true
		for i := 0; i < 5; i++ {
			l.Propose([]byte{byte(i)})
			c.deliver()
		}
		l.TakeCommitted()
		if err := l.Compact(l.AppliedIndex(), []byte("snap")); err != nil {
			t.Fatal(err)
		}
		c.cut[lag] = false
		before := l.SnapshotsSent
		for i := 0; i < 2*l.cfg.HeartbeatTick; i++ {
			l.Tick()
			c.deliver()
		}
		sent := l.SnapshotsSent - before
		if keep == 0 && sent != 1 {
			t.Fatalf("keep=0: %d snapshots sent over 2 heartbeats, want 1", sent)
		}
		if keep == 10 && sent != 0 {
			t.Fatalf("keep=10: follower 5 entries behind got %d snapshots", sent)
		}
		if f := c.nodes[lag]; f.CommitIndex() < l.CommitIndex()-1 {
			t.Fatalf("keep=%d: follower commit %d, leader %d", keep, f.CommitIndex(), l.CommitIndex())
		}
	}
}

// A refused vote must not reset the election timer: otherwise a lagging
// node that keeps campaigning (and keeps losing) stops the up-to-date node
// from ever starting its own election.
func TestRefusedVoteDoesNotResetElectionTimer(t *testing.T) {
	c := newTestCluster(t, 3, Bugs{})
	v := c.nodes[1]
	v.appendLocal([]Entry{{Term: 1, Index: 1}, {Term: 1, Index: 2}})
	v.setTerm(1)
	for i := 0; i < 5; i++ {
		v.Tick()
	}
	before := v.electionElapsed
	v.Step(Message{Type: MsgVote, From: 2, To: 1, Term: 2, LastIndex: 1, LastTerm: 1}) // behind: refused
	if v.Term() != 2 || v.electionElapsed != before {
		t.Fatalf("term %d elapsed %d (was %d)", v.Term(), v.electionElapsed, before)
	}
	v.Step(Message{Type: MsgVote, From: 3, To: 1, Term: 3, LastIndex: 2, LastTerm: 1}) // up to date: granted
	if v.Vote() != 3 || v.electionElapsed != 0 {
		t.Fatalf("vote %d elapsed %d", v.Vote(), v.electionElapsed)
	}
}
