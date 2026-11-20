// Package sim is a deterministic simulator for the replicated queue.
//
// Everything runs on one goroutine against a virtual clock: Raft nodes,
// clients, a network that drops, delays, duplicates and reorders messages,
// partitions, and crashes that keep only what was fsync'd. Every random
// choice comes from one seeded generator, so a seed reproduces a run exactly,
// including a failure.
package sim

import (
	"container/heap"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"time"

	"github.com/wshuv-o/raft-replicated-job-queue/lincheck"
	"github.com/wshuv-o/raft-replicated-job-queue/queue"
	"github.com/wshuv-o/raft-replicated-job-queue/raft"
)

// Options configures one simulated run. Zero values get seed-derived defaults.
type Options struct {
	Seed uint64

	Nodes        int // 3 or 5 by default, chosen by the seed
	Clients      int
	OpsPerClient int
	FaultMs      int64 // length of the fault phase in virtual ms

	RaftBugs  raft.Bugs
	QueueBugs queue.Bugs
	// Server-side bugs (live in the request handling around Raft).
	FollowerReads    bool // any node answers reads from its local state
	StaleLeaderReads bool // the leader answers reads without ReadIndex
	AckBeforeFsync   bool // messages go out before storage is synced; sync is periodic

	// MaxEvents overrides the per-run event bound (diagnostics only).
	MaxEvents int

	Trace   bool // keep a trace of the last events for failure reports
	Verbose bool // with Trace: also trace every delivered Raft message
}

// Report is the outcome of one run.
type Report struct {
	Seed    uint64
	OK      bool
	Failure string // first invariant that broke
	Kind    string // short category of Failure
	Trace   []string

	Nodes, Ops, Events int
	SimMs              int64
	Crashes            int
	Partitions         int
	Elections          int // distinct terms with a leader
	Drops, Dups        int
	LinExplored        int
	Snapshots          int
	PeakQueued         int // most events waiting at once
	// Digest covers the whole client history and every replica's final
	// state, so two runs of a seed can be compared exactly.
	Digest string
}

const (
	tickMs        = 10
	electionTicks = 15 // 150-300 ms timeout
	heartbeatTick = 5  // 50 ms
	clientTimeout = 300

	// Bounds that keep a run that's gone wrong from eating the machine. A
	// clean run peaks far below both (see TestSimulator's log).
	maxQueued = 200_000
	maxEvents = 3_000_000
)

type event struct {
	at  int64
	seq uint64
	fn  func()
}

type eventHeap []*event

func (h eventHeap) Len() int { return len(h) }
func (h eventHeap) Less(i, j int) bool {
	if h[i].at != h[j].at {
		return h[i].at < h[j].at
	}
	return h[i].seq < h[j].seq
}
func (h eventHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *eventHeap) Push(x any)   { *h = append(*h, x.(*event)) }
func (h *eventHeap) Pop() any {
	old := *h
	e := old[len(old)-1]
	*h = old[:len(old)-1]
	return e
}

type pendingProp struct {
	client, op int
	term       uint64
}

type pendingRead struct {
	client, op int
	jobID      uint64
	index      uint64
}

type node struct {
	id    int
	alive bool
	inc   int // incarnation; bumps on crash so stale timers do nothing
	store *raft.MemStorage
	r     *raft.Node
	sm    *queue.State

	props     map[uint64]pendingProp
	reads     map[uint64]pendingRead
	waitReads []pendingRead
	readCtx   uint64
	outbox    []raft.Message
	flushing  bool
	wasLeader bool
}

// Sim is one run.
type Sim struct {
	opts Options
	rng  *rand.Rand
	now  int64
	seq  uint64
	evs  eventHeap

	nodes   []*node // index id-1
	group   []int   // partition group per node
	clients []*client

	// network parameters, drawn per seed
	dropP, dupP, longP float64
	baseDelay, jitter  int64
	snapEvery          uint64
	compactKeep        uint64
	maxBatch           int
	faultGap           int64 // max ms between fault events
	faulting           bool

	logical int64 // timestamps for the history (strictly increasing)
	history []lincheck.Operation

	appliedAt map[uint64][32]byte // index -> entry digest (state machine safety)
	leaders   map[uint64]int      // term -> leader (election safety)

	failure, kind string
	trace         []string
	rep           Report
}

// Run executes one simulation.
func Run(o Options) (rep Report) {
	s := &Sim{opts: o, rng: rand.New(rand.NewPCG(o.Seed, o.Seed^0x9e3779b97f4a7c15))}
	s.rep.Seed = o.Seed
	defer func() {
		if p := recover(); p != nil {
			kind := "panic"
			if strings.Contains(fmt.Sprint(p), "overwrite committed") {
				kind = "committed-entry-overwritten"
			}
			s.fail(kind, fmt.Sprint(p))
			s.finishReport()
			rep = s.rep
		}
	}()
	s.setup()
	s.loop()
	if s.failure == "" {
		s.checkFinal()
	}
	s.finishReport()
	return s.rep
}

func (s *Sim) finishReport() {
	s.rep.OK = s.failure == ""
	s.rep.Failure = s.failure
	s.rep.Kind = s.kind
	s.rep.Trace = s.trace
	s.rep.SimMs = s.now
	s.rep.Ops = len(s.history)
	s.rep.Nodes = len(s.nodes)
	s.rep.Elections = len(s.leaders)
	h := sha256.New()
	for _, op := range s.history {
		fmt.Fprintf(h, "%d|%d|%d|%+v|%+v;", op.Client, op.Call, op.Return, op.Input, op.Output)
	}
	for _, n := range s.nodes {
		if n.alive && n.sm != nil {
			fmt.Fprintf(h, "n%d %d %s;", n.id, n.r.AppliedIndex(), n.sm.Hash())
		}
	}
	fmt.Fprintf(h, "events %d now %d fail %s", s.rep.Events, s.now, s.failure)
	s.rep.Digest = fmt.Sprintf("%x", h.Sum(nil)[:8])
}

func (s *Sim) fail(kind, msg string) {
	if s.failure == "" {
		s.kind = kind
		s.failure = fmt.Sprintf("t=%dms: %s", s.now, msg)
		s.tracef("FAIL %s", msg)
	}
}

func (s *Sim) tracef(format string, args ...any) {
	if !s.opts.Trace {
		return
	}
	s.trace = append(s.trace, fmt.Sprintf("%6d ", s.now)+fmt.Sprintf(format, args...))
	if len(s.trace) > 400 {
		s.trace = s.trace[len(s.trace)-300:]
	}
}

func (s *Sim) at(delay int64, fn func()) {
	s.seq++
	heap.Push(&s.evs, &event{at: s.now + delay, seq: s.seq, fn: fn})
}

func (s *Sim) intn(lo, hi int64) int64 { // [lo, hi]
	return lo + s.rng.Int64N(hi-lo+1)
}

func (s *Sim) setup() {
	o := &s.opts
	if o.Nodes == 0 {
		o.Nodes = 3
		if s.rng.IntN(3) == 0 {
			o.Nodes = 5
		}
	}
	if o.Clients == 0 {
		o.Clients = 3 + s.rng.IntN(2)
	}
	if o.OpsPerClient == 0 {
		o.OpsPerClient = 30
	}
	if o.FaultMs == 0 {
		o.FaultMs = 8000
	}
	s.dropP = s.rng.Float64() * 0.10
	s.dupP = s.rng.Float64() * 0.05
	s.longP = s.rng.Float64() * 0.05
	s.baseDelay = s.intn(1, 3)
	s.jitter = s.intn(1, 10)
	s.snapEvery = uint64(s.intn(8, 60))
	s.compactKeep = uint64(s.intn(0, 30))
	s.maxBatch = int(s.intn(1, 8))
	s.faultGap = []int64{1200, 500, 200}[s.rng.IntN(3)]
	s.appliedAt = map[uint64][32]byte{}
	s.leaders = map[uint64]int{}
	s.group = make([]int, o.Nodes)

	// Create every node before starting any: start() derives the peer list
	// from s.nodes (see docs/postmortems/2026-11-19-partial-peer-list.md).
	for i := 1; i <= o.Nodes; i++ {
		s.nodes = append(s.nodes, &node{id: i, store: raft.NewMemStorage()})
	}
	for _, n := range s.nodes {
		s.start(n)
	}
	for i := 1; i <= o.Clients; i++ {
		c := &client{s: s, id: i, opsLeft: o.OpsPerClient, target: 1 + s.rng.IntN(o.Nodes)}
		s.clients = append(s.clients, c)
		s.at(s.intn(0, 200), c.next)
	}
	s.faulting = true
	s.at(s.intn(300, 1000), s.fault)
	s.at(o.FaultMs, s.endFaults)
}

func (s *Sim) peers() []int {
	p := make([]int, len(s.nodes))
	for i := range p {
		p[i] = i + 1
	}
	return p
}

// start boots (or reboots) a node from whatever its storage made durable.
func (s *Sim) start(n *node) {
	r, err := raft.NewNode(raft.Config{
		ID: n.id, Peers: s.peers(), ElectionTick: electionTicks, HeartbeatTick: heartbeatTick,
		MaxEntriesPerMsg: s.maxBatch, CompactKeep: s.compactKeep, CheckQuorum: true, Storage: n.store,
		Rand: rand.New(rand.NewPCG(s.rng.Uint64(), s.rng.Uint64())), Bugs: s.opts.RaftBugs,
	})
	if err != nil {
		s.fail("restart", fmt.Sprintf("node %d failed to restart: %v", n.id, err))
		return
	}
	n.alive = true
	n.inc++
	n.r = r
	n.sm = queue.New()
	n.sm.Bugs = s.opts.QueueBugs
	n.props = map[uint64]pendingProp{}
	n.reads = map[uint64]pendingRead{}
	n.waitReads = nil
	n.outbox = nil
	n.flushing = false
	n.wasLeader = false
	inc := n.inc
	var tick func()
	tick = func() {
		if !n.alive || n.inc != inc {
			return
		}
		n.r.Tick()
		s.process(n)
		s.at(tickMs, tick)
	}
	s.at(s.intn(1, tickMs), tick)
	if s.opts.AckBeforeFsync {
		// The buggy driver syncs on a timer instead of before replying.
		var sync func()
		sync = func() {
			if !n.alive || n.inc != inc {
				return
			}
			n.store.Sync()
			s.at(50, sync)
		}
		s.at(50, sync)
	}
	s.process(n)
}

func (s *Sim) crash(n *node) {
	s.tracef("CRASH n%d (term %d, role %s, last %d, commit %d)", n.id, n.r.Term(), n.r.Role(), n.r.LastIndex(), n.r.CommitIndex())
	n.alive = false
	n.inc++
	n.store.Crash()
	n.r, n.sm = nil, nil
	n.props, n.reads, n.waitReads, n.outbox = nil, nil, nil, nil
	s.rep.Crashes++
}

func (s *Sim) loop() {
	deadline := s.opts.FaultMs + 60_000
	for s.evs.Len() > 0 && s.failure == "" {
		e := heap.Pop(&s.evs).(*event)
		s.now = e.at
		if s.now > deadline {
			s.fail("liveness", "clients did not finish within 60s of the network healing")
			return
		}
		s.rep.Events++
		s.rep.PeakQueued = max(s.rep.PeakQueued, s.evs.Len())
		limit, qlimit := maxEvents, maxQueued
		if s.opts.MaxEvents > 0 {
			limit, qlimit = s.opts.MaxEvents, 1<<31
		}
		if s.evs.Len() > qlimit || s.rep.Events > limit {
			// A message storm: some exchange keeps re-sending (and network
			// duplication forks it). Real Raft converges; a buggy one may not.
			s.fail("message-storm", fmt.Sprintf("%d events queued, %d processed: messages are multiplying", s.evs.Len(), s.rep.Events))
			return
		}
		e.fn()
		if s.allClientsDone() && !s.faulting {
			return
		}
	}
}

func (s *Sim) allClientsDone() bool {
	for _, c := range s.clients {
		if !c.done {
			return false
		}
	}
	return true
}

// ---- faults ----

func (s *Sim) fault() {
	if !s.faulting || s.failure != "" {
		return
	}
	alive := []*node{}
	dead := []*node{}
	for _, n := range s.nodes {
		if n.alive {
			alive = append(alive, n)
		} else {
			dead = append(dead, n)
		}
	}
	switch r := s.rng.IntN(100); {
	case r < 30:
		// Partition: either isolate the current leader, or a random split.
		for i := range s.group {
			s.group[i] = 0
		}
		lead := s.leaderID()
		if lead != 0 && s.rng.IntN(2) == 0 {
			s.group[lead-1] = 1
			// Sometimes keep one follower with the old leader.
			if len(s.nodes) == 5 && s.rng.IntN(2) == 0 {
				s.group[(lead % len(s.nodes))] = 1
			}
		} else {
			for i := range s.group {
				s.group[i] = s.rng.IntN(2)
			}
		}
		s.rep.Partitions++
		s.tracef("PARTITION %v", s.group)
	case r < 50:
		for i := range s.group {
			s.group[i] = 0
		}
		s.tracef("HEAL")
	case r < 75:
		if len(alive) > 0 {
			var n *node
			if lead := s.leaderID(); lead != 0 && s.rng.IntN(2) == 0 {
				n = s.nodes[lead-1]
			} else {
				n = alive[s.rng.IntN(len(alive))]
			}
			s.crash(n)
		}
	default:
		if len(dead) > 0 {
			n := dead[s.rng.IntN(len(dead))]
			s.tracef("RESTART n%d", n.id)
			s.start(n)
		}
	}
	s.at(s.intn(20, s.faultGap), s.fault)
}

func (s *Sim) endFaults() {
	s.faulting = false
	for i := range s.group {
		s.group[i] = 0
	}
	s.dropP, s.dupP, s.longP = 0, 0, 0
	for _, n := range s.nodes {
		if !n.alive {
			s.start(n)
		}
	}
	s.tracef("END FAULTS: healed, all nodes up")
}

func (s *Sim) leaderID() int {
	best, id := uint64(0), 0
	for _, n := range s.nodes {
		if n.alive && n.r.Role() == raft.Leader && n.r.Term() >= best {
			best, id = n.r.Term(), n.id
		}
	}
	return id
}

// ---- network ----

// send delivers fn after a random delay, unless the message is dropped or the
// endpoints are partitioned at delivery time. Clients (node id 0) are never
// partitioned, but their messages are dropped and delayed like any other.
func (s *Sim) send(from, to int, fn func()) {
	if s.rng.Float64() < s.dropP {
		s.rep.Drops++
		return
	}
	copies := 1
	if s.rng.Float64() < s.dupP {
		copies = 2
		s.rep.Dups++
	}
	for range copies {
		d := s.baseDelay + s.rng.Int64N(s.jitter+1)
		if s.rng.Float64() < s.longP {
			d += s.intn(50, 400)
		}
		s.at(d, func() {
			if from != 0 && to != 0 && s.group[from-1] != s.group[to-1] {
				return
			}
			fn()
		})
	}
}

func (s *Sim) sendRaft(n *node, msgs []raft.Message) {
	for _, m := range msgs {
		m := m
		s.send(m.From, m.To, func() {
			dst := s.nodes[m.To-1]
			if !dst.alive {
				return
			}
			if s.opts.Verbose {
				s.tracef("  %s", m)
			}
			dst.r.Step(m)
			s.process(dst)
		})
	}
}

// ---- node driver ----

// process runs after every input to a node: restore snapshots, apply
// committed entries, answer clients, compact, and queue outgoing messages
// behind an fsync.
func (s *Sim) process(n *node) {
	if !n.alive || s.failure != "" {
		return
	}
	r := n.r
	if snap := r.TakeSnapshot(); snap != nil {
		sm, err := queue.Restore(snap.Data, s.opts.QueueBugs)
		if err != nil {
			s.fail("snapshot", fmt.Sprintf("node %d: bad snapshot: %v", n.id, err))
			return
		}
		n.sm = sm
		s.tracef("n%d restored snapshot @%d", n.id, snap.Index)
	}
	for _, e := range r.TakeCommitted() {
		s.apply(n, e)
	}
	for _, rs := range r.TakeReadStates() {
		if pr, ok := n.reads[rs.Ctx]; ok {
			delete(n.reads, rs.Ctx)
			pr.index = rs.Index
			n.waitReads = append(n.waitReads, pr)
		}
	}
	kept := n.waitReads[:0]
	for _, pr := range n.waitReads {
		if r.AppliedIndex() >= pr.index {
			s.reply(n, pr.client, pr.op, response{res: n.sm.Get(pr.jobID)})
		} else {
			kept = append(kept, pr)
		}
	}
	n.waitReads = kept

	isLeader := r.Role() == raft.Leader
	if isLeader {
		if l, ok := s.leaders[r.Term()]; ok && l != n.id {
			s.fail("election-safety", fmt.Sprintf("two leaders in term %d: n%d and n%d", r.Term(), l, n.id))
			return
		}
		if !n.wasLeader {
			s.tracef("n%d LEADER term %d (last %d commit %d)", n.id, r.Term(), r.LastIndex(), r.CommitIndex())
		}
		s.leaders[r.Term()] = n.id
	}
	if n.wasLeader && !isLeader {
		// Lost leadership: outstanding requests have unknown outcomes.
		// Replies draw from the RNG, so go in key order: ranging over the
		// map made runs irreproducible (docs/dev-notes/nondeterministic-seed.md).
		for _, idx := range sortedKeys(n.props) {
			p := n.props[idx]
			s.reply(n, p.client, p.op, response{retry: true})
			delete(n.props, idx)
		}
		for _, ctx := range sortedKeys(n.reads) {
			p := n.reads[ctx]
			s.reply(n, p.client, p.op, response{retry: true})
			delete(n.reads, ctx)
		}
	}
	n.wasLeader = isLeader

	if r.AppliedIndex()-r.SnapshotIndex() >= s.snapEvery {
		if err := r.Compact(r.AppliedIndex(), n.sm.Snapshot()); err != nil {
			s.fail("compact", err.Error())
			return
		}
		s.rep.Snapshots++
	}

	msgs := r.Messages()
	if len(msgs) == 0 {
		return
	}
	if s.opts.AckBeforeFsync {
		s.sendRaft(n, msgs)
		return
	}
	n.outbox = append(n.outbox, msgs...)
	if !n.flushing {
		n.flushing = true
		inc := n.inc
		// The fsync takes a moment; a crash inside this window loses the
		// unsynced writes and the messages waiting on them.
		s.at(s.intn(0, 3), func() {
			if !n.alive || n.inc != inc {
				return
			}
			n.store.Sync()
			out := n.outbox
			n.outbox = nil
			n.flushing = false
			s.sendRaft(n, out)
		})
	}
}

func sortedKeys[V any](m map[uint64]V) []uint64 {
	keys := make([]uint64, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	return keys
}

func digest(e raft.Entry) [32]byte {
	h := sha256.New()
	var b [17]byte
	binary.BigEndian.PutUint64(b[:8], e.Term)
	binary.BigEndian.PutUint64(b[8:16], e.Index)
	b[16] = byte(e.Type)
	h.Write(b[:])
	h.Write(e.Data)
	var out [32]byte
	copy(out[:], h.Sum(nil))
	return out
}

func (s *Sim) apply(n *node, e raft.Entry) {
	d := digest(e)
	if prev, ok := s.appliedAt[e.Index]; ok && prev != d {
		s.fail("state-machine-safety", fmt.Sprintf("n%d applied a different entry at index %d (term %d) than another node did", n.id, e.Index, e.Term))
		return
	}
	s.appliedAt[e.Index] = d
	var res queue.Result
	if e.Type == raft.EntryNormal {
		cmd, err := queue.Decode(e.Data)
		if err != nil {
			s.fail("decode", err.Error())
			return
		}
		res = n.sm.Apply(cmd)
	}
	if p, ok := n.props[e.Index]; ok {
		delete(n.props, e.Index)
		if p.term == e.Term {
			s.reply(n, p.client, p.op, response{res: res})
		} else {
			s.reply(n, p.client, p.op, response{retry: true})
		}
	}
}

type response struct {
	res       queue.Result
	notLeader bool
	hint      int
	retry     bool
}

func (s *Sim) reply(n *node, client, op int, resp response) {
	c := s.clients[client-1]
	s.send(n.id, 0, func() { c.onResponse(op, resp) })
}

// request is a client request arriving at a node.
func (s *Sim) request(n *node, client, op int, cmd queue.Command) {
	if !n.alive {
		return
	}
	r := n.r
	if cmd.Op == queue.OpGet {
		if s.opts.FollowerReads || (s.opts.StaleLeaderReads && r.Role() == raft.Leader) {
			s.reply(n, client, op, response{res: n.sm.Get(cmd.JobID)})
			return
		}
		if r.Role() != raft.Leader {
			s.reply(n, client, op, response{notLeader: true, hint: r.Leader()})
			return
		}
		n.readCtx++
		if err := r.ReadIndex(n.readCtx); err != nil {
			s.reply(n, client, op, response{retry: true})
			return
		}
		n.reads[n.readCtx] = pendingRead{client: client, op: op, jobID: cmd.JobID}
		s.process(n)
		return
	}
	if r.Role() != raft.Leader {
		s.reply(n, client, op, response{notLeader: true, hint: r.Leader()})
		return
	}
	cmd.Now = s.now
	idx, term, err := r.Propose(cmd.Encode())
	if err != nil {
		s.reply(n, client, op, response{retry: true})
		return
	}
	n.props[idx] = pendingProp{client: client, op: op, term: term}
	s.process(n)
}

// ---- final checks ----

func (s *Sim) checkFinal() {
	// Let followers learn the final commit index.
	end := s.now + 3000
	for s.evs.Len() > 0 && s.failure == "" {
		e := heap.Pop(&s.evs).(*event)
		if e.at > end {
			break
		}
		s.now = e.at
		s.rep.Events++
		e.fn()
	}
	if s.failure != "" {
		return
	}
	var ref *node
	for _, n := range s.nodes {
		if ref == nil {
			ref = n
			continue
		}
		if n.r.AppliedIndex() != ref.r.AppliedIndex() || n.sm.Hash() != ref.sm.Hash() {
			s.fail("convergence", fmt.Sprintf("replicas differ after healing: n%d applied %d (%s), n%d applied %d (%s)",
				ref.id, ref.r.AppliedIndex(), ref.sm.Hash(), n.id, n.r.AppliedIndex(), n.sm.Hash()))
			return
		}
	}
	for _, n := range s.nodes {
		if msg := checkQueueInvariants(s.history, n.sm); msg != "" {
			s.fail("queue-invariant", fmt.Sprintf("n%d: %s", n.id, msg))
			return
		}
	}
	res := lincheck.Check(lincheck.QueueModel, s.history, 30*time.Second)
	s.rep.LinExplored = res.Explored
	if res.TimedOut {
		s.fail("lincheck-timeout", "linearizability check timed out")
		return
	}
	if !res.OK {
		s.fail("linearizability", lincheck.Explain(lincheck.QueueModel, s.history, res))
	}
}

// checkQueueInvariants checks the queue's promises against what clients saw
// and a replica's final state.
func checkQueueInvariants(h []lincheck.Operation, sm *queue.State) string {
	type grant struct {
		token      uint64
		at, expire int64
		endedAt    int64 // ack/nack that released it, or -1
	}
	grants := map[uint64][]grant{}
	acks := map[uint64]int{}
	enqueues := 0
	for _, op := range h {
		c := op.Input.(queue.Command)
		r := op.Output.(queue.Result)
		switch c.Op {
		case queue.OpEnqueue:
			enqueues++
			if j := sm.Jobs[r.JobID]; r.OK && j == nil {
				return fmt.Sprintf("job %d was enqueued (client saw ok) but is missing", r.JobID)
			}
		case queue.OpLease:
			if r.Found {
				grants[r.JobID] = append(grants[r.JobID], grant{token: r.Token, at: r.Now, expire: r.ExpireAt, endedAt: -1})
			}
		case queue.OpAck:
			if r.OK {
				acks[c.JobID]++
				j := sm.Jobs[c.JobID]
				if j == nil || j.Status != queue.Acked {
					st := "missing"
					if j != nil {
						st = j.Status
					}
					return fmt.Sprintf("job %d was acked (client saw ok) but is %s: acked job lost", c.JobID, st)
				}
			}
		}
	}
	for _, id := range sortedKeys(acks) {
		if n := acks[id]; n > 1 {
			return fmt.Sprintf("job %d acked successfully %d times", id, n)
		}
	}
	// Mark grants released early by a successful ack/nack.
	for _, op := range h {
		c := op.Input.(queue.Command)
		r := op.Output.(queue.Result)
		if (c.Op == queue.OpAck || c.Op == queue.OpNack) && r.OK {
			for i := range grants[c.JobID] {
				if grants[c.JobID][i].token == c.Token {
					grants[c.JobID][i].endedAt = r.Now
				}
			}
		}
	}
	for _, id := range sortedKeys(grants) {
		gs := grants[id]
		slices.SortFunc(gs, func(a, b grant) int { return int(a.token) - int(b.token) })
		for i := 1; i < len(gs); i++ {
			p, g := gs[i-1], gs[i]
			released := p.endedAt >= 0 && p.endedAt <= g.at
			if g.at < p.expire && !released {
				return fmt.Sprintf("job %d leased twice: token %d valid until %d, token %d granted at %d",
					id, p.token, p.expire, g.token, g.at)
			}
		}
	}
	origins := map[[2]uint64]uint64{}
	for _, id := range sortedKeys(sm.Jobs) {
		j := sm.Jobs[id]
		k := [2]uint64{j.Client, j.Seq}
		if other, dup := origins[k]; dup {
			return fmt.Sprintf("request (client %d, seq %d) created two jobs: %d and %d", j.Client, j.Seq, min(other, j.ID), max(other, j.ID))
		}
		origins[k] = j.ID
	}
	if len(sm.Jobs) != enqueues {
		return fmt.Sprintf("%d enqueue requests completed but the queue holds %d jobs", enqueues, len(sm.Jobs))
	}
	return ""
}

// Summary renders a short line for logs.
func (r Report) Summary() string {
	st := "ok"
	if !r.OK {
		st = "FAIL " + r.Kind
	}
	return fmt.Sprintf("seed %d: %s nodes=%d ops=%d events=%d sim=%.1fs crashes=%d partitions=%d terms=%d snapshots=%d",
		r.Seed, st, r.Nodes, r.Ops, r.Events, float64(r.SimMs)/1000, r.Crashes, r.Partitions, r.Elections, r.Snapshots)
}

// TraceText joins the trace.
func (r Report) TraceText() string { return strings.Join(r.Trace, "\n") }
