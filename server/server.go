// Package server runs one replica as a process: the Raft node, the queue
// state machine, file storage, an HTTP transport between replicas and the
// client API. One goroutine (the loop) owns all of it; HTTP handlers talk to
// the loop through channels.
package server

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"math/rand/v2"
	"net/http"
	"sort"
	"strconv"
	"sync"
	"time"

	"github.com/wshuv-o/raft-replicated-job-queue/queue"
	"github.com/wshuv-o/raft-replicated-job-queue/raft"
)

// Config for one replica.
type Config struct {
	ID            int
	Peers         map[int]string // id -> host:port, including this node
	DataDir       string
	Tick          time.Duration // default 10ms
	ElectionTick  int           // default 30 (300-600 ms)
	HeartbeatTick int           // default 5 (50 ms)
	SnapshotEvery uint64        // default 1000 entries
	Logger        *log.Logger
}

// Server is one running replica.
type Server struct {
	cfg   Config
	r     *raft.Node
	store *raft.FileStorage
	sm    *queue.State
	tr    *transport
	m     *metrics

	inbox chan []raft.Message
	reqs  chan *request
	stop  chan struct{}
	done  chan struct{}

	props        map[uint64]*request
	reads        map[uint64]*request
	waitReads    []*request
	readCtx      uint64
	wasLeader    bool
	lastLead     int
	lastCampaign uint64

	mu     sync.Mutex
	status Status
}

// Status is a node's local view, published after every loop iteration.
type Status struct {
	ID            int            `json:"id"`
	Role          string         `json:"role"`
	Term          uint64         `json:"term"`
	Leader        int            `json:"leader"`
	LeaderURL     string         `json:"leader_url,omitempty"`
	Commit        uint64         `json:"commit_index"`
	Applied       uint64         `json:"applied_index"`
	LastIndex     uint64         `json:"last_index"`
	SnapshotIndex uint64         `json:"snapshot_index"`
	Jobs          map[string]int `json:"jobs"`
	StateHash     string         `json:"state_hash"`
}

type request struct {
	cmd   queue.Command
	get   bool // linearizable read of one job
	stats bool // linearizable read of the counts
	resp  chan reply
	index uint64
	term  uint64
}

type reply struct {
	res    queue.Result
	stats  map[string]int
	err    error
	leader int
}

var (
	errNotLeader = errors.New("not_leader")
	errRetry     = errors.New("retry") // leadership changed; outcome unknown, retry with the same request id
)

// New opens storage and restores the replica.
func New(cfg Config) (*Server, error) {
	if cfg.Tick == 0 {
		cfg.Tick = 10 * time.Millisecond
	}
	if cfg.ElectionTick == 0 {
		cfg.ElectionTick = 30
	}
	if cfg.HeartbeatTick == 0 {
		cfg.HeartbeatTick = 5
	}
	if cfg.SnapshotEvery == 0 {
		cfg.SnapshotEvery = 1000
	}
	if cfg.Logger == nil {
		cfg.Logger = log.Default()
	}
	if _, ok := cfg.Peers[cfg.ID]; !ok {
		return nil, fmt.Errorf("node %d is not in -peers", cfg.ID)
	}
	st, err := raft.OpenFileStorage(cfg.DataDir)
	if err != nil {
		return nil, err
	}
	var ids []int
	for id := range cfg.Peers {
		ids = append(ids, id)
	}
	sort.Ints(ids)
	var others []int
	for _, id := range ids {
		if id != cfg.ID {
			others = append(others, id)
		}
	}
	m := newMetrics(others)
	st.SyncObserver = m.fsync.observe
	m.tornBytes = st.TornTailCut
	r, err := raft.NewNode(raft.Config{
		ID: cfg.ID, Peers: ids, ElectionTick: cfg.ElectionTick, HeartbeatTick: cfg.HeartbeatTick,
		MaxEntriesPerMsg: 256, CompactKeep: cfg.SnapshotEvery, CheckQuorum: true, Storage: st,
		Rand: rand.New(rand.NewPCG(uint64(time.Now().UnixNano()), uint64(cfg.ID))),
	})
	if err != nil {
		return nil, err
	}
	s := &Server{
		cfg: cfg, r: r, store: st, sm: queue.New(), m: m,
		inbox: make(chan []raft.Message, 1024), reqs: make(chan *request, 4096),
		stop: make(chan struct{}), done: make(chan struct{}),
		props: map[uint64]*request{}, reads: map[uint64]*request{},
	}
	s.tr = newTransport(cfg.ID, cfg.Peers, m)
	if snap := r.TakeSnapshot(); snap != nil {
		sm, err := queue.Restore(snap.Data, queue.Bugs{})
		if err != nil {
			return nil, fmt.Errorf("restore snapshot: %w", err)
		}
		s.sm = sm
	}
	s.publish()
	return s, nil
}

// Run drives the loop until Close.
func (s *Server) Run() {
	defer close(s.done)
	t := time.NewTicker(s.cfg.Tick)
	defer t.Stop()
	for {
		select {
		case <-s.stop:
			s.store.Sync()
			s.store.Close()
			return
		case <-t.C:
			s.r.Tick()
		case msgs := <-s.inbox:
			s.step(msgs)
			// Drain whatever else is queued, to batch the fsync.
			for more := true; more; {
				select {
				case msgs := <-s.inbox:
					s.step(msgs)
				default:
					more = false
				}
			}
		case req := <-s.reqs:
			batch := []*request{req}
			for len(batch) < 512 {
				select {
				case r := <-s.reqs:
					batch = append(batch, r)
					continue
				default:
				}
				break
			}
			s.handle(batch)
		}
		s.ready()
	}
}

func (s *Server) step(msgs []raft.Message) {
	for _, m := range msgs {
		s.r.Step(m)
	}
}

// Close stops the loop and the transport.
func (s *Server) Close() {
	close(s.stop)
	<-s.done
	s.tr.close()
}

func (s *Server) handle(batch []*request) {
	var data [][]byte
	var writes []*request
	var ctxs []uint64
	isLeader := s.r.Role() == raft.Leader
	for _, req := range batch {
		if !isLeader {
			req.resp <- reply{err: errNotLeader, leader: s.r.Leader()}
			continue
		}
		if req.get || req.stats {
			s.readCtx++
			s.reads[s.readCtx] = req
			ctxs = append(ctxs, s.readCtx)
			continue
		}
		req.cmd.Now = time.Now().UnixMilli()
		data = append(data, req.cmd.Encode())
		writes = append(writes, req)
	}
	if len(data) > 0 {
		first, term, err := s.r.Propose(data...)
		for i, req := range writes {
			if err != nil {
				req.resp <- reply{err: errNotLeader, leader: s.r.Leader()}
				continue
			}
			req.index, req.term = first+uint64(i), term
			s.props[req.index] = req
		}
	}
	if len(ctxs) > 0 {
		if err := s.r.ReadIndex(ctxs...); err != nil {
			for _, c := range ctxs {
				s.reads[c].resp <- reply{err: errRetry}
				delete(s.reads, c)
			}
		}
	}
}

// ready: persist, then send, then apply. A vote or an append acknowledgement
// is a promise about disk, so nothing leaves before the fsync.
func (s *Server) ready() {
	if err := s.store.Sync(); err != nil {
		s.cfg.Logger.Fatalf("fsync failed, stopping rather than risk acknowledging lost writes: %v", err)
	}
	s.tr.send(s.r.Messages())
	s.m.snapsSent.Store(s.r.SnapshotsSent)

	if snap := s.r.TakeSnapshot(); snap != nil {
		sm, err := queue.Restore(snap.Data, queue.Bugs{})
		if err != nil {
			s.cfg.Logger.Fatalf("restore snapshot: %v", err)
		}
		s.sm = sm
		s.cfg.Logger.Printf("installed snapshot at index %d", snap.Index)
	}
	for _, e := range s.r.TakeCommitted() {
		var res queue.Result
		if e.Type == raft.EntryNormal {
			cmd, err := queue.Decode(e.Data)
			if err != nil {
				s.cfg.Logger.Fatalf("undecodable committed entry %d: %v", e.Index, err)
			}
			res = s.sm.Apply(cmd)
		}
		if req, ok := s.props[e.Index]; ok {
			delete(s.props, e.Index)
			if req.term == e.Term {
				req.resp <- reply{res: res}
			} else {
				req.resp <- reply{err: errRetry}
			}
		}
	}
	for _, rs := range s.r.TakeReadStates() {
		if req, ok := s.reads[rs.Ctx]; ok {
			delete(s.reads, rs.Ctx)
			req.index = rs.Index
			s.waitReads = append(s.waitReads, req)
		}
	}
	kept := s.waitReads[:0]
	for _, req := range s.waitReads {
		if s.r.AppliedIndex() < req.index {
			kept = append(kept, req)
			continue
		}
		if req.stats {
			req.resp <- reply{stats: s.sm.Stats()}
		} else {
			req.resp <- reply{res: s.sm.Get(req.cmd.JobID)}
		}
	}
	s.waitReads = kept

	isLeader := s.r.Role() == raft.Leader
	if s.wasLeader && !isLeader {
		for i, req := range s.props {
			req.resp <- reply{err: errRetry}
			delete(s.props, i)
		}
		for c, req := range s.reads {
			req.resp <- reply{err: errRetry}
			delete(s.reads, c)
		}
		s.cfg.Logger.Printf("stepped down in term %d", s.r.Term())
	}
	if c := s.r.Role() == raft.Candidate; c && s.r.Term() != s.lastCampaign {
		s.lastCampaign = s.r.Term()
		t, _ := s.r.LogTerm(s.r.LastIndex())
		s.cfg.Logger.Printf("campaigning in term %d (last log %d, term %d)", s.r.Term(), s.r.LastIndex(), t)
	}
	if isLeader && !s.wasLeader {
		s.cfg.Logger.Printf("became leader in term %d", s.r.Term())
	}
	s.wasLeader = isLeader
	if l := s.r.Leader(); l != 0 && l != s.lastLead {
		if s.lastLead != 0 {
			s.m.leaderChanges.Add(1)
		}
		s.lastLead = l
	}

	if s.r.AppliedIndex()-s.r.SnapshotIndex() >= s.cfg.SnapshotEvery {
		if err := s.r.Compact(s.r.AppliedIndex(), s.sm.Snapshot()); err != nil {
			s.cfg.Logger.Printf("compact: %v", err)
		}
	}
	s.publish()
}

func (s *Server) publish() {
	st := Status{
		ID: s.cfg.ID, Role: s.r.Role().String(), Term: s.r.Term(), Leader: s.r.Leader(),
		Commit: s.r.CommitIndex(), Applied: s.r.AppliedIndex(), LastIndex: s.r.LastIndex(),
		SnapshotIndex: s.r.SnapshotIndex(),
	}
	if st.Leader != 0 {
		st.LeaderURL = "http://" + s.cfg.Peers[st.Leader]
	}
	s.m.elections.Store(s.r.ElectionsStarted)
	s.m.unknownSenders.Store(s.r.UnknownSenders)
	s.mu.Lock()
	// Counting jobs is O(jobs); do it at most every 250 ms.
	if time.Since(s.m.lastCount) > 250*time.Millisecond || s.status.Jobs == nil {
		s.m.lastCount = time.Now()
		st.Jobs = s.sm.Stats()
		st.StateHash = s.sm.Hash()
		s.m.oldestPending = oldestPendingAge(s.sm)
	} else {
		st.Jobs, st.StateHash = s.status.Jobs, s.status.StateHash
	}
	s.status = st
	s.mu.Unlock()
}

func oldestPendingAge(sm *queue.State) float64 {
	oldest := int64(0)
	for _, j := range sm.Jobs {
		if j.Status == queue.Pending && (oldest == 0 || j.EnqueuedAt < oldest) {
			oldest = j.EnqueuedAt
		}
	}
	if oldest == 0 {
		return 0
	}
	return float64(time.Now().UnixMilli()-oldest) / 1000
}

// Status returns the latest published local view.
func (s *Server) Status() Status {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.status
}

// ---- HTTP ----

// Handler serves the client API, the Raft transport and metrics.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("POST /raft", s.handleRaft)
	mux.HandleFunc("POST /v1/jobs", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Payload     string `json:"payload"`
			MaxAttempts int    `json:"max_attempts"`
		}
		if !decode(w, r, &body) {
			return
		}
		s.write(w, r, "enqueue", queue.Command{Op: queue.OpEnqueue, Payload: []byte(body.Payload), MaxAttempts: body.MaxAttempts})
	})
	mux.HandleFunc("POST /v1/lease", func(w http.ResponseWriter, r *http.Request) {
		var body struct {
			Worker       string `json:"worker"`
			VisibilityMs int64  `json:"visibility_ms"`
		}
		if !decode(w, r, &body) {
			return
		}
		if body.VisibilityMs <= 0 {
			body.VisibilityMs = 30_000
		}
		s.write(w, r, "lease", queue.Command{Op: queue.OpLease, Worker: body.Worker, VisibilityMs: body.VisibilityMs})
	})
	for _, op := range []string{queue.OpAck, queue.OpNack} {
		mux.HandleFunc("POST /v1/jobs/{id}/"+op, func(w http.ResponseWriter, r *http.Request) {
			id, err := strconv.ParseUint(r.PathValue("id"), 10, 64)
			if err != nil {
				httpErr(w, 400, "bad job id")
				return
			}
			var body struct {
				Token uint64 `json:"token"`
			}
			if !decode(w, r, &body) {
				return
			}
			s.write(w, r, op, queue.Command{Op: op, JobID: id, Token: body.Token})
		})
	}
	mux.HandleFunc("GET /v1/jobs/{id}", func(w http.ResponseWriter, r *http.Request) {
		id, err := strconv.ParseUint(r.PathValue("id"), 10, 64)
		if err != nil {
			httpErr(w, 400, "bad job id")
			return
		}
		s.do(w, r, "get", &request{get: true, cmd: queue.Command{Op: queue.OpGet, JobID: id}})
	})
	mux.HandleFunc("GET /v1/stats", func(w http.ResponseWriter, r *http.Request) {
		s.do(w, r, "stats", &request{stats: true})
	})
	mux.HandleFunc("GET /status", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, 200, s.Status())
	})
	mux.HandleFunc("GET /metrics", func(w http.ResponseWriter, r *http.Request) {
		s.m.write(w, s.Status())
	})
	return mux
}

func (s *Server) handleRaft(w http.ResponseWriter, r *http.Request) {
	var msgs []raft.Message
	if err := json.NewDecoder(r.Body).Decode(&msgs); err != nil {
		httpErr(w, 400, err.Error())
		return
	}
	select {
	case s.inbox <- msgs:
		w.WriteHeader(204)
	case <-time.After(100 * time.Millisecond):
		w.WriteHeader(503) // overloaded; Raft retransmits
	}
}

// write handles a replicated command. X-Client-Id and X-Request-Seq make it
// idempotent: retrying with the same pair returns the first result.
func (s *Server) write(w http.ResponseWriter, r *http.Request, op string, cmd queue.Command) {
	if v := r.Header.Get("X-Client-Id"); v != "" {
		cid, err1 := strconv.ParseUint(v, 10, 64)
		seq, err2 := strconv.ParseUint(r.Header.Get("X-Request-Seq"), 10, 64)
		if err1 != nil || err2 != nil || cid == 0 || seq == 0 {
			httpErr(w, 400, "X-Client-Id and X-Request-Seq must be positive integers")
			return
		}
		cmd.Client, cmd.Seq = cid, seq
	}
	s.do(w, r, op, &request{cmd: cmd})
}

func (s *Server) do(w http.ResponseWriter, r *http.Request, op string, req *request) {
	start := time.Now()
	req.resp = make(chan reply, 1)
	code := "ok"
	defer func() { s.m.request(op, code, time.Since(start)) }()
	ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
	defer cancel()
	select {
	case s.reqs <- req:
	case <-ctx.Done():
		code = "timeout"
		httpErr(w, 503, "overloaded")
		return
	}
	select {
	case rep := <-req.resp:
		switch {
		case errors.Is(rep.err, errNotLeader):
			code = "not_leader"
			body := map[string]any{"error": "not_leader", "leader_id": rep.leader}
			if rep.leader != 0 {
				body["leader_url"] = "http://" + s.cfg.Peers[rep.leader]
			}
			writeJSON(w, 421, body)
		case errors.Is(rep.err, errRetry):
			code = "retry"
			writeJSON(w, 503, map[string]any{"error": "leadership_changed", "outcome": "unknown; retry with the same X-Request-Seq"})
		case rep.stats != nil:
			writeJSON(w, 200, rep.stats)
		default:
			if !rep.res.OK && rep.res.Err != "" {
				code = rep.res.Err
				writeJSON(w, 409, rep.res)
				return
			}
			writeJSON(w, 200, rep.res)
		}
	case <-ctx.Done():
		code = "timeout"
		writeJSON(w, 504, map[string]any{"error": "timeout", "outcome": "unknown; retry with the same X-Request-Seq"})
	}
}

func decode(w http.ResponseWriter, r *http.Request, v any) bool {
	if r.ContentLength == 0 {
		return true
	}
	if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(v); err != nil {
		httpErr(w, 400, err.Error())
		return false
	}
	return true
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	json.NewEncoder(w).Encode(v)
}

func httpErr(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]string{"error": msg})
}
