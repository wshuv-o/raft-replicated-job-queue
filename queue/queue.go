// Package queue is the replicated state machine: a job queue with leases
// (visibility timeouts), ack, nack with bounded retries, and a dead-letter
// state. Every replica applies the same commands in log order, so Apply must
// be deterministic: no wall clock, no map iteration order, no randomness.
// Time comes from the command (the leader stamps it when proposing).
package queue

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"slices"
)

// Job statuses.
const (
	Pending = "pending"
	Leased  = "leased"
	Acked   = "acked"
	Dead    = "dead"
)

// Ops.
const (
	OpEnqueue = "enqueue"
	OpLease   = "lease"
	OpAck     = "ack"
	OpNack    = "nack"
	OpGet     = "get" // read-only; never in the log
)

// Error codes in Result.Err.
const (
	ErrNotFound   = "not_found"
	ErrStaleLease = "stale_lease" // token doesn't match the current lease
	ErrExpired    = "lease_expired"
	ErrStaleReq   = "stale_request" // a session sequence number older than the last one applied
)

// DefaultMaxAttempts applies when an enqueue doesn't say.
const DefaultMaxAttempts = 3

// Command is one replicated operation.
type Command struct {
	// Client and Seq form the idempotency key. A client sends one request at
	// a time and retries it with the same Seq until it gets an answer; the
	// state machine applies each (Client, Seq) once and replays the stored
	// result for duplicates. Client 0 means "no deduplication".
	Client uint64 `json:"client,omitempty"`
	Seq    uint64 `json:"seq,omitempty"`

	Op  string `json:"op"`
	Now int64  `json:"now"` // ms; stamped by the proposing leader

	Payload     []byte `json:"payload,omitempty"`
	MaxAttempts int    `json:"max_attempts,omitempty"`

	Worker       string `json:"worker,omitempty"`
	VisibilityMs int64  `json:"visibility_ms,omitempty"`

	JobID uint64 `json:"job_id,omitempty"`
	Token uint64 `json:"token,omitempty"`
}

// Result is what a command (or a read) returns to the client.
type Result struct {
	OK       bool   `json:"ok"`
	Err      string `json:"error,omitempty"`
	Found    bool   `json:"found,omitempty"` // lease: a job was available; get: the job exists
	JobID    uint64 `json:"job_id,omitempty"`
	Token    uint64 `json:"token,omitempty"`
	Attempt  int    `json:"attempt,omitempty"`
	Status   string `json:"status,omitempty"`
	Payload  []byte `json:"payload,omitempty"`
	Now      int64  `json:"now,omitempty"`       // the state machine's time when this applied
	ExpireAt int64  `json:"expire_at,omitempty"` // lease
}

// Job is one queued job.
type Job struct {
	ID          uint64 `json:"id"`
	Payload     []byte `json:"payload,omitempty"`
	Status      string `json:"status"`
	Attempts    int    `json:"attempts"`
	MaxAttempts int    `json:"max_attempts"`
	Token       uint64 `json:"token,omitempty"`
	Worker      string `json:"worker,omitempty"`
	ExpireAt    int64  `json:"expire_at,omitempty"`
	EnqueuedAt  int64  `json:"enqueued_at"`
	// The request that created the job, for duplicate detection in tests.
	Client uint64 `json:"client,omitempty"`
	Seq    uint64 `json:"seq,omitempty"`
}

type session struct {
	Seq uint64 `json:"seq"`
	Res Result `json:"res"`
}

// Bugs are deliberately wrong behaviours for testing the checkers.
type Bugs struct {
	// NoDedupe applies a retried request again instead of replaying its result.
	NoDedupe bool
}

// State is the queue state machine.
type State struct {
	NextID    uint64              `json:"next_id"`
	NextToken uint64              `json:"next_token"`
	Now       int64               `json:"now"`
	Jobs      map[uint64]*Job     `json:"jobs"`
	Sessions  map[uint64]*session `json:"sessions"`

	open []uint64 // ids of pending or leased jobs, ascending
	Bugs Bugs     `json:"-"`
}

func New() *State {
	return &State{NextID: 1, NextToken: 1, Jobs: map[uint64]*Job{}, Sessions: map[uint64]*session{}}
}

// Apply applies one committed command.
func (s *State) Apply(c Command) Result {
	if c.Client != 0 && !s.Bugs.NoDedupe {
		if sess := s.Sessions[c.Client]; sess != nil {
			if c.Seq == sess.Seq {
				return sess.Res
			}
			if c.Seq < sess.Seq {
				return Result{Err: ErrStaleReq}
			}
		}
	}
	if c.Now > s.Now {
		s.Now = c.Now
	}
	var r Result
	switch c.Op {
	case OpEnqueue:
		r = s.enqueue(c)
	case OpLease:
		r = s.lease(c)
	case OpAck:
		r = s.ack(c)
	case OpNack:
		r = s.nack(c)
	default:
		r = Result{Err: "unknown_op"}
	}
	r.Now = s.Now
	if c.Client != 0 {
		s.Sessions[c.Client] = &session{Seq: c.Seq, Res: r}
	}
	return r
}

func (s *State) enqueue(c Command) Result {
	max := c.MaxAttempts
	if max <= 0 {
		max = DefaultMaxAttempts
	}
	j := &Job{ID: s.NextID, Payload: c.Payload, Status: Pending, MaxAttempts: max,
		EnqueuedAt: s.Now, Client: c.Client, Seq: c.Seq}
	s.NextID++
	s.Jobs[j.ID] = j
	s.open = append(s.open, j.ID) // ids only grow, so open stays sorted
	return Result{OK: true, JobID: j.ID, Status: Pending}
}

// lease first expires every lease that has run out (dead-lettering jobs out
// of attempts), then hands out the lowest-id pending job.
func (s *State) lease(c Command) Result {
	kept := s.open[:0]
	for _, id := range s.open {
		j := s.Jobs[id]
		if j.Status == Leased && j.ExpireAt <= s.Now {
			j.Token, j.Worker, j.ExpireAt = 0, "", 0
			if j.Attempts >= j.MaxAttempts {
				j.Status = Dead
				continue
			}
			j.Status = Pending
		}
		kept = append(kept, id)
	}
	s.open = kept
	for _, id := range s.open {
		j := s.Jobs[id]
		if j.Status != Pending {
			continue
		}
		j.Status = Leased
		j.Attempts++
		j.Token = s.NextToken
		s.NextToken++
		j.Worker = c.Worker
		j.ExpireAt = s.Now + c.VisibilityMs
		return Result{OK: true, Found: true, JobID: j.ID, Token: j.Token, Attempt: j.Attempts,
			Status: Leased, Payload: j.Payload, ExpireAt: j.ExpireAt}
	}
	return Result{OK: true}
}

func (s *State) checkLease(c Command) (*Job, string) {
	j := s.Jobs[c.JobID]
	if j == nil {
		return nil, ErrNotFound
	}
	if j.Status != Leased || j.Token != c.Token {
		return nil, ErrStaleLease
	}
	if s.Now >= j.ExpireAt {
		return nil, ErrExpired
	}
	return j, ""
}

func (s *State) ack(c Command) Result {
	j, err := s.checkLease(c)
	if err != "" {
		return Result{Err: err, JobID: c.JobID}
	}
	j.Status = Acked
	j.Token, j.Worker, j.ExpireAt = 0, "", 0
	s.removeOpen(j.ID)
	return Result{OK: true, JobID: j.ID, Status: Acked, Attempt: j.Attempts}
}

func (s *State) nack(c Command) Result {
	j, err := s.checkLease(c)
	if err != "" {
		return Result{Err: err, JobID: c.JobID}
	}
	j.Token, j.Worker, j.ExpireAt = 0, "", 0
	if j.Attempts >= j.MaxAttempts {
		j.Status = Dead
		s.removeOpen(j.ID)
	} else {
		j.Status = Pending
	}
	return Result{OK: true, JobID: j.ID, Status: j.Status, Attempt: j.Attempts}
}

func (s *State) removeOpen(id uint64) {
	if i, ok := slices.BinarySearch(s.open, id); ok {
		s.open = slices.Delete(s.open, i, i+1)
	}
}

// Get reads a job. Not a command: the caller decides how linearizable it is.
func (s *State) Get(id uint64) Result {
	j := s.Jobs[id]
	if j == nil {
		return Result{OK: true}
	}
	return Result{OK: true, Found: true, JobID: j.ID, Status: j.Status, Attempt: j.Attempts,
		Payload: j.Payload, Token: j.Token, ExpireAt: j.ExpireAt}
}

// Stats counts jobs by status.
func (s *State) Stats() map[string]int {
	out := map[string]int{Pending: 0, Leased: 0, Acked: 0, Dead: 0}
	for _, j := range s.Jobs {
		out[j.Status]++
	}
	return out
}

// Snapshot serializes the state. encoding/json sorts map keys, so equal
// states give equal bytes.
func (s *State) Snapshot() []byte {
	b, err := json.Marshal(s)
	if err != nil {
		panic(err)
	}
	return b
}

// Hash identifies the state, for comparing replicas.
func (s *State) Hash() string {
	h := sha256.Sum256(s.Snapshot())
	return hex.EncodeToString(h[:8])
}

// Restore rebuilds a state from Snapshot output.
func Restore(b []byte, bugs Bugs) (*State, error) {
	s := New()
	if err := json.Unmarshal(b, s); err != nil {
		return nil, err
	}
	if s.Jobs == nil {
		s.Jobs = map[uint64]*Job{}
	}
	if s.Sessions == nil {
		s.Sessions = map[uint64]*session{}
	}
	for id, j := range s.Jobs {
		if j.Status == Pending || j.Status == Leased {
			s.open = append(s.open, id)
		}
	}
	slices.Sort(s.open)
	s.Bugs = bugs
	return s, nil
}

// Encode / Decode a command for the Raft log.
func (c Command) Encode() []byte {
	b, err := json.Marshal(c)
	if err != nil {
		panic(err)
	}
	return b
}

func Decode(b []byte) (Command, error) {
	var c Command
	err := json.Unmarshal(b, &c)
	return c, err
}
