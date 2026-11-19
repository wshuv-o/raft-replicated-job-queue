package queue

import "testing"

func TestLeaseAckNackDeadLetter(t *testing.T) {
	s := New()
	r := s.Apply(Command{Op: OpEnqueue, Now: 0, Payload: []byte("run-1"), MaxAttempts: 2})
	if !r.OK || r.JobID != 1 {
		t.Fatalf("enqueue: %+v", r)
	}
	l1 := s.Apply(Command{Op: OpLease, Now: 10, Worker: "a", VisibilityMs: 100})
	if !l1.Found || l1.JobID != 1 || l1.Attempt != 1 || l1.ExpireAt != 110 {
		t.Fatalf("lease: %+v", l1)
	}
	if r := s.Apply(Command{Op: OpLease, Now: 20, Worker: "b", VisibilityMs: 100}); r.Found {
		t.Fatalf("job leased twice: %+v", r)
	}
	// Lease expires; the next lease takes it as attempt 2.
	l2 := s.Apply(Command{Op: OpLease, Now: 110, Worker: "b", VisibilityMs: 100})
	if !l2.Found || l2.Attempt != 2 || l2.Token == l1.Token {
		t.Fatalf("re-lease: %+v", l2)
	}
	// The first worker's ack is now stale.
	if r := s.Apply(Command{Op: OpAck, Now: 120, JobID: 1, Token: l1.Token}); r.OK || r.Err != ErrStaleLease {
		t.Fatalf("stale ack: %+v", r)
	}
	// Nack on the last attempt dead-letters.
	if r := s.Apply(Command{Op: OpNack, Now: 130, JobID: 1, Token: l2.Token}); !r.OK || r.Status != Dead {
		t.Fatalf("nack: %+v", r)
	}
	if g := s.Get(1); g.Status != Dead {
		t.Fatalf("get: %+v", g)
	}
}

func TestAckAfterExpiryIsRejected(t *testing.T) {
	s := New()
	s.Apply(Command{Op: OpEnqueue})
	l := s.Apply(Command{Op: OpLease, Now: 0, VisibilityMs: 50})
	if r := s.Apply(Command{Op: OpAck, Now: 50, JobID: 1, Token: l.Token}); r.Err != ErrExpired {
		t.Fatalf("%+v", r)
	}
}

func TestRetriedRequestAppliesOnce(t *testing.T) {
	for _, bug := range []bool{false, true} {
		s := New()
		s.Bugs.NoDedupe = bug
		a := s.Apply(Command{Client: 7, Seq: 1, Op: OpEnqueue, Now: 5})
		b := s.Apply(Command{Client: 7, Seq: 1, Op: OpEnqueue, Now: 9}) // retry after a leader change
		jobs := len(s.Jobs)
		if !bug && (jobs != 1 || a.JobID != b.JobID || a.Now != b.Now) {
			t.Fatalf("dedupe: %d jobs, %+v vs %+v", jobs, a, b)
		}
		if bug && jobs != 2 {
			t.Fatalf("bug should double-enqueue, got %d", jobs)
		}
	}
}

func TestSnapshotRestoreIsIdentical(t *testing.T) {
	s := New()
	for i := 0; i < 5; i++ {
		s.Apply(Command{Client: 1, Seq: uint64(i + 1), Op: OpEnqueue, Now: int64(i)})
	}
	s.Apply(Command{Op: OpLease, Now: 10, VisibilityMs: 100})
	s.Apply(Command{Op: OpLease, Now: 11, VisibilityMs: 100})
	r, err := Restore(s.Snapshot(), Bugs{})
	if err != nil {
		t.Fatal(err)
	}
	if r.Hash() != s.Hash() {
		t.Fatal("hash differs after restore")
	}
	// And they keep behaving identically.
	a := s.Apply(Command{Op: OpLease, Now: 200, VisibilityMs: 100})
	b := r.Apply(Command{Op: OpLease, Now: 200, VisibilityMs: 100})
	if a.JobID != b.JobID || a.Token != b.Token || r.Hash() != s.Hash() {
		t.Fatalf("diverged: %+v vs %+v", a, b)
	}
}
