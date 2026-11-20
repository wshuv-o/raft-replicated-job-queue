package lincheck

import (
	"fmt"
	"math/rand/v2"
	"testing"

	"github.com/wshuv-o/raft-replicated-job-queue/queue"
)

// A register: input {write bool, v int}, output int (value read).
type regIn struct {
	write bool
	v     int
}

var register = Model{
	Init: func() any { return 0 },
	Step: func(s, in, out any) (bool, any) {
		i := in.(regIn)
		if i.write {
			return true, i.v
		}
		return out.(int) == s.(int), s
	},
	Key: func(s any) string { return fmt.Sprint(s) },
}

func TestRegisterHistories(t *testing.T) {
	// write(1) overlaps a read that sees 1, then a later read sees 0: stale.
	stale := []Operation{
		{Client: 1, Input: regIn{true, 1}, Output: 0, Call: 0, Return: 10},
		{Client: 2, Input: regIn{false, 0}, Output: 1, Call: 1, Return: 2},
		{Client: 3, Input: regIn{false, 0}, Output: 0, Call: 3, Return: 4},
	}
	if Check(register, stale, 0).OK {
		t.Fatal("stale read after a newer read accepted")
	}
	// The same reads in the other order are fine (write lands between them).
	ok := []Operation{
		{Client: 1, Input: regIn{true, 1}, Output: 0, Call: 0, Return: 10},
		{Client: 2, Input: regIn{false, 0}, Output: 0, Call: 1, Return: 2},
		{Client: 3, Input: regIn{false, 0}, Output: 1, Call: 3, Return: 4},
	}
	if !Check(register, ok, 0).OK {
		t.Fatal("linearizable history rejected")
	}
	// A read that finishes before a write starts can't see it.
	early := []Operation{
		{Client: 2, Input: regIn{false, 0}, Output: 1, Call: 0, Return: 1},
		{Client: 1, Input: regIn{true, 1}, Output: 0, Call: 2, Return: 3},
	}
	if Check(register, early, 0).OK {
		t.Fatal("read from the future accepted")
	}
}

// The model and the real state machine are written separately. Run random
// sequential histories through the real one and require the model to accept
// them, so the two can't silently disagree.
func TestQueueModelMatchesStateMachine(t *testing.T) {
	rng := rand.New(rand.NewPCG(1, 2))
	for trial := 0; trial < 300; trial++ {
		s := queue.New()
		var h []Operation
		now := int64(0)
		var held []queue.Result
		for i := 0; i < 40; i++ {
			now += rng.Int64N(60)
			var c queue.Command
			switch r := rng.IntN(10); {
			case r < 3:
				c = queue.Command{Op: queue.OpEnqueue, MaxAttempts: 1 + rng.IntN(3)}
			case r < 6:
				c = queue.Command{Op: queue.OpLease, VisibilityMs: 20 + rng.Int64N(150)}
			case r < 8 && len(held) > 0:
				l := held[rng.IntN(len(held))]
				op := queue.OpAck
				if rng.IntN(3) == 0 {
					op = queue.OpNack
				}
				c = queue.Command{Op: op, JobID: l.JobID, Token: l.Token}
			default:
				c = queue.Command{Op: queue.OpGet, JobID: uint64(rng.IntN(6))}
			}
			c.Now = now
			var res queue.Result
			if c.Op == queue.OpGet {
				res = s.Get(c.JobID)
			} else {
				res = s.Apply(c)
			}
			if c.Op == queue.OpLease && res.Found {
				held = append(held, res)
			}
			h = append(h, Operation{Client: 1, Input: c, Output: res, Call: int64(2 * i), Return: int64(2*i + 1)})
		}
		if r := Check(QueueModel, h, 0); !r.OK {
			t.Fatalf("trial %d: model rejects the state machine's own history:\n%s", trial, Explain(QueueModel, h, r))
		}
	}
}

// And a doctored history must be rejected: a job acked, then read back as
// pending.
func TestQueueModelRejectsLostAck(t *testing.T) {
	h := []Operation{
		{Client: 1, Input: queue.Command{Op: queue.OpEnqueue}, Output: queue.Result{OK: true, JobID: 1, Now: 1}, Call: 0, Return: 1},
		{Client: 1, Input: queue.Command{Op: queue.OpLease, VisibilityMs: 100}, Output: queue.Result{OK: true, Found: true, JobID: 1, Token: 1, Attempt: 1, ExpireAt: 102, Now: 2}, Call: 2, Return: 3},
		{Client: 1, Input: queue.Command{Op: queue.OpAck, JobID: 1, Token: 1}, Output: queue.Result{OK: true, JobID: 1, Status: queue.Acked, Now: 3}, Call: 4, Return: 5},
		{Client: 2, Input: queue.Command{Op: queue.OpGet, JobID: 1}, Output: queue.Result{OK: true, Found: true, Status: queue.Leased, Attempt: 1}, Call: 6, Return: 7},
	}
	if Check(QueueModel, h, 0).OK {
		t.Fatal("lost ack accepted")
	}
}
