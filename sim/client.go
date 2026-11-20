package sim

import (
	"fmt"

	"github.com/wshuv-o/raft-replicated-job-queue/lincheck"
	"github.com/wshuv-o/raft-replicated-job-queue/queue"
)

// client runs one operation at a time, like a worker or producer process.
// It retries an operation (same session sequence number) until it gets a
// definite answer, so every operation in the history has a known outcome.
type client struct {
	s       *Sim
	id      int
	seq     uint64
	opsLeft int
	target  int
	done    bool

	op       int // id of the current op; 0 = none
	opCount  int
	cmd      queue.Command
	call     int64
	gen      int           // bumps whenever a resend is scheduled; stale timers check it
	held     *queue.Result // lease currently held
	maxJobID uint64
}

func (c *client) next() {
	s := c.s
	if s.failure != "" {
		return
	}
	if c.opsLeft == 0 {
		c.done = true
		return
	}
	c.opsLeft--
	var cmd queue.Command
	r := s.rng.IntN(100)
	switch {
	case c.held != nil && r < 65:
		cmd = queue.Command{Op: queue.OpAck, JobID: c.held.JobID, Token: c.held.Token}
	case c.held != nil && r < 85:
		cmd = queue.Command{Op: queue.OpNack, JobID: c.held.JobID, Token: c.held.Token}
	default:
		if c.held != nil {
			c.held = nil // abandon: the lease will expire
		}
		switch r = s.rng.IntN(100); {
		case r < 40:
			cmd = queue.Command{Op: queue.OpEnqueue, Payload: []byte(fmt.Sprintf("c%d-%d", c.id, c.opCount)),
				MaxAttempts: 1 + s.rng.IntN(3)}
		case r < 70:
			cmd = queue.Command{Op: queue.OpLease, Worker: fmt.Sprintf("w%d", c.id), VisibilityMs: s.intn(50, 800)}
		default:
			cmd = queue.Command{Op: queue.OpGet, JobID: uint64(s.intn(1, int64(c.knownJobs())+1))}
		}
	}
	if cmd.Op != queue.OpGet {
		c.seq++
		cmd.Client = uint64(c.id)
		cmd.Seq = c.seq
	}
	c.opCount++
	c.op = c.opCount
	c.cmd = cmd
	c.logicalCall()
	c.sendCurrent()
}

func (c *client) knownJobs() uint64 {
	m := uint64(0)
	for _, o := range c.s.clients {
		m = max(m, o.maxJobID)
	}
	return m
}

func (c *client) logicalCall() {
	c.s.logical++
	c.call = c.s.logical
}

func (c *client) sendCurrent() {
	s := c.s
	c.gen++
	gen := c.gen
	op := c.op
	dst := c.target
	if c.cmd.Op == queue.OpGet && s.rng.IntN(2) == 0 {
		dst = 1 + s.rng.IntN(len(s.nodes)) // reads may go to any node
	}
	cmd := c.cmd
	n := s.nodes[dst-1]
	s.send(0, dst, func() { s.request(n, c.id, op, cmd) })
	s.at(clientTimeout+s.intn(0, 100), func() {
		if c.op == op && c.gen == gen {
			c.target = 1 + s.rng.IntN(len(s.nodes))
			c.sendCurrent()
		}
	})
}

func (c *client) onResponse(op int, resp response) {
	s := c.s
	if op != c.op || s.failure != "" {
		return // a late answer to an operation we've already finished
	}
	switch {
	case resp.notLeader:
		if resp.hint != 0 {
			c.target = resp.hint
		} else {
			c.target = 1 + s.rng.IntN(len(s.nodes))
		}
		c.retryAfter(op, s.intn(5, 20))
		return
	case resp.retry:
		c.retryAfter(op, s.intn(10, 40))
		return
	}
	s.logical++
	s.history = append(s.history, lincheck.Operation{
		Client: c.id, Input: c.cmd, Output: resp.res, Call: c.call, Return: s.logical,
	})
	switch c.cmd.Op {
	case queue.OpEnqueue:
		if resp.res.OK {
			c.maxJobID = max(c.maxJobID, resp.res.JobID)
		}
	case queue.OpLease:
		if resp.res.Found {
			r := resp.res
			c.held = &r
		}
	case queue.OpAck, queue.OpNack:
		c.held = nil
	}
	c.op = 0
	// Think time spreads a client's operations across the fault phase.
	think := s.intn(0, 300)
	if c.held != nil {
		think = s.intn(0, 400) // "working" on the job; may outlive the lease
	}
	s.at(think, c.next)
}

// retryAfter resends the current op after a backoff, cancelling its timeout.
func (c *client) retryAfter(op int, d int64) {
	c.gen++
	gen := c.gen
	c.s.at(d, func() {
		if c.op == op && c.gen == gen {
			c.sendCurrent()
		}
	})
}
