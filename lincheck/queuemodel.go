package lincheck

import (
	"fmt"
	"strings"

	"github.com/wshuv-o/raft-replicated-job-queue/queue"
)

// QueueModel is a sequential specification of the job queue, written
// separately from package queue so that a bug in the real state machine
// doesn't silently become the reference.
//
// Inputs are queue.Command values (Op "get" for reads), outputs queue.Result.
// The state machine's time isn't known to the client, so the model takes it
// from the output (Result.Now) and only requires it never to go backwards.
var QueueModel = Model{
	Init:     func() any { return qstate{next: 1, nextTok: 1} },
	Step:     queueStep,
	Key:      func(s any) string { return s.(qstate).key() },
	Describe: describeQueueOp,
}

type qjob struct {
	status   string
	attempts int
	max      int
	token    uint64
	expire   int64
}

type qstate struct {
	next, nextTok uint64
	now           int64
	jobs          []qjob // job id i+1
}

func (s qstate) clone() qstate {
	s.jobs = append([]qjob(nil), s.jobs...)
	return s
}

func (s qstate) key() string {
	var b strings.Builder
	fmt.Fprintf(&b, "%d/%d/%d", s.next, s.nextTok, s.now)
	for _, j := range s.jobs {
		fmt.Fprintf(&b, "|%c%d.%d.%d", j.status[0], j.attempts, j.token, j.expire)
	}
	return b.String()
}

func queueStep(st, in, out any) (bool, any) {
	s := st.(qstate)
	c := in.(queue.Command)
	r := out.(queue.Result)

	if c.Op == queue.OpGet {
		if c.JobID == 0 || c.JobID > uint64(len(s.jobs)) {
			return r.OK && !r.Found, s
		}
		j := s.jobs[c.JobID-1]
		return r.OK && r.Found && r.Status == j.status && r.Attempt == j.attempts, s
	}

	if r.Now < s.now {
		return false, s
	}
	s = s.clone()
	s.now = r.Now

	switch c.Op {
	case queue.OpEnqueue:
		if !r.OK || r.JobID != s.next {
			return false, s
		}
		max := c.MaxAttempts
		if max <= 0 {
			max = queue.DefaultMaxAttempts
		}
		s.jobs = append(s.jobs, qjob{status: queue.Pending, max: max})
		s.next++
		return true, s

	case queue.OpLease:
		for i := range s.jobs {
			j := &s.jobs[i]
			if j.status == queue.Leased && j.expire <= s.now {
				j.token, j.expire = 0, 0
				if j.attempts >= j.max {
					j.status = queue.Dead
				} else {
					j.status = queue.Pending
				}
			}
		}
		for i := range s.jobs {
			j := &s.jobs[i]
			if j.status != queue.Pending {
				continue
			}
			j.status = queue.Leased
			j.attempts++
			j.token = s.nextTok
			s.nextTok++
			j.expire = s.now + c.VisibilityMs
			ok := r.OK && r.Found && r.JobID == uint64(i+1) && r.Token == j.token &&
				r.Attempt == j.attempts && r.ExpireAt == j.expire
			return ok, s
		}
		return r.OK && !r.Found, s

	case queue.OpAck, queue.OpNack:
		errc := ""
		var j *qjob
		switch {
		case c.JobID == 0 || c.JobID > uint64(len(s.jobs)):
			errc = queue.ErrNotFound
		default:
			j = &s.jobs[c.JobID-1]
			if j.status != queue.Leased || j.token != c.Token {
				errc = queue.ErrStaleLease
			} else if s.now >= j.expire {
				errc = queue.ErrExpired
			}
		}
		if errc != "" {
			return !r.OK && r.Err == errc, s
		}
		j.token, j.expire = 0, 0
		if c.Op == queue.OpAck {
			j.status = queue.Acked
		} else if j.attempts >= j.max {
			j.status = queue.Dead
		} else {
			j.status = queue.Pending
		}
		return r.OK && r.Status == j.status, s
	}
	return false, s
}

func describeQueueOp(in, out any) string {
	c := in.(queue.Command)
	r := out.(queue.Result)
	res := ""
	switch {
	case r.Err != "":
		res = r.Err
	case c.Op == queue.OpLease && !r.Found:
		res = "empty"
	case c.Op == queue.OpLease:
		res = fmt.Sprintf("job %d token %d attempt %d expires %d", r.JobID, r.Token, r.Attempt, r.ExpireAt)
	case c.Op == queue.OpGet && !r.Found:
		res = "not found"
	case c.Op == queue.OpGet:
		res = fmt.Sprintf("%s attempts=%d", r.Status, r.Attempt)
	default:
		res = fmt.Sprintf("ok job %d %s", r.JobID, r.Status)
	}
	arg := ""
	switch c.Op {
	case queue.OpLease:
		arg = fmt.Sprintf("vis=%d", c.VisibilityMs)
	case queue.OpAck, queue.OpNack:
		arg = fmt.Sprintf("job=%d token=%d", c.JobID, c.Token)
	case queue.OpGet:
		arg = fmt.Sprintf("job=%d", c.JobID)
	}
	at := ""
	if c.Op != queue.OpGet {
		at = fmt.Sprintf(" @%d", r.Now)
	}
	return fmt.Sprintf("%s(%s) -> %s%s", c.Op, arg, res, at)
}
