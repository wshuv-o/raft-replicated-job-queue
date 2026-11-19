// Package lincheck checks histories of concurrent operations for
// linearizability, using the Wing & Gong search with Lowe's memoization, the
// algorithm Porcupine uses (github.com/anishathalye/porcupine). It's
// written from the papers rather than imported, to keep the repo dependency-free.
//
// A history is linearizable if every operation can be given a single instant
// between its call and its return, such that applying the operations in that
// order to a sequential model gives exactly the outputs that were observed.
package lincheck

import (
	"fmt"
	"sort"
	"time"
)

// Operation is one completed call in a history. Call and Return are
// timestamps from one clock; only their order matters.
type Operation struct {
	Client int
	Input  any
	Output any
	Call   int64
	Return int64
}

// Model is a sequential specification. States must be treated as immutable:
// Step returns a new state rather than changing its argument.
type Model struct {
	Init func() any
	// Step reports whether output is a legal result of applying input to
	// state, and the resulting state.
	Step func(state, input, output any) (bool, any)
	// Key returns a string that is equal for equal states (used to memoize).
	Key func(state any) string
	// Describe formats an operation for error messages (optional).
	Describe func(input, output any) string
}

// Result of a check.
type Result struct {
	OK       bool
	TimedOut bool
	// On failure: the longest prefix of operations that could be linearized.
	Linearized []int
	Explored   int
}

type entry struct {
	isCall bool
	id     int
	time   int64
	input  any
	output any
	match  *entry // call -> its return
	prev   *entry
	next   *entry
}

// bitset of linearized operation ids.
type bitset []uint64

func newBitset(n int) bitset   { return make(bitset, (n+63)/64) }
func (b bitset) set(i int)     { b[i/64] |= 1 << (i % 64) }
func (b bitset) clear(i int)   { b[i/64] &^= 1 << (i % 64) }
func (b bitset) clone() bitset { return append(bitset(nil), b...) }
func (b bitset) equal(o bitset) bool {
	for i := range b {
		if b[i] != o[i] {
			return false
		}
	}
	return true
}
func (b bitset) hash() uint64 {
	var h uint64 = 14695981039346656037
	for _, w := range b {
		h ^= w
		h *= 1099511628211
	}
	return h
}

type cacheEntry struct {
	lin   bitset
	state string
}

type frame struct {
	call  *entry
	state any
}

// Check decides whether history is linearizable with respect to m. A zero
// timeout means no limit.
func Check(m Model, history []Operation, timeout time.Duration) Result {
	n := len(history)
	if n == 0 {
		return Result{OK: true}
	}
	// Build the event list: calls and returns sorted by time. At equal times
	// calls go first, which treats touching operations as concurrent (the
	// permissive choice, so ties can't produce false alarms).
	evs := make([]*entry, 0, 2*n)
	for i, op := range history {
		c := &entry{isCall: true, id: i, time: op.Call, input: op.Input}
		r := &entry{id: i, time: op.Return, output: op.Output}
		c.match = r
		evs = append(evs, c, r)
	}
	sort.SliceStable(evs, func(a, b int) bool {
		if evs[a].time != evs[b].time {
			return evs[a].time < evs[b].time
		}
		return evs[a].isCall && !evs[b].isCall
	})
	head := &entry{id: -1}
	cur := head
	for _, e := range evs {
		cur.next = e
		e.prev = cur
		cur = e
	}

	lift := func(e *entry) {
		e.prev.next = e.next
		if e.next != nil {
			e.next.prev = e.prev
		}
		r := e.match
		r.prev.next = r.next
		if r.next != nil {
			r.next.prev = r.prev
		}
	}
	unlift := func(e *entry) {
		r := e.match
		r.prev.next = r
		if r.next != nil {
			r.next.prev = r
		}
		e.prev.next = e
		if e.next != nil {
			e.next.prev = e
		}
	}

	var deadline time.Time
	if timeout > 0 {
		deadline = time.Now().Add(timeout)
	}
	state := m.Init()
	lin := newBitset(n)
	cache := map[uint64][]cacheEntry{}
	var stack []frame
	var best []int
	explored := 0

	e := head.next
	for head.next != nil {
		explored++
		if timeout > 0 && explored%4096 == 0 && time.Now().After(deadline) {
			return Result{TimedOut: true, Explored: explored}
		}
		if e.isCall {
			ok, next := m.Step(state, e.input, e.match.output)
			if ok {
				nl := lin.clone()
				nl.set(e.id)
				key := m.Key(next)
				h := nl.hash()
				seen := false
				for _, ce := range cache[h] {
					if ce.state == key && ce.lin.equal(nl) {
						seen = true
						break
					}
				}
				if !seen {
					cache[h] = append(cache[h], cacheEntry{lin: nl, state: key})
					stack = append(stack, frame{call: e, state: state})
					state = next
					lin.set(e.id)
					lift(e)
					if len(stack) > len(best) {
						best = best[:0]
						for _, f := range stack {
							best = append(best, f.call.id)
						}
					}
					e = head.next
					continue
				}
			}
			e = e.next
			continue
		}
		// A return: the op it belongs to must have been linearized already.
		if len(stack) == 0 {
			return failure(best, explored)
		}
		top := stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		state = top.state
		lin.clear(top.call.id)
		unlift(top.call)
		e = top.call.next
	}
	return Result{OK: true, Explored: explored}
}

func failure(best []int, explored int) Result {
	return Result{OK: false, Linearized: append([]int(nil), best...), Explored: explored}
}

// Explain renders a failed result against its history for humans: the
// linearized prefix's last few ops and the first ops that couldn't follow.
func Explain(m Model, history []Operation, r Result) string {
	if r.OK {
		return "linearizable"
	}
	in := map[int]bool{}
	for _, id := range r.Linearized {
		in[id] = true
	}
	desc := func(op Operation) string {
		if m.Describe != nil {
			return m.Describe(op.Input, op.Output)
		}
		return fmt.Sprintf("%v -> %v", op.Input, op.Output)
	}
	s := fmt.Sprintf("not linearizable: best prefix placed %d of %d ops\n", len(r.Linearized), len(history))
	from := max(0, len(r.Linearized)-5)
	for _, id := range r.Linearized[from:] {
		op := history[id]
		s += fmt.Sprintf("  placed  c%d [%d,%d] %s\n", op.Client, op.Call, op.Return, desc(op))
	}
	// The unplaced ops that returned earliest are the ones the search
	// couldn't get past.
	var rest []int
	for i := range history {
		if !in[i] {
			rest = append(rest, i)
		}
	}
	sort.Slice(rest, func(a, b int) bool { return history[rest[a]].Return < history[rest[b]].Return })
	for _, id := range rest[:min(4, len(rest))] {
		op := history[id]
		s += fmt.Sprintf("  stuck   c%d [%d,%d] %s\n", op.Client, op.Call, op.Return, desc(op))
	}
	return s
}
