package sim

import (
	"os"
	"runtime"
	"strconv"
	"testing"

	"github.com/wshuv-o/raft-replicated-job-queue/queue"
	"github.com/wshuv-o/raft-replicated-job-queue/raft"
)

type injected struct {
	name string
	opts Options
	// seed is the first seed (counting from 1) on which the simulator
	// catches this bug, found by TestHuntBugs. kind is what caught it.
	seed uint64
	kind string
}

var bugs = []injected{
	{name: "VoteIgnoresLog", opts: Options{RaftBugs: raft.Bugs{VoteIgnoresLog: true}}, seed: 1, kind: "state-machine-safety"},
	{name: "CommitPrevTerm", opts: Options{RaftBugs: raft.Bugs{CommitPrevTerm: true}}, seed: 1859, kind: "state-machine-safety"},
	{name: "CommitPrevTermNoNoop", opts: Options{RaftBugs: raft.Bugs{CommitPrevTerm: true, SkipNoop: true}}, seed: 1006, kind: "state-machine-safety"},
	{name: "SkipNoop", opts: Options{RaftBugs: raft.Bugs{SkipNoop: true}}, seed: 7, kind: "liveness"},
	{name: "FollowerReads", opts: Options{FollowerReads: true}, seed: 1, kind: "linearizability"},
	{name: "StaleLeaderReads", opts: Options{StaleLeaderReads: true}, seed: 6, kind: "linearizability"},
	{name: "AckBeforeFsync", opts: Options{AckBeforeFsync: true}, seed: 20, kind: "committed-entry-overwritten"},
	{name: "NoDedupe", opts: Options{QueueBugs: queue.Bugs{NoDedupe: true}}, seed: 1, kind: "queue-invariant"},
}

// TestInjectedBugsAreCaught replays each bug's pinned seed and requires the
// simulator to fail it, with the same kind of failure as when it was found.
// If a change to the simulator shifts the random stream, re-pin the seeds
// with TestHuntBugs.
func TestInjectedBugsAreCaught(t *testing.T) {
	for _, b := range bugs {
		t.Run(b.name, func(t *testing.T) {
			if b.seed == 0 {
				t.Skip("no seed pinned yet")
			}
			o := b.opts
			o.Seed = b.seed
			r := Run(o)
			if r.OK {
				t.Fatalf("seed %d no longer catches %s", b.seed, b.name)
			}
			if r.Kind != b.kind {
				t.Fatalf("seed %d caught %s as %q, pinned as %q: %s", b.seed, b.name, r.Kind, b.kind, r.Failure)
			}
			t.Logf("%s", r.Failure)
		})
	}
}

// TestHuntBugs searches seeds 1..RAFTQ_HUNT for the first one that catches
// each injected bug, and reports how many of the seeds catch it.
func TestHuntBugs(t *testing.T) {
	v := os.Getenv("RAFTQ_HUNT")
	if v == "" {
		t.Skip("set RAFTQ_HUNT=<max seeds>")
	}
	limit, _ := strconv.ParseUint(v, 10, 64)
	only := os.Getenv("RAFTQ_HUNT_ONLY")
	var lastSys uint64
	for _, b := range bugs {
		if only != "" && only != b.name {
			continue
		}
		var first uint64
		var firstKind, firstMsg string
		caught := 0
		kinds := map[string]int{}
		msgs := map[string]bool{}
		firstOf := map[string]uint64{}
		for seed := uint64(1); seed <= limit; seed++ {
			o := b.opts
			o.Seed = seed
			if os.Getenv("RAFTQ_NO_BOUNDS") != "" {
				o.MaxEvents = 1 << 30 // diagnostics: reproduce runs before the bound existed
			}
			r := Run(o)
			var ms runtime.MemStats
			runtime.ReadMemStats(&ms)
			if ms.Sys > lastSys+(64<<20) {
				t.Logf("  memory: Sys %d MB -> %d MB after %s seed %d (%s, %d events, peak queue %d)", lastSys>>20, ms.Sys>>20, b.name, seed, r.Kind, r.Events, r.PeakQueued)
				lastSys = ms.Sys
			}
			if !r.OK {
				caught++
				kinds[r.Kind]++
				if firstOf[r.Kind] == 0 {
					firstOf[r.Kind] = seed
				}
				if r.Kind == "panic" {
					msgs[r.Failure] = true
				}
				if first == 0 {
					first, firstKind, firstMsg = seed, r.Kind, r.Failure
				}
			}
		}
		for m := range msgs {
			t.Logf("  panic: %s", m)
		}
		t.Logf("%-17s first seed %d (%s), caught by %d of %d seeds %v first-by-kind %v\n    %s", b.name, first, firstKind, caught, limit, kinds, firstOf, firstMsg)
	}
}
