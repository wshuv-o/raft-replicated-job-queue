package sim

import (
	"os"
	"strconv"
	"testing"
	"time"
)

// seeds returns how many seeds to run: RAFTQ_SEEDS, or def.
func seeds(t *testing.T, def int) int {
	if v := os.Getenv("RAFTQ_SEEDS"); v != "" {
		n, err := strconv.Atoi(v)
		if err != nil {
			t.Fatalf("RAFTQ_SEEDS: %v", err)
		}
		return n
	}
	if testing.Short() {
		return def / 10
	}
	return def
}

// TestSimulator runs the correct implementation under random faults and
// requires every check to pass on every seed.
func TestSimulator(t *testing.T) {
	n := seeds(t, 500)
	first := uint64(1)
	if v := os.Getenv("RAFTQ_FIRST_SEED"); v != "" {
		f, _ := strconv.ParseUint(v, 10, 64)
		first = f
	}
	start := time.Now()
	var ops, events, crashes, partitions, terms, snaps, explored int
	var simMs int64
	maxEv := 0
	for seed := first; seed < first+uint64(n); seed++ {
		r := Run(Options{Seed: seed})
		if !r.OK {
			r2 := Run(Options{Seed: seed, Trace: true})
			t.Fatalf("%s\n%s\n--- trace (last events) ---\n%s", r.Summary(), r.Failure, r2.TraceText())
		}
		ops += r.Ops
		events += r.Events
		maxEv = max(maxEv, r.Events)
		crashes += r.Crashes
		partitions += r.Partitions
		terms += r.Elections
		snaps += r.Snapshots
		explored += r.LinExplored
		simMs += r.SimMs
	}
	t.Logf("%d seeds in %s: %d client ops linearizability-checked, %d events, %.0f s simulated, %d crashes, %d partitions, %d terms with a leader, %d snapshots; most events in one seed %d",
		n, time.Since(start).Round(time.Millisecond), ops, events, float64(simMs)/1000, crashes, partitions, terms, snaps, maxEv)
}

// TestDeterminism: a seed must replay identically, or a failing seed is
// useless. Covers every bug configuration too, since bugs reach code paths
// (leader step-down with requests pending) that clean runs rarely do.
func TestDeterminism(t *testing.T) {
	configs := []Options{{}}
	for _, b := range bugs {
		configs = append(configs, b.opts)
	}
	for _, o := range configs {
		for seed := uint64(470); seed < 490; seed++ {
			o.Seed = seed
			a, b := Run(o), Run(o)
			if a.Digest != b.Digest {
				t.Fatalf("seed %d (%+v) replayed differently: %s %s / %s %s", seed, o, a.Summary(), a.Digest, b.Summary(), b.Digest)
			}
		}
	}
}
