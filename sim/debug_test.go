package sim

import (
	"os"
	"strconv"
	"testing"
)

// TestDebugSeed replays RAFTQ_DEBUG_SEED with a verbose trace.
func TestDebugSeed(t *testing.T) {
	v := os.Getenv("RAFTQ_DEBUG_SEED")
	if v == "" {
		t.Skip("set RAFTQ_DEBUG_SEED")
	}
	seed, _ := strconv.ParseUint(v, 10, 64)
	r := Run(Options{Seed: seed, Trace: true, Verbose: os.Getenv("RAFTQ_VERBOSE") != ""})
	t.Logf("%s\n%s\n%s", r.Summary(), r.Failure, r.TraceText())
}
