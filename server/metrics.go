package server

import (
	"fmt"
	"io"
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

// metrics is a small hand-written Prometheus text exporter (no client
// library, to keep the module dependency-free).
type metrics struct {
	leaderChanges  atomic.Uint64
	elections      atomic.Uint64
	unknownSenders atomic.Uint64
	snapsSent      atomic.Uint64
	tornBytes      int64
	lastCount      time.Time // guarded by Server.mu
	oldestPending  float64   // guarded by Server.mu

	mu       sync.Mutex
	requests map[[2]string]uint64 // {op, code}
	latency  map[string]*histogram
	fsync    *histogram
	tErrs    map[int]uint64
	peers    []int
}

var latencyBuckets = []float64{0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5}
var fsyncBuckets = []float64{0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 1}

type histogram struct {
	mu      sync.Mutex
	buckets []float64
	counts  []uint64
	sum     float64
	n       uint64
}

func newHistogram(b []float64) *histogram {
	return &histogram{buckets: b, counts: make([]uint64, len(b))}
}

func (h *histogram) observe(d time.Duration) {
	v := d.Seconds()
	h.mu.Lock()
	defer h.mu.Unlock()
	for i, b := range h.buckets {
		if v <= b {
			h.counts[i]++
		}
	}
	h.sum += v
	h.n++
}

func (h *histogram) write(w io.Writer, name, labels string) {
	h.mu.Lock()
	defer h.mu.Unlock()
	sep := ""
	if labels != "" {
		sep = ","
	}
	for i, b := range h.buckets {
		fmt.Fprintf(w, "%s_bucket{%s%sle=\"%g\"} %d\n", name, labels, sep, b, h.counts[i])
	}
	fmt.Fprintf(w, "%s_bucket{%s%sle=\"+Inf\"} %d\n", name, labels, sep, h.n)
	if labels != "" {
		labels = "{" + labels + "}"
	}
	fmt.Fprintf(w, "%s_sum%s %g\n%s_count%s %d\n", name, labels, h.sum, name, labels, h.n)
}

func newMetrics(peers []int) *metrics {
	return &metrics{
		requests: map[[2]string]uint64{},
		latency:  map[string]*histogram{},
		fsync:    newHistogram(fsyncBuckets),
		tErrs:    map[int]uint64{},
		peers:    peers,
	}
}

func (m *metrics) request(op, code string, d time.Duration) {
	m.mu.Lock()
	m.requests[[2]string{op, code}]++
	h := m.latency[op]
	if h == nil {
		h = newHistogram(latencyBuckets)
		m.latency[op] = h
	}
	m.mu.Unlock()
	if code != "not_leader" {
		// Latency SLI covers everything except redirects (the client
		// re-sends those to the leader at once). Timeouts count, as 5 s.
		h.observe(d)
	}
}

func (m *metrics) transportErr(peer int) {
	m.mu.Lock()
	m.tErrs[peer]++
	m.mu.Unlock()
}

func b2i(b bool) int {
	if b {
		return 1
	}
	return 0
}

func (m *metrics) write(w io.Writer, st Status) {
	g := func(name, help string, v any) {
		fmt.Fprintf(w, "# HELP %s %s\n# TYPE %s gauge\n%s %v\n", name, help, name, name, v)
	}
	c := func(name, help string, v any) {
		fmt.Fprintf(w, "# HELP %s %s\n# TYPE %s counter\n%s %v\n", name, help, name, name, v)
	}
	g("raftq_term", "Current Raft term.", st.Term)
	g("raftq_is_leader", "1 if this node is the leader.", b2i(st.Role == "leader"))
	g("raftq_leader_id", "Leader this node knows of (0 = none).", st.Leader)
	g("raftq_commit_index", "Highest log index known committed.", st.Commit)
	g("raftq_applied_index", "Highest log index applied to the queue.", st.Applied)
	g("raftq_last_log_index", "Last index in this node's log.", st.LastIndex)
	g("raftq_snapshot_index", "Index of the latest snapshot.", st.SnapshotIndex)
	c("raftq_leader_changes_total", "Times this node saw the leader change.", m.leaderChanges.Load())
	c("raftq_elections_started_total", "Elections this node started.", m.elections.Load())
	c("raftq_unknown_sender_messages_total", "Raft messages dropped because the sender is not in this node's peer list.", m.unknownSenders.Load())
	c("raftq_snapshots_sent_total", "InstallSnapshot messages sent to followers.", m.snapsSent.Load())
	g("raftq_wal_torn_tail_bytes", "Bytes cut from a torn WAL tail at startup.", m.tornBytes)

	fmt.Fprintf(w, "# HELP raftq_queue_jobs Jobs by status, in this replica's state.\n# TYPE raftq_queue_jobs gauge\n")
	var statuses []string
	for s := range st.Jobs {
		statuses = append(statuses, s)
	}
	sort.Strings(statuses)
	for _, s := range statuses {
		fmt.Fprintf(w, "raftq_queue_jobs{status=%q} %d\n", s, st.Jobs[s])
	}
	g("raftq_queue_depth", "Jobs not yet finished (pending + leased).", st.Jobs["pending"]+st.Jobs["leased"])
	m.mu.Lock()
	defer m.mu.Unlock()
	g("raftq_oldest_pending_job_age_seconds", "Age of the oldest pending job.", m.oldestPending)

	fmt.Fprintf(w, "# HELP raftq_requests_total Client requests by op and result code.\n# TYPE raftq_requests_total counter\n")
	var keys [][2]string
	for k := range m.requests {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool { return keys[i][0]+keys[i][1] < keys[j][0]+keys[j][1] })
	for _, k := range keys {
		fmt.Fprintf(w, "raftq_requests_total{op=%q,code=%q} %d\n", k[0], k[1], m.requests[k])
	}
	fmt.Fprintf(w, "# HELP raftq_request_duration_seconds Client request latency (answered requests).\n# TYPE raftq_request_duration_seconds histogram\n")
	var ops []string
	for op := range m.latency {
		ops = append(ops, op)
	}
	sort.Strings(ops)
	for _, op := range ops {
		m.latency[op].write(w, "raftq_request_duration_seconds", fmt.Sprintf("op=%q", op))
	}
	fmt.Fprintf(w, "# HELP raftq_fsync_duration_seconds Time to make a batch durable.\n# TYPE raftq_fsync_duration_seconds histogram\n")
	m.fsync.write(w, "raftq_fsync_duration_seconds", "")
	fmt.Fprintf(w, "# HELP raftq_transport_errors_total Failed sends to a peer.\n# TYPE raftq_transport_errors_total counter\n")
	for _, p := range m.peers {
		fmt.Fprintf(w, "raftq_transport_errors_total{peer=\"%d\"} %d\n", p, m.tErrs[p])
	}
}
