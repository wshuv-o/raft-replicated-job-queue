package server

import (
	"context"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/wshuv-o/raft-replicated-job-queue/client"
)

type testNode struct {
	s   *Server
	srv *http.Server
	url string
}

// Three replicas in this process on real sockets and real files; stop the
// leader and check that the queue keeps working and keeps its data.
func TestClusterSurvivesLeaderLoss(t *testing.T) {
	var lns []net.Listener
	peers := map[int]string{}
	for i := 1; i <= 3; i++ {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		lns = append(lns, ln)
		peers[i] = ln.Addr().String()
	}
	var nodes []*testNode
	var urls []string
	for i := 1; i <= 3; i++ {
		s, err := New(Config{ID: i, Peers: peers, DataDir: t.TempDir(), Logger: log.New(io.Discard, "", 0)})
		if err != nil {
			t.Fatal(err)
		}
		go s.Run()
		srv := &http.Server{Handler: s.Handler()}
		go srv.Serve(lns[i-1])
		n := &testNode{s: s, srv: srv, url: "http://" + peers[i]}
		nodes = append(nodes, n)
		urls = append(urls, n.url)
	}
	defer func() {
		for _, n := range nodes {
			if n.s != nil {
				n.srv.Close()
				n.s.Close()
			}
		}
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	c := client.New(urls, 1)
	var ids []uint64
	for i := 0; i < 10; i++ {
		r, err := c.Enqueue(ctx, fmt.Sprint("job ", i), 3)
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, r.JobID)
	}
	w := client.New(urls, 2)
	l, err := w.Lease(ctx, "w", 10_000)
	if err != nil || !l.Found {
		t.Fatalf("lease: %+v %v", l, err)
	}
	if a, err := w.Ack(ctx, l.JobID, l.Token); err != nil || !a.OK {
		t.Fatalf("ack: %+v %v", a, err)
	}

	// Stop the leader.
	var lead *testNode
	for _, n := range nodes {
		if n.s.Status().Role == "leader" {
			lead = n
		}
	}
	if lead == nil {
		t.Fatal("no leader")
	}
	lead.srv.Close()
	lead.s.Close()
	lead.s = nil

	for i := 0; i < 5; i++ {
		r, err := c.Enqueue(ctx, fmt.Sprint("after ", i), 3)
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, r.JobID)
	}
	got, err := c.Get(ctx, l.JobID)
	if err != nil || got.Status != "acked" {
		t.Fatalf("acked job after failover: %+v %v", got, err)
	}
	stats, err := c.Stats(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if total := stats["pending"] + stats["leased"] + stats["acked"] + stats["dead"]; total != len(ids) {
		t.Fatalf("%d jobs, enqueued %d: %v", total, len(ids), stats)
	}

	// Metrics are exposed.
	for _, n := range nodes {
		if n.s == nil {
			continue
		}
		resp, err := http.Get(n.url + "/metrics")
		if err != nil {
			t.Fatal(err)
		}
		b, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		for _, want := range []string{"raftq_term ", "raftq_commit_index ", "raftq_leader_changes_total ", "raftq_queue_depth "} {
			if !strings.Contains(string(b), want) {
				t.Fatalf("metrics missing %q", want)
			}
		}
	}
}
