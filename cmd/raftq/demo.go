package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"net/http"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/wshuv-o/raft-replicated-job-queue/client"
	"github.com/wshuv-o/raft-replicated-job-queue/server"
)

// runDemo starts three nodes, puts producers and workers on them, kills the
// leader mid-load, restarts it later, then checks through linearizable reads
// that every acknowledged job is still acknowledged and nothing was enqueued
// twice.
func runDemo(args []string) {
	fs := flag.NewFlagSet("demo", flag.ExitOnError)
	base := fs.Int("base-port", 7101, "first port")
	duration := fs.Duration("duration", 12*time.Second, "how long to run load")
	killAt := fs.Duration("kill-at", 4*time.Second, "when to kill the leader")
	restartAfter := fs.Duration("restart-after", 3*time.Second, "restart the killed node after this long")
	producers := fs.Int("producers", 4, "producer clients")
	workers := fs.Int("workers", 4, "worker clients")
	fs.Parse(args)

	dir, err := os.MkdirTemp("", "raftq-demo-")
	if err != nil {
		log.Fatal(err)
	}
	c, err := newCluster(*base, dir)
	if err != nil {
		log.Fatal(err)
	}
	defer c.stop()
	for i := 0; i < 3; i++ {
		if err := c.start(i); err != nil {
			log.Fatal(err)
		}
	}
	fmt.Printf("cluster: %v (data and logs in %s)\n", c.urls, dir)
	leader, term := waitLeader(c.urls, -1, 0, 10*time.Second)
	if leader < 0 {
		log.Fatal("no leader after 10s")
	}
	fmt.Printf("leader: node %d (term %d)\n", leader+1, term)

	ctx, cancel := context.WithTimeout(context.Background(), *duration+60*time.Second)
	defer cancel()
	var stop atomic.Bool
	var mu sync.Mutex
	enqueued := map[uint64]bool{}
	acked := map[uint64]bool{}
	var enqLat []time.Duration
	var enqDone []time.Time
	var wg sync.WaitGroup
	start := time.Now()

	for p := 0; p < *producers; p++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			cl := client.New(c.urls, uint64(1000+p))
			for n := 0; !stop.Load(); n++ {
				t0 := time.Now()
				r, err := cl.Enqueue(ctx, fmt.Sprintf("agent-run p%d-%d", p, n), 3)
				if err != nil {
					log.Printf("producer %d: %v", p, err)
					return
				}
				mu.Lock()
				enqueued[r.JobID] = true
				enqLat = append(enqLat, time.Since(t0))
				enqDone = append(enqDone, time.Now())
				mu.Unlock()
			}
		}()
	}
	for w := 0; w < *workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			cl := client.New(c.urls, uint64(2000+w))
			for !stop.Load() {
				l, err := cl.Lease(ctx, fmt.Sprintf("worker-%d", w), 10_000)
				if err != nil {
					log.Printf("worker %d: %v", w, err)
					return
				}
				if !l.Found {
					time.Sleep(10 * time.Millisecond)
					continue
				}
				a, err := cl.Ack(ctx, l.JobID, l.Token)
				if err != nil {
					log.Printf("worker %d: %v", w, err)
					return
				}
				if a.OK {
					mu.Lock()
					acked[l.JobID] = true
					mu.Unlock()
				}
			}
		}()
	}

	// Kill the leader mid-load and time the failover.
	time.Sleep(*killAt)
	leader, term = waitLeader(c.urls, -1, 0, 5*time.Second)
	mu.Lock()
	beforeKill := len(enqueued)
	mu.Unlock()
	killed := leader
	killTime := time.Now()
	c.kill(killed)
	fmt.Printf("t=%.1fs: killed leader node %d (term %d) with %d jobs enqueued so far\n",
		killTime.Sub(start).Seconds(), killed+1, term, beforeKill)
	newLeader, newTerm := waitLeader(c.urls, killed, term, 10*time.Second)
	elected := time.Since(killTime)
	fmt.Printf("t=%.1fs: node %d elected in term %d, %d ms after the kill\n",
		time.Since(start).Seconds(), newLeader+1, newTerm, elected.Milliseconds())
	var firstWrite time.Duration
	for firstWrite == 0 && time.Since(killTime) < 10*time.Second {
		mu.Lock()
		for _, t := range enqDone {
			if t.After(killTime) {
				firstWrite = t.Sub(killTime)
				break
			}
		}
		mu.Unlock()
		time.Sleep(5 * time.Millisecond)
	}
	fmt.Printf("first enqueue acknowledged %d ms after the kill\n", firstWrite.Milliseconds())

	time.Sleep(*restartAfter)
	if err := c.start(killed); err != nil {
		log.Fatal(err)
	}
	fmt.Printf("t=%.1fs: restarted node %d from its data directory\n", time.Since(start).Seconds(), killed+1)

	if rest := *duration - time.Since(start); rest > 0 {
		time.Sleep(rest)
	}
	stop.Store(true)
	wg.Wait()
	loadTime := time.Since(start)

	// Verify with linearizable reads.
	v := client.New(c.urls, 9999)
	lostAcked, missing := 0, 0
	for id := range acked {
		r, err := v.Get(ctx, id)
		if err != nil || r.Status != "acked" {
			lostAcked++
		}
	}
	for id := range enqueued {
		r, err := v.Get(ctx, id)
		if err != nil || !r.Found {
			missing++
		}
	}
	stats, err := v.Stats(ctx)
	if err != nil {
		log.Fatal(err)
	}
	total := 0
	for _, n := range stats {
		total += n
	}
	converged := waitConverged(c.urls, 15*time.Second)
	var snaps, changes float64
	for _, u := range c.urls {
		snaps += scrape(u, "raftq_snapshots_sent_total")
		changes = max(changes, scrape(u, "raftq_term"))
	}

	slices.Sort(enqLat)
	pct := func(p float64) time.Duration { return enqLat[int(p*float64(len(enqLat)-1))] }
	slices.SortFunc(enqDone, func(a, b time.Time) int { return a.Compare(b) })
	var gap time.Duration
	for i := 1; i < len(enqDone); i++ {
		gap = max(gap, enqDone[i].Sub(enqDone[i-1]))
	}
	fmt.Printf("\n--- results (%.1fs of load, %d producers, %d workers) ---\n", loadTime.Seconds(), *producers, *workers)
	fmt.Printf("enqueued (client saw ok):   %d\n", len(enqueued))
	fmt.Printf("acked (client saw ok):      %d\n", len(acked))
	fmt.Printf("jobs in the queue:          %d %v\n", total, stats)
	fmt.Printf("acked jobs lost:            %d\n", lostAcked)
	fmt.Printf("enqueued jobs missing:      %d\n", missing)
	fmt.Printf("duplicate jobs:             %d\n", total-len(enqueued))
	fmt.Printf("enqueue latency:            p50 %s  p99 %s  max %s\n", pct(0.5).Round(time.Microsecond), pct(0.99).Round(time.Microsecond), enqLat[len(enqLat)-1].Round(time.Millisecond))
	fmt.Printf("failover:                   new leader %d ms after kill; first write %d ms after kill; longest gap between enqueues %d ms\n",
		elected.Milliseconds(), firstWrite.Milliseconds(), gap.Milliseconds())
	fmt.Printf("replicas converged:         %v (incl. the restarted node)\n", converged)
	fmt.Printf("final term:                 %.0f (snapshots sent to followers: %.0f)\n", changes, snaps)
	if lostAcked != 0 || missing != 0 || total != len(enqueued) || !converged {
		fmt.Println("FAIL")
		os.Exit(1)
	}
	fmt.Println("PASS")
}

func status(url string) (server.Status, bool) {
	hc := http.Client{Timeout: 300 * time.Millisecond}
	resp, err := hc.Get(url + "/status")
	if err != nil {
		return server.Status{}, false
	}
	defer resp.Body.Close()
	var st server.Status
	return st, json.NewDecoder(resp.Body).Decode(&st) == nil
}

// waitLeader polls until a node other than skip is leader in a term above
// minTerm. Returns its 0-based index and term.
func waitLeader(urls []string, skip int, minTerm uint64, timeout time.Duration) (int, uint64) {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		for i, u := range urls {
			if i == skip {
				continue
			}
			if st, ok := status(u); ok && st.Role == "leader" && st.Term > minTerm {
				return i, st.Term
			}
		}
		time.Sleep(5 * time.Millisecond)
	}
	return -1, 0
}

func waitConverged(urls []string, timeout time.Duration) bool {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		var sts []server.Status
		for _, u := range urls {
			if st, ok := status(u); ok {
				sts = append(sts, st)
			}
		}
		if len(sts) == len(urls) {
			same := true
			for _, st := range sts[1:] {
				if st.Applied != sts[0].Applied || st.StateHash != sts[0].StateHash {
					same = false
				}
			}
			if same {
				return true
			}
		}
		time.Sleep(300 * time.Millisecond) // state hash refreshes every 250 ms
	}
	return false
}

// scrape reads one unlabelled metric from a node's /metrics.
func scrape(url, name string) float64 {
	hc := http.Client{Timeout: time.Second}
	resp, err := hc.Get(url + "/metrics")
	if err != nil {
		return 0
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	for _, line := range strings.Split(string(b), "\n") {
		if v, ok := strings.CutPrefix(line, name+" "); ok {
			f, _ := strconv.ParseFloat(strings.TrimSpace(v), 64)
			return f
		}
	}
	return 0
}
