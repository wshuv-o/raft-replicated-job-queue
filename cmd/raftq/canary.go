package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/wshuv-o/raft-replicated-job-queue/client"
)

// runCanary is the black-box probe behind the job-loss SLO (docs/slo.md).
// Every -interval it enqueues a job whose payload starts with "canary:",
// then reads it back (linearizably) after -verify-after. A job the cluster
// acknowledged but can't find is a lost job. Workers should ack canary
// payloads without doing anything.
func runCanary(args []string) {
	fs := flag.NewFlagSet("canary", flag.ExitOnError)
	urls := fs.String("urls", "http://127.0.0.1:7101,http://127.0.0.1:7102,http://127.0.0.1:7103", "node URLs in id order")
	interval := fs.Duration("interval", 5*time.Second, "time between probes")
	verifyAfter := fs.Duration("verify-after", time.Minute, "read each canary back after this long")
	listen := fs.String("listen", "127.0.0.1:9101", "where to serve /metrics")
	fs.Parse(args)

	var mu sync.Mutex
	var sent, sendErr, verified, lost, readErr uint64
	lat := struct {
		le    []float64
		n     []uint64
		count uint64
		sum   float64
	}{le: []float64{0.05, 0.1, 0.25, 0.5, 1, 2.5, 5}}
	lat.n = make([]uint64, len(lat.le))

	http.HandleFunc("/metrics", func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		fmt.Fprintf(w, "raftq_canary_enqueued_total %d\nraftq_canary_enqueue_errors_total %d\n", sent, sendErr)
		fmt.Fprintf(w, "raftq_canary_verified_total %d\nraftq_canary_lost_total %d\nraftq_canary_read_errors_total %d\n", verified, lost, readErr)
		for i, le := range lat.le {
			fmt.Fprintf(w, "raftq_canary_enqueue_duration_seconds_bucket{le=\"%g\"} %d\n", le, lat.n[i])
		}
		fmt.Fprintf(w, "raftq_canary_enqueue_duration_seconds_bucket{le=\"+Inf\"} %d\n", lat.count)
		fmt.Fprintf(w, "raftq_canary_enqueue_duration_seconds_sum %g\nraftq_canary_enqueue_duration_seconds_count %d\n", lat.sum, lat.count)
	})
	go func() { log.Fatal(http.ListenAndServe(*listen, nil)) }()

	type probe struct {
		id uint64
		at time.Time
	}
	var pending []probe
	c := client.New(strings.Split(*urls, ","), uint64(time.Now().UnixNano()))
	reader := client.New(strings.Split(*urls, ","), uint64(time.Now().UnixNano())+1)
	log.Printf("canary: probing every %s, verifying after %s, metrics on %s", *interval, *verifyAfter, *listen)
	for range time.Tick(*interval) {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		t0 := time.Now()
		r, err := c.Enqueue(ctx, fmt.Sprintf("canary:%d", t0.UnixNano()), 1)
		d := time.Since(t0).Seconds()
		mu.Lock()
		if err != nil {
			sendErr++
		} else {
			sent++
			pending = append(pending, probe{r.JobID, t0})
			lat.count++
			lat.sum += d
			for i, le := range lat.le {
				if d <= le {
					lat.n[i]++
				}
			}
		}
		mu.Unlock()
		for len(pending) > 0 && time.Since(pending[0].at) >= *verifyAfter {
			p := pending[0]
			g, err := reader.Get(ctx, p.id)
			mu.Lock()
			if err != nil {
				readErr++
				mu.Unlock()
				break // try again next round
			}
			if g.Found {
				verified++
			} else {
				lost++
				log.Printf("LOST: canary job %d enqueued at %s is not in the queue", p.id, p.at.Format(time.RFC3339))
			}
			mu.Unlock()
			pending = pending[1:]
		}
		cancel()
	}
}
