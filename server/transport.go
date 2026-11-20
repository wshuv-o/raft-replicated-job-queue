package server

import (
	"bytes"
	"encoding/json"
	"net/http"
	"sync"
	"time"

	"github.com/wshuv-o/raft-replicated-job-queue/raft"
)

// transport sends Raft messages to peers over HTTP, one goroutine and one
// bounded queue per peer. Sends are fire-and-forget: if a peer is down or
// the queue is full the message is dropped, and Raft's own retransmission
// (the next heartbeat or AppendEntries) covers it.
type transport struct {
	peers map[int]*peer
	wg    sync.WaitGroup
}

type peer struct {
	id  int
	url string
	ch  chan raft.Message
}

func newTransport(self int, addrs map[int]string, m *metrics) *transport {
	t := &transport{peers: map[int]*peer{}}
	hc := &http.Client{Timeout: 500 * time.Millisecond}
	// Snapshots go alone, with time to transfer: batched with heartbeats
	// under a 500 ms timeout they starved the heartbeats too
	// (docs/postmortems/2026-11-19-snapshot-storm.md).
	snapClient := &http.Client{Timeout: 5 * time.Second}
	for id, addr := range addrs {
		if id == self {
			continue
		}
		p := &peer{id: id, url: "http://" + addr + "/raft", ch: make(chan raft.Message, 4096)}
		t.peers[id] = p
		t.wg.Add(1)
		go func() {
			defer t.wg.Done()
			post := func(c *http.Client, batch []raft.Message) {
				body, _ := json.Marshal(batch)
				resp, err := c.Post(p.url, "application/json", bytes.NewReader(body))
				if err != nil {
					m.transportErr(p.id)
					return
				}
				resp.Body.Close()
				if resp.StatusCode >= 300 {
					m.transportErr(p.id)
				}
			}
			for msg := range p.ch {
				var snaps []raft.Message
				var batch []raft.Message
				add := func(x raft.Message) {
					if x.Type == raft.MsgSnap {
						snaps = append(snaps, x)
					} else {
						batch = append(batch, x)
					}
				}
				add(msg)
			drain:
				for len(batch) < 256 {
					select {
					case x, ok := <-p.ch:
						if !ok {
							break drain
						}
						add(x)
					default:
						break drain
					}
				}
				if len(batch) > 0 {
					post(hc, batch)
				}
				if len(snaps) > 0 {
					// Only the newest snapshot matters.
					post(snapClient, snaps[len(snaps)-1:])
				}
			}
		}()
	}
	return t
}

func (t *transport) send(msgs []raft.Message) {
	for _, m := range msgs {
		p := t.peers[m.To]
		if p == nil {
			continue
		}
		select {
		case p.ch <- m:
		default: // queue full: drop
		}
	}
}

func (t *transport) close() {
	for _, p := range t.peers {
		close(p.ch)
	}
	t.wg.Wait()
}
