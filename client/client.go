// Package client is a Go client for the queue's HTTP API. It follows leader
// redirects and retries until it gets a definite answer. Writes carry a
// client id and sequence number, so a retry after a timeout or a leader
// change is applied at most once.
package client

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"sync/atomic"
	"time"

	"github.com/wshuv-o/raft-replicated-job-queue/queue"
)

// Client is not safe for concurrent use: one request at a time per client,
// which is what the session-based deduplication assumes.
type Client struct {
	urls   []string // node i+1 at urls[i]
	leader int
	id     uint64
	seq    uint64
	hc     *http.Client

	Retries atomic.Uint64 // redirects, timeouts and connection errors survived
}

// New returns a client with a session id that must be unique per client.
func New(urls []string, id uint64) *Client {
	return &Client{urls: urls, id: id, hc: &http.Client{Timeout: 2 * time.Second}}
}

func (c *Client) Enqueue(ctx context.Context, payload string, maxAttempts int) (queue.Result, error) {
	var r queue.Result
	err := c.do(ctx, "POST", "/v1/jobs", map[string]any{"payload": payload, "max_attempts": maxAttempts}, true, &r)
	return r, err
}

func (c *Client) Lease(ctx context.Context, worker string, visibilityMs int64) (queue.Result, error) {
	var r queue.Result
	err := c.do(ctx, "POST", "/v1/lease", map[string]any{"worker": worker, "visibility_ms": visibilityMs}, true, &r)
	return r, err
}

func (c *Client) Ack(ctx context.Context, id, token uint64) (queue.Result, error) {
	var r queue.Result
	err := c.do(ctx, "POST", fmt.Sprintf("/v1/jobs/%d/ack", id), map[string]any{"token": token}, true, &r)
	return r, err
}

func (c *Client) Nack(ctx context.Context, id, token uint64) (queue.Result, error) {
	var r queue.Result
	err := c.do(ctx, "POST", fmt.Sprintf("/v1/jobs/%d/nack", id), map[string]any{"token": token}, true, &r)
	return r, err
}

// Get is a linearizable read (ReadIndex on the leader).
func (c *Client) Get(ctx context.Context, id uint64) (queue.Result, error) {
	var r queue.Result
	err := c.do(ctx, "GET", fmt.Sprintf("/v1/jobs/%d", id), nil, false, &r)
	return r, err
}

func (c *Client) Stats(ctx context.Context) (map[string]int, error) {
	var r map[string]int
	err := c.do(ctx, "GET", "/v1/stats", nil, false, &r)
	return r, err
}

func (c *Client) do(ctx context.Context, method, path string, body any, idempotent bool, out any) error {
	var buf []byte
	if body != nil {
		buf, _ = json.Marshal(body)
	}
	if idempotent {
		c.seq++
	}
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		req, _ := http.NewRequestWithContext(ctx, method, c.urls[c.leader]+path, bytes.NewReader(buf))
		req.Header.Set("Content-Type", "application/json")
		if idempotent {
			req.Header.Set("X-Client-Id", fmt.Sprint(c.id))
			req.Header.Set("X-Request-Seq", fmt.Sprint(c.seq))
		}
		resp, err := c.hc.Do(req)
		if err != nil {
			c.next(ctx, 30*time.Millisecond)
			continue
		}
		var raw json.RawMessage
		json.NewDecoder(resp.Body).Decode(&raw)
		resp.Body.Close()
		switch resp.StatusCode {
		case 200, 409: // 409: a definite business error (e.g. stale_lease) in a Result
			return json.Unmarshal(raw, out)
		case 421:
			var nl struct {
				LeaderID int `json:"leader_id"`
			}
			json.Unmarshal(raw, &nl)
			if nl.LeaderID > 0 && nl.LeaderID <= len(c.urls) && nl.LeaderID-1 != c.leader {
				c.leader = nl.LeaderID - 1
				c.Retries.Add(1)
				continue
			}
			c.next(ctx, 30*time.Millisecond)
		case 503, 504:
			c.next(ctx, 30*time.Millisecond)
		default:
			return fmt.Errorf("%s %s: %d %s", method, path, resp.StatusCode, raw)
		}
	}
}

func (c *Client) next(ctx context.Context, wait time.Duration) {
	c.Retries.Add(1)
	c.leader = (c.leader + 1) % len(c.urls)
	select {
	case <-time.After(wait):
	case <-ctx.Done():
	}
}
