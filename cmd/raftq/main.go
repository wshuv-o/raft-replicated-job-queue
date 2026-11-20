// Command raftq runs the replicated job queue.
//
//	raftq node    -id 1 -peers 1=127.0.0.1:7101,2=127.0.0.1:7102,3=127.0.0.1:7103 -data data/n1
//	raftq cluster [-base-port 7101] [-data data]     three nodes on localhost until Ctrl-C
//	raftq demo    [-duration 12s] [-kill-at 4s]      load + kill the leader + verify nothing acked was lost
//	raftq canary  [-urls ...] [-interval 5s]         black-box job-loss probe (docs/slo.md)
package main

import (
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"

	"github.com/wshuv-o/raft-replicated-job-queue/server"
)

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: raftq node|cluster|demo|canary [flags]")
		os.Exit(2)
	}
	switch os.Args[1] {
	case "node":
		runNode(os.Args[2:])
	case "cluster":
		runCluster(os.Args[2:])
	case "demo":
		runDemo(os.Args[2:])
	case "canary":
		runCanary(os.Args[2:])
	default:
		fmt.Fprintln(os.Stderr, "usage: raftq node|cluster|demo|canary [flags]")
		os.Exit(2)
	}
}

func parsePeers(s string) (map[int]string, error) {
	out := map[int]string{}
	for _, part := range strings.Split(s, ",") {
		id, addr, ok := strings.Cut(strings.TrimSpace(part), "=")
		n, err := strconv.Atoi(id)
		if !ok || err != nil || n <= 0 {
			return nil, fmt.Errorf("bad peer %q (want id=host:port)", part)
		}
		out[n] = addr
	}
	return out, nil
}

func runNode(args []string) {
	fs := flag.NewFlagSet("node", flag.ExitOnError)
	id := fs.Int("id", 0, "this node's id")
	peers := fs.String("peers", "", "all nodes: id=host:port,...")
	data := fs.String("data", "", "data directory")
	fs.Parse(args)
	pm, err := parsePeers(*peers)
	if err != nil {
		log.Fatal(err)
	}
	if *data == "" {
		*data = filepath.Join("data", fmt.Sprintf("n%d", *id))
	}
	logger := log.New(os.Stderr, fmt.Sprintf("n%d ", *id), log.Ltime|log.Lmicroseconds)
	s, err := server.New(server.Config{ID: *id, Peers: pm, DataDir: *data, Logger: logger})
	if err != nil {
		logger.Fatal(err)
	}
	go s.Run()
	srv := &http.Server{Addr: pm[*id], Handler: s.Handler()}
	go func() {
		sig := make(chan os.Signal, 1)
		signal.Notify(sig, os.Interrupt)
		<-sig
		srv.Close()
	}()
	logger.Printf("listening on %s (data %s)", pm[*id], *data)
	if err := srv.ListenAndServe(); err != http.ErrServerClosed {
		logger.Fatal(err)
	}
	s.Close()
}

// cluster is three child processes of this binary.
type cluster struct {
	exe   string
	peers string
	dirs  []string
	urls  []string
	procs []*exec.Cmd
	logs  []*os.File
}

func newCluster(basePort int, dataDir string) (*cluster, error) {
	exe, err := os.Executable()
	if err != nil {
		return nil, err
	}
	c := &cluster{exe: exe, procs: make([]*exec.Cmd, 3), logs: make([]*os.File, 3)}
	var parts []string
	for i := 1; i <= 3; i++ {
		addr := fmt.Sprintf("127.0.0.1:%d", basePort+i-1)
		parts = append(parts, fmt.Sprintf("%d=%s", i, addr))
		c.urls = append(c.urls, "http://"+addr)
		c.dirs = append(c.dirs, filepath.Join(dataDir, fmt.Sprintf("n%d", i)))
	}
	c.peers = strings.Join(parts, ",")
	return c, nil
}

func (c *cluster) start(i int) error { // i is 0-based
	cmd := exec.Command(c.exe, "node", "-id", fmt.Sprint(i+1), "-peers", c.peers, "-data", c.dirs[i])
	if c.logs[i] == nil {
		os.MkdirAll(filepath.Dir(c.dirs[i]), 0o755)
		f, err := os.OpenFile(c.dirs[i]+".log", os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
		if err != nil {
			return err
		}
		c.logs[i] = f
	}
	cmd.Stdout, cmd.Stderr = c.logs[i], c.logs[i]
	if err := cmd.Start(); err != nil {
		return err
	}
	c.procs[i] = cmd
	return nil
}

// kill terminates a node abruptly (TerminateProcess / SIGKILL): no shutdown
// hooks run, so only what was fsync'd survives.
func (c *cluster) kill(i int) {
	if p := c.procs[i]; p != nil {
		p.Process.Kill()
		p.Wait()
		c.procs[i] = nil
	}
}

func (c *cluster) stop() {
	for i := range c.procs {
		c.kill(i)
	}
	for _, f := range c.logs {
		if f != nil {
			f.Close()
		}
	}
}

func runCluster(args []string) {
	fs := flag.NewFlagSet("cluster", flag.ExitOnError)
	base := fs.Int("base-port", 7101, "first port")
	data := fs.String("data", "data", "data directory")
	fs.Parse(args)
	c, err := newCluster(*base, *data)
	if err != nil {
		log.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		if err := c.start(i); err != nil {
			c.stop()
			log.Fatal(err)
		}
	}
	fmt.Printf("3 nodes up: %s\nlogs in %s/n*.log; metrics at <url>/metrics; Ctrl-C to stop\n", strings.Join(c.urls, " "), *data)
	sig := make(chan os.Signal, 1)
	signal.Notify(sig, os.Interrupt)
	<-sig
	c.stop()
}
