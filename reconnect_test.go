package anway

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// flakyServer is a fake server. reply answers each command, and a true
// drop closes the connection after the reply, or with no reply when the
// reply is blank. It counts connections and commands.
type flakyServer struct {
	reply func(verb, argument string) (string, bool)

	listener    net.Listener
	connections atomic.Int64

	mu       sync.Mutex
	commands []string
	open     []net.Conn
}

func startFlaky(t *testing.T, addr string, reply func(verb, argument string) (string, bool)) *flakyServer {
	t.Helper()

	listener, err := net.Listen("tcp", addr)

	if err != nil {
		t.Fatal(err)
	}

	server := &flakyServer{reply: reply, listener: listener}

	t.Cleanup(func() { listener.Close() })

	go func() {
		for {
			conn, err := listener.Accept()

			if err != nil {
				return
			}

			server.connections.Add(1)

			server.mu.Lock()
			server.open = append(server.open, conn)
			server.mu.Unlock()

			go server.serve(conn)
		}
	}()

	return server
}

// stop closes the listener and every connection, as a server restart does.
func (s *flakyServer) stop() {
	s.listener.Close()

	s.mu.Lock()
	defer s.mu.Unlock()

	for _, conn := range s.open {
		conn.Close()
	}
}

func (s *flakyServer) url() string {
	return "tcp://" + s.listener.Addr().String()
}

func (s *flakyServer) serve(conn net.Conn) {
	defer conn.Close()

	io.WriteString(conn, "+HI {\"v\":2}\r\n")

	lines := bufio.NewScanner(conn)

	for lines.Scan() {
		verb, argument, _ := strings.Cut(lines.Text(), " ")

		if verb == "HELLO" {
			io.WriteString(conn, "+OK\r\n")

			continue
		}

		s.mu.Lock()
		s.commands = append(s.commands, verb)
		s.mu.Unlock()

		reply, drop := s.reply(verb, argument)

		if reply != "" {
			io.WriteString(conn, reply)
		}

		if drop {
			return
		}
	}
}

func (s *flakyServer) count(verb string) int {
	s.mu.Lock()
	defer s.mu.Unlock()

	total := 0

	for _, command := range s.commands {
		if command == verb {
			total++
		}
	}

	return total
}

func openFlaky(t *testing.T, serverURL string, options ClientOptions) *Client {
	t.Helper()

	client, err := Open(serverURL, options)

	if err != nil {
		t.Fatal(err)
	}

	t.Cleanup(func() { client.Close() })

	return client
}

func TestR01PushAfterTheServerClosedThePooledConnection(t *testing.T) {
	server := startFlaky(t, "127.0.0.1:0", func(string, string) (string, bool) { return "+OK\r\n", true })
	client := openFlaky(t, server.url(), ClientOptions{PoolSize: 1})
	ctx := context.Background()

	for range 3 {
		if err := client.Push(ctx, newJob(t, "x", nil)); err != nil {
			t.Fatalf("a push on a closed connection must reconnect: %v", err)
		}
	}

	if got := server.connections.Load(); got < 3 {
		t.Fatalf("each push needs a new connection, got %d", got)
	}
}

func TestR02IdleConnectionIsReopened(t *testing.T) {
	server := startFlaky(t, "127.0.0.1:0", func(string, string) (string, bool) { return "+OK\r\n", false })
	client := openFlaky(t, server.url(), ClientOptions{PoolSize: 1, IdleTimeout: 50 * time.Millisecond})
	ctx := context.Background()

	if err := client.Push(ctx, newJob(t, "x", nil)); err != nil {
		t.Fatal(err)
	}

	if err := client.Push(ctx, newJob(t, "x", nil)); err != nil {
		t.Fatal(err)
	}

	if got := server.connections.Load(); got != 1 {
		t.Fatalf("a busy connection must stay open, got %d connections", got)
	}

	time.Sleep(100 * time.Millisecond)

	if err := client.Push(ctx, newJob(t, "x", nil)); err != nil {
		t.Fatal(err)
	}

	if got := server.connections.Load(); got != 2 {
		t.Fatalf("an idle connection must be reopened, got %d connections", got)
	}

	if got := server.count("PUSH"); got != 3 {
		t.Fatalf("each push must go out once, got %d", got)
	}
}

func TestR03PushWaitsForAServerRestart(t *testing.T) {
	ok := func(string, string) (string, bool) { return "+OK\r\n", false }
	server := startFlaky(t, "127.0.0.1:0", ok)
	addr := server.listener.Addr().String()
	client := openFlaky(t, server.url(), ClientOptions{PoolSize: 1})
	ctx := context.Background()

	if err := client.Push(ctx, newJob(t, "x", nil)); err != nil {
		t.Fatal(err)
	}

	server.stop()

	restarted := make(chan *flakyServer, 1)

	go func() {
		time.Sleep(500 * time.Millisecond)

		restarted <- startFlaky(t, addr, ok)
	}()

	if err := client.Push(ctx, newJob(t, "x", nil)); err != nil {
		t.Fatalf("a push must wait for the server to come back: %v", err)
	}

	if got := (<-restarted).count("PUSH"); got != 1 {
		t.Fatalf("the restarted server must get the push, got %d", got)
	}
}

func TestR04ServerErrorIsNotSentAgain(t *testing.T) {
	server := startFlaky(t, "127.0.0.1:0", func(string, string) (string, bool) { return "-ERR boom\r\n", false })
	client := openFlaky(t, server.url(), ClientOptions{})

	err := client.Push(context.Background(), newJob(t, "x", nil))

	var reply *ServerError

	if !errors.As(err, &reply) {
		t.Fatalf("expected a server error, got %v", err)
	}

	if got := server.count("PUSH"); got != 1 {
		t.Fatalf("a server error must not go again, got %d pushes", got)
	}
}

func TestR05DuplicateJidAfterALostReplyIsASuccess(t *testing.T) {
	var mu sync.Mutex

	seen := map[string]bool{}

	server := startFlaky(t, "127.0.0.1:0", func(_, argument string) (string, bool) {
		var job Job

		json.Unmarshal([]byte(argument), &job)

		mu.Lock()
		defer mu.Unlock()

		if seen[job.JID] {
			return "-ERR job id already exists\r\n", false
		}

		seen[job.JID] = true

		return "", true
	})

	client := openFlaky(t, server.url(), ClientOptions{})

	if err := client.Push(context.Background(), newJob(t, "x", nil)); err != nil {
		t.Fatalf("the first send got in, so the push must succeed: %v", err)
	}

	if got := server.count("PUSH"); got != 2 {
		t.Fatalf("expected 2 pushes, got %d", got)
	}
}

func TestR06NegativeReconnectTimeoutDoesNotRetry(t *testing.T) {
	server := startFlaky(t, "127.0.0.1:0", func(string, string) (string, bool) { return "", true })
	client := openFlaky(t, server.url(), ClientOptions{ReconnectTimeout: -1})

	if err := client.Push(context.Background(), newJob(t, "x", nil)); !isConnectionError(err) {
		t.Fatalf("expected a connection error, got %v", err)
	}

	if got := server.count("PUSH"); got != 1 {
		t.Fatalf("expected 1 push, got %d", got)
	}
}

func TestR07ReconnectStopsAtTheTimeout(t *testing.T) {
	server := startFlaky(t, "127.0.0.1:0", func(string, string) (string, bool) { return "", true })
	client := openFlaky(t, server.url(), ClientOptions{ReconnectTimeout: 300 * time.Millisecond})
	started := time.Now()

	if err := client.Push(context.Background(), newJob(t, "x", nil)); !isConnectionError(err) {
		t.Fatalf("expected a connection error, got %v", err)
	}

	if elapsed := time.Since(started); elapsed > 3*time.Second {
		t.Fatalf("the retry must stop near the timeout, took %v", elapsed)
	}

	if got := server.count("PUSH"); got <= staleAttempts {
		t.Fatalf("expected retries with backoff, got %d pushes", got)
	}
}

func TestR08WorkerStartsBeforeTheServerAndSurvivesARestart(t *testing.T) {
	addr := freeAddr(t)
	reply := func(verb, _ string) (string, bool) {
		if verb == "FETCH" {
			return "$-1\r\n", false
		}

		return "+OK\r\n", false
	}

	worker := NewWorker("tcp://"+addr, WorkerOptions{Concurrency: 1})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)

	go func() { done <- worker.Run(ctx) }()

	time.Sleep(300 * time.Millisecond)

	first := startFlaky(t, addr, reply)

	waitWithin(t, 10*time.Second, func() bool { return first.count("FETCH") > 0 })

	first.stop()

	time.Sleep(300 * time.Millisecond)

	second := startFlaky(t, addr, reply)

	waitWithin(t, 10*time.Second, func() bool { return second.count("FETCH") > 0 })

	cancel()

	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("the worker did not stop")
	}
}

func TestR09BackoffStopsAtTwoSeconds(t *testing.T) {
	for range 100 {
		if pause := backoff(20, backoffBase, backoffLimit); pause < time.Second || pause > 2*time.Second {
			t.Fatalf("the pause must stay between 1s and 2s: %v", pause)
		}
	}
}

// After a restart with a new data dir, the server has no subscriptions and
// no cron entries. The worker must send them again after it reconnects.
func TestR10WorkerDeclaresAgainAfterARestartWithANewDataDir(t *testing.T) {
	server := startWebServer(t)
	client := open(t, server.url())
	worker := NewWorker(server.url(), WorkerOptions{Concurrency: 1, Tag: "shop", BeatInterval: 100 * time.Millisecond})
	log := &eventLog{counts: map[string]int{}}
	noop := func(context.Context, *Job) error { return nil }

	worker.On("chat.broadcast", log.handler("msg-"), Options{Queue: "realtime", Topics: []string{chatTopic}})
	worker.On("report", noop, Options{Cron: []string{"0 0 * * *"}})
	runWorker(t, worker)

	waitSubscribed(t, client, 1)
	waitFor(t, func() bool { return len(server.cron(t, "shop")) == 1 })

	server.stop()
	server.dir = t.TempDir()
	server.start(t)

	waitSubscribed(t, client, 1)
	waitFor(t, func() bool { return len(server.cron(t, "shop")) == 1 })

	publish(t, client, PublishOptions{ID: "msg-1"}, "hi")

	waitFor(t, func() bool { return log.snapshot()["msg-1"] == 1 })
}
