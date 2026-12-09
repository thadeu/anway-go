package anway

import (
	"context"
	"errors"
	"slices"
	"sync"
	"testing"
	"time"
)

// scripted stands in for a client: it keeps each PUSHB and PUSH, and can hold
// the answers or fail.
type scripted struct {
	mu       sync.Mutex
	bulks    [][]string
	pushes   []string
	failures map[string]string
	errs     []error
	gate     chan struct{}
}

func (s *scripted) PushBulk(_ context.Context, jobs []*Job) (map[string]string, error) {
	if s.gate != nil {
		<-s.gate
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if len(s.errs) > 0 {
		err := s.errs[0]
		s.errs = s.errs[1:]

		return nil, err
	}

	jids := make([]string, len(jobs))

	for i, job := range jobs {
		jids[i] = job.JID
	}

	s.bulks = append(s.bulks, jids)

	return s.failures, nil
}

func (s *scripted) Push(_ context.Context, job *Job) error {
	if s.gate != nil {
		<-s.gate
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	s.pushes = append(s.pushes, job.JID)

	return nil
}

func flushWithin(t *testing.T, flush func(context.Context) error) {
	t.Helper()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := flush(ctx); err != nil {
		t.Fatalf("flush: %v", err)
	}
}

func TestA01PushAsyncReturnsBeforeTheServer(t *testing.T) {
	client := open(t, startServer(t).url())
	ctx := context.Background()
	job := newJob(t, "x", []any{1})

	if err := client.PushAsync(ctx, job); err != nil {
		t.Fatal(err)
	}

	flushWithin(t, client.Flush)

	sizes, err := client.QueueSizes(ctx)
	if err != nil {
		t.Fatal(err)
	}

	if sizes["default"] != 1 {
		t.Fatalf("queue sizes = %v, want 1 job in default", sizes)
	}
}

func TestA02BatchesInOrder(t *testing.T) {
	to := &scripted{}
	p := newPusher(to, AsyncOptions{Batch: 100, Linger: 500 * time.Millisecond})

	var want []string

	for n := range 250 {
		job := newJob(t, "x", []any{n})
		want = append(want, job.JID)

		if err := p.push(context.Background(), job); err != nil {
			t.Fatal(err)
		}
	}

	flushWithin(t, p.flush)

	sizes := []int{}

	for _, bulk := range to.bulks {
		sizes = append(sizes, len(bulk))
	}

	if !slices.Equal(sizes, []int{100, 100, 50}) {
		t.Fatalf("PUSHB sizes = %v, want [100 100 50]", sizes)
	}

	if !slices.Equal(slices.Concat(to.bulks...), want) {
		t.Fatal("the jobs must keep the order of the calls")
	}
}

func TestA02PutsJobsOnARealServer(t *testing.T) {
	client := open(t, startServer(t).url())
	ctx := context.Background()

	for n := range 250 {
		if err := client.PushAsync(ctx, newJob(t, "x", []any{n})); err != nil {
			t.Fatal(err)
		}
	}

	flushWithin(t, client.Flush)

	sizes, err := client.QueueSizes(ctx)
	if err != nil {
		t.Fatal(err)
	}

	if sizes["default"] != 250 {
		t.Fatalf("queue sizes = %v, want 250", sizes)
	}
}

func TestA03BackPressureWaitsForPush(t *testing.T) {
	to := &scripted{gate: make(chan struct{})}
	p := newPusher(to, AsyncOptions{MaxPending: 2, Linger: time.Millisecond})

	for n := range 2 {
		if err := p.push(context.Background(), newJob(t, "x", []any{n})); err != nil {
			t.Fatal(err)
		}
	}

	third := newJob(t, "x", []any{2})
	returned := make(chan error, 1)

	go func() { returned <- p.push(context.Background(), third) }()

	select {
	case <-returned:
		t.Fatal("the third push must wait for its own PUSH")
	case <-time.After(100 * time.Millisecond):
	}

	close(to.gate)

	if err := <-returned; err != nil {
		t.Fatal(err)
	}

	flushWithin(t, p.flush)

	if !slices.Equal(to.pushes, []string{third.JID}) || len(slices.Concat(to.bulks...)) != 2 {
		t.Fatalf("pushes %v, bulks %v", to.pushes, to.bulks)
	}
}

func TestA04RetriesAFailedPushB(t *testing.T) {
	to := &scripted{errs: []error{errors.New("reset")}}
	p := newPusher(to, AsyncOptions{Linger: time.Millisecond})
	job := newJob(t, "x", nil)

	p.push(context.Background(), job)
	flushWithin(t, p.flush)

	if len(to.bulks) != 1 || to.bulks[0][0] != job.JID {
		t.Fatalf("bulks = %v, want the job once", to.bulks)
	}
}

func TestA04OnErrorAfterTheLastRetry(t *testing.T) {
	to := &scripted{errs: []error{errors.New("down"), errors.New("down"), errors.New("down")}}

	var reported []string

	p := newPusher(to, AsyncOptions{
		Linger:  time.Millisecond,
		Retries: 2,
		OnError: func(jobs []*Job, reason string) { reported = append(reported, jobs[0].JID+" "+reason) },
	})

	job := newJob(t, "x", nil)

	p.push(context.Background(), job)
	flushWithin(t, p.flush)

	if !slices.Equal(reported, []string{job.JID + " down"}) || len(to.bulks) != 0 {
		t.Fatalf("reported %v, bulks %v", reported, to.bulks)
	}
}

func TestA05RefusedJobGoesToOnError(t *testing.T) {
	server := startServer(t)
	plain := open(t, server.url())
	ctx := context.Background()
	existing := newJob(t, "x", nil)

	if err := plain.Push(ctx, existing); err != nil {
		t.Fatal(err)
	}

	var (
		mu       sync.Mutex
		reported []string
	)

	client, err := Open(server.url(), ClientOptions{Async: AsyncOptions{OnError: func(jobs []*Job, reason string) {
		mu.Lock()
		defer mu.Unlock()

		reported = append(reported, jobs[0].JID)
	}}})
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	again := newJob(t, "x", nil)
	again.JID = existing.JID

	for _, job := range []*Job{newJob(t, "x", nil), again, newJob(t, "x", nil)} {
		client.PushAsync(ctx, job)
	}

	flushWithin(t, client.Flush)

	sizes, _ := plain.QueueSizes(ctx)

	if !slices.Equal(reported, []string{existing.JID}) || sizes["default"] != 3 {
		t.Fatalf("reported %v, sizes %v", reported, sizes)
	}
}

func TestA06CloseSendsTheJobs(t *testing.T) {
	server := startServer(t)
	plain := open(t, server.url())
	ctx := context.Background()

	client, err := Open(server.url(), ClientOptions{Async: AsyncOptions{Linger: 10 * time.Second}})
	if err != nil {
		t.Fatal(err)
	}

	for n := range 5 {
		client.PushAsync(ctx, newJob(t, "x", []any{n}))
	}

	if err := client.Close(); err != nil {
		t.Fatal(err)
	}

	sizes, _ := plain.QueueSizes(ctx)

	if sizes["default"] != 5 {
		t.Fatalf("sizes = %v, want 5", sizes)
	}

	if err := client.PushAsync(ctx, newJob(t, "x", nil)); !errors.Is(err, ErrClosed) {
		t.Fatalf("a push after close = %v, want ErrClosed", err)
	}
}
