package anway

import (
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"time"
)

// AsyncOptions changes the pusher of PushAsync. A zero field is the default.
// See "Async push" in docs/dev/clients.md of the server.
type AsyncOptions struct {
	// Batch is the most jobs of one PUSHB. Default 100, at most MaxBulk.
	Batch int
	// Linger is how long the pusher waits for more jobs after the first one.
	// Default 5ms.
	Linger time.Duration
	// MaxPending is the most jobs that wait. Past it, PushAsync sends the job
	// with Push and waits. Default 10000.
	MaxPending int
	// Retries is how many times a failed PUSHB is sent again, after 100ms,
	// 200ms, 400ms. Default 3. Use -1 for no retry.
	Retries int
	// CloseTimeout is the most that Close waits for the jobs. Default 5s.
	CloseTimeout time.Duration
	// OnError gets the jobs that the server refused, and the jobs of a PUSHB
	// whose retries ended. The default logs each job JSON with slog.
	OnError func(jobs []*Job, reason string)
}

const retryBackoff = 100 * time.Millisecond

// duplicateReason is the reason of the server for a jid that it already has.
const duplicateReason = "already exists"

func (o AsyncOptions) withDefaults() AsyncOptions {
	if o.Batch <= 0 || o.Batch > MaxBulk {
		o.Batch = 100
	}

	if o.Linger <= 0 {
		o.Linger = 5 * time.Millisecond
	}

	if o.MaxPending <= 0 {
		o.MaxPending = 10000
	}

	if o.Retries == 0 {
		o.Retries = 3
	}

	if o.Retries < 0 {
		o.Retries = 0
	}

	if o.CloseTimeout <= 0 {
		o.CloseTimeout = 5 * time.Second
	}

	return o
}

// PushAsync hands the job to the pusher of the client and returns at once,
// before the server has it. The pusher sends the jobs with PUSHB in the
// background. A process that ends before Flush or Close loses the jobs that
// wait, so use Push for jobs that must never be lost.
func (c *Client) PushAsync(ctx context.Context, job *Job) error {
	select {
	case <-c.closed:
		return ErrClosed
	default:
	}

	return c.pusher().push(ctx, job)
}

// Flush waits until the server has the jobs of PushAsync, or until ctx ends.
func (c *Client) Flush(ctx context.Context) error {
	c.asyncMu.Lock()
	current := c.async
	c.asyncMu.Unlock()

	if current == nil {
		return nil
	}

	return current.flush(ctx)
}

func (c *Client) pusher() *pusher {
	c.asyncMu.Lock()
	defer c.asyncMu.Unlock()

	if c.async == nil {
		c.async = newPusher(c, c.options.Async)
	}

	return c.async
}

// closePusher sends the jobs that wait, for at most CloseTimeout.
func (c *Client) closePusher() error {
	c.asyncMu.Lock()
	current := c.async
	c.asyncMu.Unlock()

	if current == nil {
		return nil
	}

	return current.close()
}

// sender is what the pusher needs from a client.
type sender interface {
	Push(ctx context.Context, job *Job) error
	PushBulk(ctx context.Context, jobs []*Job) (map[string]string, error)
}

// pusher sends the jobs of PushAsync with PUSHB in one goroutine.
type pusher struct {
	to      sender
	options AsyncOptions
	jobs    chan *Job
	done    chan struct{}

	mu      sync.Mutex
	pending int
	drained *sync.Cond
	closed  bool
}

func newPusher(to sender, options AsyncOptions) *pusher {
	options = options.withDefaults()

	p := &pusher{
		to:      to,
		options: options,
		jobs:    make(chan *Job, options.MaxPending),
		done:    make(chan struct{}),
	}

	p.drained = sync.NewCond(&p.mu)

	go p.run()

	return p
}

func (p *pusher) push(ctx context.Context, job *Job) error {
	p.mu.Lock()

	if p.closed {
		p.mu.Unlock()

		return ErrClosed
	}

	if p.pending >= p.options.MaxPending {
		p.mu.Unlock()

		return p.to.Push(ctx, job)
	}

	p.pending++
	p.jobs <- job
	p.mu.Unlock()

	return nil
}

func (p *pusher) flush(ctx context.Context) error {
	stop := context.AfterFunc(ctx, func() {
		p.mu.Lock()
		p.drained.Broadcast()
		p.mu.Unlock()
	})
	defer stop()

	p.mu.Lock()
	defer p.mu.Unlock()

	for p.pending > 0 {
		if err := ctx.Err(); err != nil {
			return err
		}

		p.drained.Wait()
	}

	return nil
}

func (p *pusher) close() error {
	p.mu.Lock()

	if p.closed {
		p.mu.Unlock()

		return nil
	}

	p.closed = true
	close(p.jobs)
	p.mu.Unlock()

	select {
	case <-p.done:
	case <-time.After(p.options.CloseTimeout):
	}

	p.mu.Lock()
	left := p.pending
	p.mu.Unlock()

	if left > 0 {
		return errors.New("anway: async push closed with jobs not sent")
	}

	return nil
}

func (p *pusher) run() {
	defer close(p.done)

	for first := range p.jobs {
		batch := p.collect(first)

		p.send(batch)
		p.sent(len(batch))
	}
}

// collect takes jobs until the batch is full or Linger has passed.
func (p *pusher) collect(first *Job) []*Job {
	batch := []*Job{first}
	timer := time.NewTimer(p.options.Linger)
	defer timer.Stop()

	for len(batch) < p.options.Batch {
		select {
		case job, open := <-p.jobs:
			if !open {
				return batch
			}

			batch = append(batch, job)
		case <-timer.C:
			return batch
		}
	}

	return batch
}

func (p *pusher) send(batch []*Job) {
	for attempt := 0; ; attempt++ {
		failures, err := p.to.PushBulk(context.Background(), batch)

		var serverError *ServerError

		if err == nil {
			p.refused(batch, failures, attempt > 0)

			return
		}

		if errors.As(err, &serverError) || attempt >= p.options.Retries {
			p.report(batch, err.Error())

			return
		}

		time.Sleep(retryBackoff << attempt)
	}
}

// refused reports the jobs that the server refused. After a retry, a jid that
// the server already has is a job of the first send, so it is not an error.
func (p *pusher) refused(batch []*Job, failures map[string]string, retried bool) {
	for jid, reason := range failures {
		if retried && strings.Contains(reason, duplicateReason) {
			continue
		}

		var jobs []*Job

		for _, job := range batch {
			if job.JID == jid {
				jobs = append(jobs, job)
			}
		}

		p.report(jobs, reason)
	}
}

func (p *pusher) report(jobs []*Job, reason string) {
	if len(jobs) == 0 {
		return
	}

	if p.options.OnError != nil {
		p.options.OnError(jobs, reason)

		return
	}

	for _, job := range jobs {
		slog.Error("anway: async push failed", "reason", reason, "job", job)
	}
}

func (p *pusher) sent(count int) {
	p.mu.Lock()
	p.pending -= count

	if p.pending <= 0 {
		p.pending = 0
		p.drained.Broadcast()
	}

	p.mu.Unlock()
}
