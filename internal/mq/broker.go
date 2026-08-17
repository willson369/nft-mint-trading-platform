package mq

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"
)

var ErrQueueClosed = errors.New("queue closed")
var ErrQueueFull = errors.New("queue full")

// Message is a lightweight RocketMQ-style unit for peak shaving.
type Message struct {
	Topic     string
	Key       string
	Body      []byte
	CreatedAt time.Time
}

// ConsumerFunc processes one message; return error to retry / leave in backlog semantics.
type ConsumerFunc func(ctx context.Context, msg Message) error

// Broker is an in-process async queue used for local tests and as the
// abstraction boundary for Apache RocketMQ in production.
type Broker struct {
	capacity int
	ch       chan Message
	closed   atomic.Bool
	produced atomic.Int64
	consumed atomic.Int64
	failed   atomic.Int64
	inflight atomic.Int64
	oldest   atomic.Int64
	wg       sync.WaitGroup
}

func NewBroker(capacity int) *Broker {
	if capacity < 1 {
		capacity = 1024
	}
	return &Broker{capacity: capacity, ch: make(chan Message, capacity)}
}

func (b *Broker) Publish(msg Message) error {
	if b.closed.Load() {
		return ErrQueueClosed
	}
	if msg.CreatedAt.IsZero() {
		msg.CreatedAt = time.Now()
	}
	select {
	case b.ch <- msg:
		b.produced.Add(1)
		if b.oldest.Load() == 0 {
			b.oldest.Store(msg.CreatedAt.UnixNano())
		}
		return nil
	default:
		return ErrQueueFull
	}
}

// StartConsumers drains the queue with limited concurrency (simulates RocketMQ consumers).
func (b *Broker) StartConsumers(ctx context.Context, workers int, handler ConsumerFunc) {
	if workers < 1 {
		workers = 1
	}
	for i := 0; i < workers; i++ {
		b.wg.Add(1)
		go func() {
			defer b.wg.Done()
			for {
				select {
				case <-ctx.Done():
					return
				case msg, ok := <-b.ch:
					if !ok {
						return
					}
					b.inflight.Add(1)
					if b.Depth() == 0 {
						b.oldest.Store(0)
					}
					err := handler(ctx, msg)
					b.inflight.Add(-1)
					if err != nil {
						b.failed.Add(1)
						continue
					}
					b.consumed.Add(1)
				}
			}
		}()
	}
}

func (b *Broker) Close() {
	if b.closed.CompareAndSwap(false, true) {
		close(b.ch)
	}
}

func (b *Broker) Wait() { b.wg.Wait() }

func (b *Broker) Depth() int { return len(b.ch) }

type Stats struct {
	Produced  int64
	Consumed  int64
	Failed    int64
	Depth     int
	Inflight  int64
	OldestAge time.Duration
}

func (b *Broker) Stats() Stats {
	st := Stats{
		Produced: b.produced.Load(),
		Consumed: b.consumed.Load(),
		Failed:   b.failed.Load(),
		Depth:    len(b.ch),
		Inflight: b.inflight.Load(),
	}
	if o := b.oldest.Load(); o > 0 {
		st.OldestAge = time.Since(time.Unix(0, o))
	}
	return st
}

// BacklogPressure waits until depth drops to <= target or timeout.
func (b *Broker) BacklogPressure(ctx context.Context, target int, poll time.Duration) error {
	t := time.NewTicker(poll)
	defer t.Stop()
	for {
		if b.Depth() <= target && b.inflight.Load() == 0 {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-t.C:
		}
	}
}
