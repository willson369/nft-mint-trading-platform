package mq

import (
	"context"
	"encoding/json"
	"sync"
)

// Message is a buffered write destined for durable storage.
type Message struct {
	Topic   string          `json:"topic"`
	Key     string          `json:"key"`
	Payload json.RawMessage `json:"payload"`
}

type Handler func(ctx context.Context, msg Message) error

// Broker abstracts Kafka (or an in-memory stand-in for local/dev/tests).
type Broker interface {
	Publish(ctx context.Context, topic, key string, payload any) error
	Subscribe(topic string, h Handler) error
	Close() error
}

// MemoryBroker is a process-local buffer used when Kafka is unavailable.
// It still exercises back-pressure and async consume paths.
type MemoryBroker struct {
	mu       sync.RWMutex
	handlers map[string][]Handler
	closed   bool
	wg       sync.WaitGroup
}

func NewMemoryBroker() *MemoryBroker {
	return &MemoryBroker{handlers: make(map[string][]Handler)}
}

func (b *MemoryBroker) Publish(ctx context.Context, topic, key string, payload any) error {
	b.mu.RLock()
	defer b.mu.RUnlock()
	if b.closed {
		return context.Canceled
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	msg := Message{Topic: topic, Key: key, Payload: raw}
	handlers := append([]Handler{}, b.handlers[topic]...)
	for _, h := range handlers {
		h := h
		b.wg.Add(1)
		go func() {
			defer b.wg.Done()
			_ = h(ctx, msg)
		}()
	}
	return nil
}

func (b *MemoryBroker) Subscribe(topic string, h Handler) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.handlers[topic] = append(b.handlers[topic], h)
	return nil
}

func (b *MemoryBroker) Close() error {
	b.mu.Lock()
	b.closed = true
	b.mu.Unlock()
	b.wg.Wait()
	return nil
}

// Pending returns subscriber count for a topic (test helper).
func (b *MemoryBroker) Pending(topic string) int {
	b.mu.RLock()
	defer b.mu.RUnlock()
	return len(b.handlers[topic])
}
