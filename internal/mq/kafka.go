package mq

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/segmentio/kafka-go"
)

// KafkaBroker publishes to Kafka topics and runs background consumers.
// Prefer this in production; fall back to MemoryBroker for local tests.
type KafkaBroker struct {
	brokers []string
	writers map[string]*kafka.Writer
	mu      sync.Mutex
	cancels []context.CancelFunc
	wg      sync.WaitGroup
}

func NewKafkaBroker(brokersCSV string) *KafkaBroker {
	parts := strings.Split(brokersCSV, ",")
	brokers := make([]string, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p != "" {
			brokers = append(brokers, p)
		}
	}
	return &KafkaBroker{
		brokers: brokers,
		writers: make(map[string]*kafka.Writer),
	}
}

func (k *KafkaBroker) writer(topic string) *kafka.Writer {
	k.mu.Lock()
	defer k.mu.Unlock()
	if w, ok := k.writers[topic]; ok {
		return w
	}
	w := &kafka.Writer{
		Addr:         kafka.TCP(k.brokers...),
		Topic:        topic,
		Balancer:     &kafka.LeastBytes{},
		RequiredAcks: kafka.RequireOne,
		Async:        false,
	}
	k.writers[topic] = w
	return w
}

func (k *KafkaBroker) Publish(ctx context.Context, topic, key string, payload any) error {
	raw, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	return k.writer(topic).WriteMessages(ctx, kafka.Message{
		Key:   []byte(key),
		Value: raw,
		Time:  time.Now(),
	})
}

func (k *KafkaBroker) Subscribe(topic string, h Handler) error {
	r := kafka.NewReader(kafka.ReaderConfig{
		Brokers:  k.brokers,
		Topic:    topic,
		GroupID:  fmt.Sprintf("live-interaction-%s", topic),
		MinBytes: 1,
		MaxBytes: 10e6,
	})
	ctx, cancel := context.WithCancel(context.Background())
	k.mu.Lock()
	k.cancels = append(k.cancels, cancel)
	k.mu.Unlock()

	k.wg.Add(1)
	go func() {
		defer k.wg.Done()
		defer r.Close()
		for {
			m, err := r.FetchMessage(ctx)
			if err != nil {
				return
			}
			msg := Message{Topic: topic, Key: string(m.Key), Payload: m.Value}
			if err := h(ctx, msg); err == nil {
				_ = r.CommitMessages(ctx, m)
			}
		}
	}()
	return nil
}

func (k *KafkaBroker) Close() error {
	k.mu.Lock()
	for _, c := range k.cancels {
		c()
	}
	for _, w := range k.writers {
		_ = w.Close()
	}
	k.mu.Unlock()
	k.wg.Wait()
	return nil
}
