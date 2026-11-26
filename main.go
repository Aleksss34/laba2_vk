package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/segmentio/kafka-go"
)

type Event struct {
	ID        string    `json:"event_id"`
	OrderID   string    `json:"order_id"`
	Type      string    `json:"event_type"`
	Amount    int       `json:"amount"`
	CreatedAt time.Time `json:"created_at"`
}

const topic = "order-events"

func main() {
	if len(os.Args) < 2 {
		log.Fatal("usage: app producer|stream|batch")
	}
	ctx := context.Background()
	var err error
	switch os.Args[1] {
	case "producer":
		err = produce(ctx)
	case "stream":
		err = stream(ctx)
	case "batch":
		err = batch(ctx)
	default:
		err = fmt.Errorf("unknown mode %q", os.Args[1])
	}
	if err != nil {
		log.Fatal(err)
	}
}

func db(ctx context.Context) (*pgxpool.Pool, error) {
	dsn := env("DATABASE_URL", "postgres://app:app@postgres:5432/events?sslmode=disable")
	var p *pgxpool.Pool
	var err error
	for i := 0; i < 30; i++ {
		p, err = pgxpool.New(ctx, dsn)
		if err == nil {
			if e := p.Ping(ctx); e == nil {
				return p, nil
			} else {
				err = e
			}
			p.Close()
		}
		time.Sleep(time.Second)
	}
	return nil, fmt.Errorf("connect postgres: %w", err)
}

func produce(ctx context.Context) error {
	brokers := []string{env("KAFKA_BROKERS", "redpanda:9092")}
	w := &kafka.Writer{Addr: kafka.TCP(brokers...), Topic: topic, Balancer: &kafka.Hash{}, RequiredAcks: kafka.RequireAll, Async: false}
	defer w.Close()
	if err := os.MkdirAll("/data", 0755); err != nil {
		return err
	}
	f, err := os.Create("/data/events.jsonl")
	if err != nil {
		return err
	}
	defer f.Close()
	enc := json.NewEncoder(f)
	for i := 1; i <= 20; i++ {
		e := Event{ID: fmt.Sprintf("evt-%03d", i), OrderID: fmt.Sprintf("order-%03d", (i+1)/2), Type: []string{"OrderCreated", "OrderPaid", "OrderCancelled"}[(i-1)%3], Amount: 1000 + i*125, CreatedAt: time.Now().UTC()}
		b, err := json.Marshal(e)
		if err != nil {
			return err
		}
		if err = enc.Encode(e); err != nil {
			return err
		}
		if err = w.WriteMessages(ctx, kafka.Message{Key: []byte(e.OrderID), Value: b, Time: e.CreatedAt}); err != nil {
			return fmt.Errorf("publish %s: %w", e.ID, err)
		}
		// Повторяем каждое пятое событие, чтобы проверить идемпотентность.
		if i%5 == 0 {
			if err = w.WriteMessages(ctx, kafka.Message{Key: []byte(e.OrderID), Value: b, Time: e.CreatedAt}); err != nil {
				return err
			}
			if err = enc.Encode(e); err != nil {
				return err
			}
		}
	}
	log.Println("producer: опубликованы 20 уникальных событий и 4 повтора; файл /data/events.jsonl создан")
	return nil
}

func stream(ctx context.Context) error {
	p, err := db(ctx)
	if err != nil {
		return err
	}
	defer p.Close()
	r := kafka.NewReader(kafka.ReaderConfig{Brokers: []string{env("KAFKA_BROKERS", "redpanda:9092")}, Topic: topic, GroupID: "order-stream-workers", MinBytes: 1, MaxBytes: 10e6, CommitInterval: 0})
	defer r.Close()
	log.Println("stream: ожидание событий Kafka")
	for {
		m, err := r.FetchMessage(ctx)
		if err != nil {
			if errors.Is(err, context.Canceled) {
				return nil
			}
			return err
		}
		var e Event
		if err = json.Unmarshal(m.Value, &e); err != nil {
			log.Printf("invalid message at offset %d: %v", m.Offset, err)
			if err = r.CommitMessages(ctx, m); err != nil {
				return err
			}
			continue
		}
		tag, err := p.Exec(ctx, `INSERT INTO stream_events(event_id,order_id,event_type,amount,created_at) VALUES($1,$2,$3,$4,$5) ON CONFLICT(event_id) DO NOTHING`, e.ID, e.OrderID, e.Type, e.Amount, e.CreatedAt)
		if err != nil {
			return fmt.Errorf("save event %s: %w", e.ID, err)
		}
		if tag.RowsAffected() == 1 {
			log.Printf("stream: обработано %s", e.ID)
		} else {
			log.Printf("stream: повтор %s пропущен", e.ID)
		}
		// Коммит Kafka выполняется только после успешной записи в БД.
		if err = r.CommitMessages(ctx, m); err != nil {
			return fmt.Errorf("commit kafka offset: %w", err)
		}
	}
}

func batch(ctx context.Context) error {
	p, err := db(ctx)
	if err != nil {
		return err
	}
	defer p.Close()
	f, err := os.Open("/data/events.jsonl")
	if err != nil {
		return fmt.Errorf("open batch input: %w", err)
	}
	defer f.Close()
	// Файл содержит JSON Lines; чтение построчно позволяет обрабатывать большие наборы.
	dec := json.NewDecoder(f)
	tx, err := p.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	count, inserted := 0, 0
	for {
		var e Event
		err = dec.Decode(&e)
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return fmt.Errorf("decode batch input: %w", err)
		}
		count++
		tag, err := tx.Exec(ctx, `INSERT INTO batch_events(event_id,order_id,event_type,amount,created_at) VALUES($1,$2,$3,$4,$5) ON CONFLICT(event_id) DO NOTHING`, e.ID, e.OrderID, e.Type, e.Amount, e.CreatedAt)
		if err != nil {
			return err
		}
		inserted += int(tag.RowsAffected())
	}
	if err = tx.Commit(ctx); err != nil {
		return err
	}
	log.Printf("batch: прочитано строк %d, добавлено уникальных событий %d, повторов %d", count, inserted, count-inserted)
	return nil
}

func env(k, fallback string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return fallback
}
