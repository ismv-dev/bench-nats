package natsx

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"nats-poc/producer/internal/api"
)

// Prueba contra un NATS real (se salta sin NATS_TEST_URL), p. ej.:
//
//	podman run -d --name nats-test -p 4222:4222 localhost/nats-poc-nats:latest /nats-server -js
//	NATS_TEST_URL=nats://host:4222 go test ./internal/natsx/
func TestAgainstRealNATS(t *testing.T) {
	url := os.Getenv("NATS_TEST_URL")
	if url == "" {
		t.Skip("NATS_TEST_URL no definido")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	a, err := Connect(url)
	if err != nil {
		t.Fatal(err)
	}
	defer a.Close()
	if err := a.EnsureStream(ctx); err != nil {
		t.Fatal(err)
	}
	s, err := a.js.Stream(ctx, StreamName)
	if err != nil {
		t.Fatal(err)
	}
	_ = s.DeleteConsumer(ctx, ConsumerName)
	// Como lo crea el consumidor Python.
	if _, err := s.CreateConsumer(ctx, jetstream.ConsumerConfig{
		Durable: ConsumerName, AckPolicy: jetstream.AckExplicitPolicy, AckWait: 10 * time.Second,
		MaxDeliver: 10, MaxAckPending: 100, FilterSubject: StreamSubj,
	}); err != nil {
		t.Fatal(err)
	}

	q, err := a.Queue(ctx)
	if err != nil || q.AckWaitS != 10 || q.MaxDeliver != 10 {
		t.Fatalf("Queue = %+v, %v", q, err)
	}
	md, aw := 50, 20
	got, err := a.SetConsumerConfig(ctx, api.ConsumerChange{MaxDeliver: &md, AckWaitS: &aw})
	if err != nil || got != (api.ConsumerSettings{AckWaitS: 20, MaxDeliver: 50}) {
		t.Fatalf("SetConsumerConfig = %+v, %v", got, err)
	}
	unlimited := -1
	if got, err := a.SetConsumerConfig(ctx, api.ConsumerChange{MaxDeliver: &unlimited}); err != nil || got.MaxDeliver != -1 || got.AckWaitS != 20 {
		t.Fatalf("max_deliver -1 = %+v, %v", got, err)
	}

	// PubAck perdido: el mensaje se guarda y el reenvío con el mismo Msg-Id se descarta.
	before, _ := a.Queue(ctx)
	id := "11111111-2222-4333-8444-" + time.Now().Format("150405000000")
	if err := a.PublishNoAck(ctx, "poc.events.order.paid", id, []byte(`{}`), true); err != nil {
		t.Fatal(err)
	}
	res, err := a.Publish(ctx, "poc.events.order.paid", id, []byte(`{}`), true)
	if err != nil || !res.Duplicate {
		t.Fatalf("reenvío: %+v, %v (quiero Duplicate)", res, err)
	}
	after, _ := a.Queue(ctx)
	if after.LastSeq != before.LastSeq+1 {
		t.Fatalf("LastSeq %d -> %d, quiero +1", before.LastSeq, after.LastSeq)
	}
}
