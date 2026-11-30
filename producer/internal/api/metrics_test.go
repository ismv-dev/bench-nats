package api

import (
	"errors"
	"net/http"
	"regexp"
	"strings"
	"testing"
	"time"

	"nats-poc/producer/internal/runner"
)

func sampleTotals() runner.Totals {
	b := make([]uint64, len(runner.AckBucketBounds))
	for i := range b {
		b[i] = uint64(10 * (i + 1))
	}
	return runner.Totals{Publicados: 100, BytesPublicados: 19200, DuplicadosEnviados: 20, DuplicadosDescartados: 20, Fallidos: 3,
		AckBuckets: b, AckSum: 0.25, AckCount: 100}
}

func TestRenderMetricsCounters(t *testing.T) {
	out := RenderMetrics(sampleTotals(), QueueInfo{}, nil)
	for _, want := range []string{
		"poc_producer_published_total 100\n",
		"poc_producer_published_bytes_total 19200\n",
		"poc_producer_duplicates_sent_total 20\n",
		"poc_producer_duplicates_discarded_total 20\n",
		"poc_producer_failed_total 3\n",
		"# TYPE poc_producer_ack_latency_seconds histogram\n",
		`poc_producer_ack_latency_seconds_bucket{le="0.001"} 10` + "\n",
		`poc_producer_ack_latency_seconds_bucket{le="1"} 100` + "\n",
		`poc_producer_ack_latency_seconds_bucket{le="+Inf"} 100` + "\n",
		"poc_producer_ack_latency_seconds_sum 0.25\n",
		"poc_producer_ack_latency_seconds_count 100\n",
		"poc_queue_up 1\n",
	} {
		if !strings.Contains(out, want) {
			t.Errorf("falta %q en:\n%s", want, out)
		}
	}
}

func TestRenderMetricsQueueGauges(t *testing.T) {
	q := QueueInfo{StreamMsgs: 90, LastSeq: 100, NumPending: 30, NumAckPending: 10, NumRedelivered: 4, ConsumerExiste: true}
	out := RenderMetrics(sampleTotals(), q, nil)
	for _, want := range []string{
		`poc_queue_messages{state="pending"} 30`,
		`poc_queue_messages{state="ack_pending"} 10`,
		"poc_stream_messages 90",
		"poc_stream_last_seq 100",
		"poc_queue_redelivered 4",
		"poc_queue_confirmed 60",
	} {
		if !strings.Contains(out, want+"\n") {
			t.Errorf("falta %q", want)
		}
	}
}

func TestRenderMetricsQueueError(t *testing.T) {
	out := RenderMetrics(sampleTotals(), QueueInfo{NumPending: 30}, errors.New("sin NATS"))
	if !strings.Contains(out, "poc_queue_up 0\n") {
		t.Fatal("falta poc_queue_up 0")
	}
	if !strings.Contains(out, "poc_producer_published_total 100\n") {
		t.Fatal("se perdieron los contadores")
	}
	for _, gone := range []string{"poc_queue_messages", "poc_stream_messages", "poc_queue_confirmed"} {
		if strings.Contains(out, gone) {
			t.Errorf("con error no debería aparecer %s", gone)
		}
	}
}

func TestRenderMetricsTypeLines(t *testing.T) {
	out := RenderMetrics(sampleTotals(), QueueInfo{ConsumerExiste: true}, nil)
	types := regexp.MustCompile(`(?m)^# TYPE ([a-z_]+) (counter|gauge|histogram)$`)
	declared := map[string]string{}
	for _, m := range types.FindAllStringSubmatch(out, -1) {
		declared[m[1]] = m[2]
	}
	for _, line := range strings.Split(strings.TrimSpace(out), "\n") {
		if strings.HasPrefix(line, "#") {
			continue
		}
		name := line[:strings.IndexAny(line, "{ ")]
		if _, ok := declared[name]; ok {
			continue
		}
		base := strings.TrimSuffix(strings.TrimSuffix(strings.TrimSuffix(name, "_bucket"), "_sum"), "_count")
		if declared[base] != "histogram" {
			t.Errorf("métrica sin # TYPE: %q", line)
		}
	}
}

func TestMetricsRoute(t *testing.T) {
	m := runner.NewManager(&pubDoble{})
	if _, err := m.Start(runner.Params{Eventos: 20}); err != nil {
		t.Fatal(err)
	}
	deadline := time.Now().Add(5 * time.Second)
	for m.Totals().Publicados < 20 && time.Now().Before(deadline) {
		time.Sleep(2 * time.Millisecond)
	}
	h := NewHandler(m, colaDoble{info: QueueInfo{ConsumerExiste: true}})
	rec := do(t, h, "GET", "/metrics", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("código = %d", rec.Code)
	}
	if ct := rec.Header().Get("Content-Type"); !strings.HasPrefix(ct, "text/plain") || !strings.Contains(ct, "version=0.0.4") {
		t.Fatalf("Content-Type = %q", ct)
	}
	if !strings.Contains(rec.Body.String(), "poc_producer_published_total 20\n") {
		t.Fatalf("cuerpo:\n%s", rec.Body)
	}
}
