package api

import (
	"strconv"
	"strings"

	"nats-poc/producer/internal/runner"
)

// RenderMetrics escribe las métricas del productor en el formato de texto de
// Prometheus 0.0.4 (a mano, sin dependencias). Si qErr no es nil, imprime
// poc_queue_up 0 y omite los gauges de cola.
func RenderMetrics(t runner.Totals, q QueueInfo, qErr error) string {
	var b strings.Builder
	metric := func(name, typ, help string) {
		b.WriteString("# HELP " + name + " " + help + "\n")
		b.WriteString("# TYPE " + name + " " + typ + "\n")
	}
	value := func(name, labels string, v string) {
		b.WriteString(name)
		if labels != "" {
			b.WriteString("{" + labels + "}")
		}
		b.WriteString(" " + v + "\n")
	}
	u := func(v uint64) string { return strconv.FormatUint(v, 10) }
	f := func(v float64) string { return strconv.FormatFloat(v, 'g', -1, 64) }

	metric("poc_producer_published_total", "counter", "Eventos originales confirmados por JetStream.")
	value("poc_producer_published_total", "", u(t.Publicados))
	metric("poc_producer_published_bytes_total", "counter", "Bytes de los eventos originales confirmados por JetStream.")
	value("poc_producer_published_bytes_total", "", u(t.BytesPublicados))
	metric("poc_producer_duplicates_sent_total", "counter", "Duplicados enviados a propósito.")
	value("poc_producer_duplicates_sent_total", "", u(t.DuplicadosEnviados))
	metric("poc_producer_duplicates_discarded_total", "counter", "Duplicados descartados por JetStream (Nats-Msg-Id).")
	value("poc_producer_duplicates_discarded_total", "", u(t.DuplicadosDescartados))
	metric("poc_producer_failed_total", "counter", "Publicaciones fallidas.")
	value("poc_producer_failed_total", "", u(t.Fallidos))
	metric("poc_producer_lost_puback_total", "counter", "Publicaciones cuyo PubAck se perdió a propósito (falla sin_puback).")
	value("poc_producer_lost_puback_total", "", u(t.SinPubAck))
	metric("poc_producer_resends_discarded_total", "counter", "Reenvíos tras un PubAck perdido descartados por JetStream (Nats-Msg-Id).")
	value("poc_producer_resends_discarded_total", "", u(t.ReenviosDescartados))

	const h = "poc_producer_ack_latency_seconds"
	metric(h, "histogram", "Latencia entre publicar y recibir el PubAck de JetStream.")
	for i, bound := range runner.AckBucketBounds {
		var c uint64
		if i < len(t.AckBuckets) {
			c = t.AckBuckets[i]
		}
		value(h+"_bucket", `le="`+f(bound)+`"`, u(c))
	}
	value(h+"_bucket", `le="+Inf"`, u(t.AckCount))
	value(h+"_sum", "", f(t.AckSum))
	value(h+"_count", "", u(t.AckCount))

	metric("poc_queue_up", "gauge", "1 si el productor pudo leer la cola de JetStream.")
	if qErr != nil {
		value("poc_queue_up", "", "0")
		return b.String()
	}
	value("poc_queue_up", "", "1")
	q = withConfirmados(q)
	consumer := "0"
	if q.ConsumerExiste {
		consumer = "1"
	}
	metric("poc_queue_consumer_exists", "gauge", "1 si existe el consumidor durable pg-writer.")
	value("poc_queue_consumer_exists", "", consumer)
	metric("poc_stream_messages", "gauge", "Mensajes guardados en el stream EVENTS.")
	value("poc_stream_messages", "", u(q.StreamMsgs))
	metric("poc_stream_last_seq", "gauge", "Última secuencia del stream EVENTS.")
	value("poc_stream_last_seq", "", u(q.LastSeq))
	metric("poc_queue_messages", "gauge", "Mensajes del consumidor pg-writer: pendientes de entregar y entregados sin ack.")
	value("poc_queue_messages", `state="pending"`, u(q.NumPending))
	value("poc_queue_messages", `state="ack_pending"`, strconv.Itoa(q.NumAckPending))
	metric("poc_queue_redelivered", "gauge", "Mensajes reentregados y aún sin ack.")
	value("poc_queue_redelivered", "", strconv.Itoa(q.NumRedelivered))
	metric("poc_queue_confirmed", "gauge", "Mensajes confirmados (LastSeq - pendientes - sin ack).")
	value("poc_queue_confirmed", "", u(q.Confirmados))
	return b.String()
}
