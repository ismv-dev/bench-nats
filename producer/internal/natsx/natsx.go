// Package natsx es el adaptador fino sobre nats.go (paquete jetstream).
// Implementa runner.Publisher y api.QueueReader.
package natsx

import (
	"context"
	"errors"
	"fmt"
	"log"
	"time"

	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"nats-poc/producer/internal/api"
	"nats-poc/producer/internal/runner"
)

// Nombres compartidos con el consumidor.
const (
	StreamName   = "EVENTS"
	StreamSubj   = "poc.events.>"
	ConsumerName = "pg-writer"
	// DLQStream captura los avisos que JetStream publica cuando un mensaje de
	// EVENTS agota max_deliver en cualquier consumidor. El consumidor Python
	// los lee (durable dlq-writer) y los registra en events_rechazados.
	DLQStream = "EVENTS_DLQ"
	DLQSubj   = "$JS.EVENT.ADVISORY.CONSUMER.MAX_DELIVERIES." + StreamName + ".*"

	publishTimeout = 5 * time.Second
	connectTimeout = 60 * time.Second
)

// Adapter guarda la conexión NATS y el contexto JetStream.
type Adapter struct {
	nc *nats.Conn
	js jetstream.JetStream
}

var (
	_ runner.Publisher       = (*Adapter)(nil)
	_ api.QueueReader        = (*Adapter)(nil)
	_ api.ConsumerConfigurer = (*Adapter)(nil)
)

// Connect conecta con NATS reintentando con espera creciente hasta 60 s.
// Una vez conectado, nats.go reconecta solo (MaxReconnects(-1)).
func Connect(url string) (*Adapter, error) {
	deadline := time.Now().Add(connectTimeout)
	wait := 250 * time.Millisecond
	for {
		nc, err := nats.Connect(url,
			nats.Name("poc-producer"),
			nats.MaxReconnects(-1),
			nats.ReconnectWait(time.Second),
			nats.DisconnectErrHandler(func(_ *nats.Conn, err error) { log.Printf("NATS desconectado: %v", err) }),
			nats.ReconnectHandler(func(c *nats.Conn) { log.Printf("NATS reconectado a %s", c.ConnectedUrl()) }),
		)
		if err == nil {
			js, jerr := jetstream.New(nc)
			if jerr != nil {
				nc.Close()
				return nil, jerr
			}
			return &Adapter{nc: nc, js: js}, nil
		}
		if time.Now().After(deadline) {
			return nil, fmt.Errorf("no se pudo conectar a %s en %s: %w", url, connectTimeout, err)
		}
		log.Printf("esperando a NATS (%v); reintento en %s", err, wait)
		time.Sleep(wait)
		if wait < 4*time.Second {
			wait *= 2
		}
	}
}

// EnsureStream crea o actualiza el stream EVENTS (en disco, 1 réplica,
// deduplicación de 2 minutos por Nats-Msg-Id) y el stream EVENTS_DLQ.
func (a *Adapter) EnsureStream(ctx context.Context) error {
	if _, err := a.js.CreateOrUpdateStream(ctx, jetstream.StreamConfig{
		Name:      DLQStream,
		Subjects:  []string{DLQSubj},
		Storage:   jetstream.FileStorage,
		Replicas:  1,
		Retention: jetstream.LimitsPolicy,
		Discard:   jetstream.DiscardOld,
		MaxAge:    7 * 24 * time.Hour,
		MaxBytes:  16 << 20,
	}); err != nil {
		return fmt.Errorf("stream %s: %w", DLQStream, err)
	}
	_, err := a.js.CreateOrUpdateStream(ctx, jetstream.StreamConfig{
		Name:       StreamName,
		Subjects:   []string{StreamSubj},
		Storage:    jetstream.FileStorage,
		Replicas:   1,
		Retention:  jetstream.LimitsPolicy,
		Discard:    jetstream.DiscardOld,
		MaxAge:     24 * time.Hour,
		MaxBytes:   256 << 20,
		Duplicates: 2 * time.Minute,
	})
	return err
}

// Publish publica y espera el PubAck. Solo envía Nats-Msg-Id si sendMsgID.
func (a *Adapter) Publish(ctx context.Context, subject, msgID string, data []byte, sendMsgID bool) (runner.PubResult, error) {
	ctx, cancel := context.WithTimeout(ctx, publishTimeout)
	defer cancel()
	var opts []jetstream.PublishOpt
	if sendMsgID {
		opts = append(opts, jetstream.WithMsgID(msgID))
	}
	ack, err := a.js.Publish(ctx, subject, data, opts...)
	if err != nil {
		return runner.PubResult{}, err
	}
	return runner.PubResult{Seq: ack.Sequence, Duplicate: ack.Duplicate}, nil
}

// PublishNoAck publica con NATS core (sin reply): JetStream guarda el mensaje
// porque el subject es del stream, pero no hay PubAck que esperar. Flush
// asegura que salió antes de seguir (el "productor" muere después de esto).
func (a *Adapter) PublishNoAck(ctx context.Context, subject, msgID string, data []byte, sendMsgID bool) error {
	msg := nats.NewMsg(subject)
	msg.Data = data
	if sendMsgID {
		msg.Header.Set(nats.MsgIdHdr, msgID)
	}
	if err := a.nc.PublishMsg(msg); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, publishTimeout)
	defer cancel()
	return a.nc.FlushWithContext(ctx)
}

// SetConsumerConfig cambia ack_wait y/o max_deliver del durable pg-writer en
// JetStream (son campos editables). El cambio vale para todos los
// consumidores que comparten el durable y sobrevive a sus reinicios.
func (a *Adapter) SetConsumerConfig(ctx context.Context, ch api.ConsumerChange) (api.ConsumerSettings, error) {
	s, err := a.js.Stream(ctx, StreamName)
	if err != nil {
		return api.ConsumerSettings{}, err
	}
	c, err := s.Consumer(ctx, ConsumerName)
	if err != nil {
		return api.ConsumerSettings{}, err
	}
	ci, err := c.Info(ctx)
	if err != nil {
		return api.ConsumerSettings{}, err
	}
	cfg := ci.Config
	if ch.AckWaitS != nil {
		cfg.AckWait = time.Duration(*ch.AckWaitS) * time.Second
	}
	if ch.MaxDeliver != nil {
		cfg.MaxDeliver = *ch.MaxDeliver
	}
	updated, err := s.UpdateConsumer(ctx, cfg)
	if err != nil {
		return api.ConsumerSettings{}, err
	}
	log.Printf("durable %s actualizado: ack_wait=%s max_deliver=%d", ConsumerName, cfg.AckWait, cfg.MaxDeliver)
	return settingsOf(updated.CachedInfo().Config), nil
}

func settingsOf(cfg jetstream.ConsumerConfig) api.ConsumerSettings {
	return api.ConsumerSettings{AckWaitS: int(cfg.AckWait / time.Second), MaxDeliver: cfg.MaxDeliver}
}

// Queue lee el estado del stream y del consumidor durable. Si el consumidor
// todavía no existe, devuelve ConsumerExiste=false con los contadores en cero.
func (a *Adapter) Queue(ctx context.Context) (api.QueueInfo, error) {
	q := api.QueueInfo{TsNs: time.Now().UnixNano()}
	s, err := a.js.Stream(ctx, StreamName)
	if err != nil {
		return q, err
	}
	si, err := s.Info(ctx)
	if err != nil {
		return q, err
	}
	q.StreamMsgs = si.State.Msgs
	q.LastSeq = si.State.LastSeq

	c, err := s.Consumer(ctx, ConsumerName)
	if errors.Is(err, jetstream.ErrConsumerNotFound) {
		return q, nil
	}
	if err != nil {
		return q, err
	}
	ci, err := c.Info(ctx)
	if errors.Is(err, jetstream.ErrConsumerNotFound) {
		return q, nil
	}
	if err != nil {
		return q, err
	}
	q.ConsumerExiste = true
	q.NumPending = ci.NumPending
	q.NumAckPending = ci.NumAckPending
	q.NumRedelivered = ci.NumRedelivered
	q.AckWaitS = int(ci.Config.AckWait / time.Second)
	q.MaxDeliver = ci.Config.MaxDeliver
	return q, nil
}

// Healthy devuelve un error si la conexión con NATS no está activa.
func (a *Adapter) Healthy() error {
	if !a.nc.IsConnected() {
		return fmt.Errorf("NATS %s", a.nc.Status())
	}
	return nil
}

// Close vacía y cierra la conexión.
func (a *Adapter) Close() {
	if err := a.nc.Drain(); err != nil {
		a.nc.Close()
	}
}
