// Package api expone la API HTTP del productor (solo net/http).
package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"time"

	"nats-poc/producer/internal/runner"
)

// QueueInfo describe la cola del consumidor durable pg-writer, leída desde el
// productor para que siga visible aunque el consumidor esté caído.
type QueueInfo struct {
	StreamMsgs     uint64 `json:"stream_msgs"`
	StreamBytes    uint64 `json:"stream_bytes"`
	StreamMaxBytes int64  `json:"stream_max_bytes"`
	DLQMsgs        uint64 `json:"dlq_msgs"`
	DLQBytes       uint64 `json:"dlq_bytes"`
	LastSeq        uint64 `json:"last_seq"`
	AckFloorSeq    uint64 `json:"ack_floor_seq"`
	DeliveredSeq   uint64 `json:"delivered_seq"`
	NumPending     uint64 `json:"num_pending"`
	Confirmados    uint64 `json:"confirmados"`
	NumAckPending  int    `json:"num_ack_pending"`
	NumRedelivered int    `json:"num_redelivered"`
	ConsumerExiste bool   `json:"consumer_existe"`
	AckWaitS       int    `json:"ack_wait_s"`  // configuración actual del durable
	MaxDeliver     int    `json:"max_deliver"` // -1 = sin límite
	TsNs           int64  `json:"ts_ns"`
}

// QueueEvent resume un mensaje almacenado en el stream EVENTS junto con su
// estado estimado de confirmación (ack / sin_ack / pendiente) en pg-writer.
type QueueEvent struct {
	Seq      uint64            `json:"seq"`
	MsgID    string            `json:"msg_id"`
	EventID  string            `json:"event_id,omitempty"`
	PruebaID string            `json:"prueba_id,omitempty"`
	Subject  string            `json:"subject"`
	Tipo     string            `json:"tipo,omitempty"`
	Cliente  string            `json:"cliente,omitempty"`
	Bytes    int               `json:"bytes"`
	Time     string            `json:"time"`
	Ack      string            `json:"ack"`
	Headers  map[string]string `json:"headers,omitempty"`
	Payload  string            `json:"payload,omitempty"`
}

// QueueInspector es opcional: permite leer los últimos eventos del stream
// EVENTS y purgar el stream.
type QueueInspector interface {
	RecentEvents(ctx context.Context, limit int) ([]QueueEvent, error)
	PurgeStream(ctx context.Context) error
}

// QueueReader lee el estado de la cola (en producción, desde JetStream).
type QueueReader interface {
	Queue(ctx context.Context) (QueueInfo, error)
}

// ConsumerSettings son los campos editables del durable pg-writer que expone la página.
type ConsumerSettings struct {
	AckWaitS   int `json:"ack_wait_s"`
	MaxDeliver int `json:"max_deliver"`
}

// ConsumerChange es un cambio parcial (nil = no cambiar).
type ConsumerChange struct {
	AckWaitS   *int `json:"ack_wait_s"`
	MaxDeliver *int `json:"max_deliver"`
}

// Límites de ConsumerChange.
const (
	MaxAckWait    = 600
	MaxMaxDeliver = 10_000
)

// Validate comprueba el cambio. Los mensajes se muestran tal cual en la página.
func (c ConsumerChange) Validate() error {
	if c.AckWaitS == nil && c.MaxDeliver == nil {
		return errors.New("se esperaba ack_wait_s y/o max_deliver")
	}
	if c.AckWaitS != nil && (*c.AckWaitS < 1 || *c.AckWaitS > MaxAckWait) {
		return fmt.Errorf("ack_wait_s debe estar entre 1 y %d segundos", MaxAckWait)
	}
	if c.MaxDeliver != nil && *c.MaxDeliver != -1 && (*c.MaxDeliver < 1 || *c.MaxDeliver > MaxMaxDeliver) {
		return fmt.Errorf("max_deliver debe ser -1 (sin límite) o estar entre 1 y %d", MaxMaxDeliver)
	}
	return nil
}

// ConsumerConfigurer es opcional: si el QueueReader lo implementa,
// POST /api/cola/config cambia ack_wait y max_deliver del durable.
type ConsumerConfigurer interface {
	SetConsumerConfig(ctx context.Context, ch ConsumerChange) (ConsumerSettings, error)
}

// NatsController habla con natsvisor, el supervisor de nats-server (falla
// "reinicio de NATS"). Devuelve el código HTTP y el cuerpo JSON del supervisor.
type NatsController interface {
	Estado(ctx context.Context) (int, json.RawMessage, error)
	Reiniciar(ctx context.Context, modo string, caidaS int) (int, json.RawMessage, error)
}

// NatsRestart es el cuerpo de POST /api/nats/reiniciar.
type NatsRestart struct {
	Modo   string `json:"modo"`
	CaidaS int    `json:"caida_s"`
}

// MaxCaidaNats acota la caída de NATS (igual que natsvisor).
const MaxCaidaNats = 60

// Validate comprueba el pedido.
func (r NatsRestart) Validate() error {
	if r.Modo != "kill" && r.Modo != "term" {
		return errors.New("modo debe ser kill (muere de golpe) o term (apagado ordenado)")
	}
	if r.CaidaS < 0 || r.CaidaS > MaxCaidaNats {
		return fmt.Errorf("caida_s debe estar entre 0 y %d segundos", MaxCaidaNats)
	}
	return nil
}

// HealthChecker es opcional: si el QueueReader lo implementa, /healthz
// responde 503 mientras Healthy devuelva un error (p. ej. NATS desconectado).
type HealthChecker interface {
	Healthy() error
}

const maxBody = 32 << 10 // 32 KiB: parámetros más "datos" (hasta 8 KiB compactados)

// withConfirmados calcula Confirmados = LastSeq - NumPending - NumAckPending,
// acotado a cero, y sella la hora si falta.
func withConfirmados(q QueueInfo) QueueInfo {
	q.Confirmados = 0
	used := q.NumPending
	if q.NumAckPending > 0 {
		used += uint64(q.NumAckPending)
	}
	if q.LastSeq > used {
		q.Confirmados = q.LastSeq - used
	}
	if q.TsNs == 0 {
		q.TsNs = time.Now().UnixNano()
	}
	return q
}

// NewHandler devuelve el enrutador HTTP del productor (sin control de NATS).
func NewHandler(m *runner.Manager, q QueueReader) http.Handler {
	return NewHandlerWith(m, q, nil)
}

// NewHandlerWith es NewHandler con el control de natsvisor (nil = sin él: 501).
func NewHandlerWith(m *runner.Manager, q QueueReader, nc NatsController) http.Handler {
	mux := http.NewServeMux()

	mux.HandleFunc("POST /api/cola/config", func(w http.ResponseWriter, r *http.Request) {
		cc, ok := q.(ConsumerConfigurer)
		if !ok {
			writeError(w, http.StatusNotImplemented, "no se puede cambiar la configuración del durable")
			return
		}
		var ch ConsumerChange
		if err := decodeStrict(w, r, &ch); err != nil {
			writeError(w, http.StatusBadRequest, "JSON inválido: se esperaba {\"ack_wait_s\", \"max_deliver\"}")
			return
		}
		if err := ch.Validate(); err != nil {
			writeError(w, http.StatusBadRequest, err.Error())
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
		defer cancel()
		s, err := cc.SetConsumerConfig(ctx, ch)
		if err != nil {
			writeError(w, http.StatusServiceUnavailable, "no se pudo actualizar el durable: "+err.Error())
			return
		}
		writeJSON(w, http.StatusOK, s)
	})

	mux.HandleFunc("GET /api/nats", func(w http.ResponseWriter, r *http.Request) {
		if nc == nil {
			writeError(w, http.StatusNotImplemented, "sin control de NATS (NATS_CONTROL_URL)")
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		code, body, err := nc.Estado(ctx)
		if err != nil {
			writeError(w, http.StatusServiceUnavailable, "natsvisor no responde: "+err.Error())
			return
		}
		writeRaw(w, code, body)
	})

	mux.HandleFunc("POST /api/nats/reiniciar", func(w http.ResponseWriter, r *http.Request) {
		if nc == nil {
			writeError(w, http.StatusNotImplemented, "sin control de NATS (NATS_CONTROL_URL)")
			return
		}
		var req NatsRestart
		if err := decodeStrict(w, r, &req); err != nil {
			writeError(w, http.StatusBadRequest, "JSON inválido: se esperaba {\"modo\": \"kill\"|\"term\", \"caida_s\"}")
			return
		}
		if err := req.Validate(); err != nil {
			writeError(w, http.StatusBadRequest, err.Error())
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
		defer cancel()
		code, body, err := nc.Reiniciar(ctx, req.Modo, req.CaidaS)
		if err != nil {
			writeError(w, http.StatusServiceUnavailable, "natsvisor no responde: "+err.Error())
			return
		}
		writeRaw(w, code, body)
	})

	mux.HandleFunc("POST /api/prueba", func(w http.ResponseWriter, r *http.Request) {
		p, err := decodeParams(w, r)
		if err != nil {
			writeError(w, http.StatusBadRequest, err.Error())
			return
		}
		id, err := m.Start(p)
		switch {
		case errors.Is(err, runner.ErrBusy):
			writeError(w, http.StatusConflict, err.Error())
		case err != nil:
			writeError(w, http.StatusBadRequest, err.Error())
		default:
			writeJSON(w, http.StatusCreated, map[string]string{"id": id})
		}
	})

	mux.HandleFunc("POST /api/prueba/detener", func(w http.ResponseWriter, r *http.Request) {
		m.Stop()
		w.WriteHeader(http.StatusNoContent)
	})

	mux.HandleFunc("GET /api/prueba/{id}", func(w http.ResponseWriter, r *http.Request) {
		s, ok := m.Get(r.PathValue("id"))
		if !ok {
			writeError(w, http.StatusNotFound, "prueba no encontrada")
			return
		}
		writeJSON(w, http.StatusOK, s)
	})

	mux.HandleFunc("GET /api/cola", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		info, err := q.Queue(ctx)
		if err != nil {
			writeError(w, http.StatusServiceUnavailable, "no se pudo leer la cola: "+err.Error())
			return
		}
		writeJSON(w, http.StatusOK, withConfirmados(info))
	})

	mux.HandleFunc("GET /api/cola/eventos", func(w http.ResponseWriter, r *http.Request) {
		qi, ok := q.(QueueInspector)
		if !ok {
			writeError(w, http.StatusNotImplemented, "inspección de eventos de la cola no disponible")
			return
		}
		limit := 10
		if raw := r.URL.Query().Get("limit"); raw != "" {
			n, err := strconv.Atoi(raw)
			if err != nil || n < 1 || n > 50 {
				writeError(w, http.StatusBadRequest, "limit debe ser un entero entre 1 y 50")
				return
			}
			limit = n
		}
		ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
		defer cancel()
		evs, err := qi.RecentEvents(ctx, limit)
		if err != nil {
			writeError(w, http.StatusServiceUnavailable, "no se pudieron leer eventos de la cola: "+err.Error())
			return
		}
		if evs == nil {
			evs = []QueueEvent{}
		}
		writeJSON(w, http.StatusOK, map[string]any{"eventos": evs})
	})

	mux.HandleFunc("POST /api/cola/purgar", func(w http.ResponseWriter, r *http.Request) {
		qi, ok := q.(QueueInspector)
		if !ok {
			writeError(w, http.StatusNotImplemented, "purga de cola no disponible")
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 5*time.Second)
		defer cancel()
		if err := qi.PurgeStream(ctx); err != nil {
			writeError(w, http.StatusServiceUnavailable, "no se pudo purgar el stream: "+err.Error())
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"ok": true})
	})

	mux.HandleFunc("GET /metrics", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		info, err := q.Queue(ctx)
		w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
		_, _ = io.WriteString(w, RenderMetrics(m.Totals(), info, err))
	})

	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		if hc, ok := q.(HealthChecker); ok {
			if err := hc.Healthy(); err != nil {
				http.Error(w, err.Error(), http.StatusServiceUnavailable)
				return
			}
		}
		_, _ = io.WriteString(w, "ok\n")
	})

	return mux
}

// decodeParams lee un único objeto JSON con claves conocidas y tamaño acotado.
func decodeParams(w http.ResponseWriter, r *http.Request) (runner.Params, error) {
	var p runner.Params
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBody))
	if err != nil {
		return p, errors.New("cuerpo demasiado grande o ilegible")
	}
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&p); err != nil {
		return p, errors.New("JSON inválido: se esperaba {\"eventos\", \"tasa\", \"duplicar_cada\", \"duplicar_sin_msgid\", \"tamano_bytes\", \"datos\", \"rafaga_eventos\", \"rafaga_cada_s\", \"sin_puback_cada\"}")
	}
	if dec.More() {
		return p, errors.New("JSON inválido: hay datos después del objeto")
	}
	return p, p.Validate()
}

// decodeStrict lee un único objeto JSON pequeño con claves conocidas.
func decodeStrict(w http.ResponseWriter, r *http.Request, v any) error {
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 4<<10))
	if err != nil {
		return err
	}
	dec := json.NewDecoder(bytes.NewReader(body))
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		return err
	}
	if dec.More() {
		return errors.New("hay datos después del objeto")
	}
	return nil
}

func writeRaw(w http.ResponseWriter, code int, body []byte) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(code)
	_, _ = w.Write(body)
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]string{"error": msg})
}
