package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"nats-poc/producer/internal/runner"
)

// pubDoble publica al instante o se bloquea hasta que se cancele el contexto.
type pubDoble struct{ block bool }

func (p *pubDoble) Publish(ctx context.Context, subject, msgID string, data []byte, sendMsgID bool) (runner.PubResult, error) {
	if p.block {
		<-ctx.Done()
		return runner.PubResult{}, ctx.Err()
	}
	return runner.PubResult{Seq: 1}, nil
}

func (p *pubDoble) PublishNoAck(ctx context.Context, subject, msgID string, data []byte, sendMsgID bool) error {
	return nil
}

// colaConfig implementa ConsumerConfigurer y recuerda el último cambio.
type colaConfig struct {
	colaDoble
	got *ConsumerChange
	err error
}

func (c colaConfig) SetConsumerConfig(ctx context.Context, ch ConsumerChange) (ConsumerSettings, error) {
	if c.err != nil {
		return ConsumerSettings{}, c.err
	}
	*c.got = ch
	s := ConsumerSettings{AckWaitS: 10, MaxDeliver: 10}
	if ch.AckWaitS != nil {
		s.AckWaitS = *ch.AckWaitS
	}
	if ch.MaxDeliver != nil {
		s.MaxDeliver = *ch.MaxDeliver
	}
	return s, nil
}

func TestPostColaConfig(t *testing.T) {
	var got ConsumerChange
	h := NewHandler(runner.NewManager(&pubDoble{}), colaConfig{got: &got})
	rec := do(t, h, "POST", "/api/cola/config", `{"max_deliver":50}`)
	if rec.Code != http.StatusOK {
		t.Fatalf("código = %d: %s", rec.Code, rec.Body)
	}
	if s := decode[ConsumerSettings](t, rec); s.MaxDeliver != 50 || s.AckWaitS != 10 || got.AckWaitS != nil {
		t.Fatalf("respuesta = %+v, cambio = %+v", s, got)
	}
	if rec := do(t, h, "POST", "/api/cola/config", `{"ack_wait_s":30,"max_deliver":-1}`); rec.Code != http.StatusOK {
		t.Fatalf("-1 (sin límite): código = %d", rec.Code)
	}
	for _, body := range []string{`{}`, `{"ack_wait_s":0}`, `{"ack_wait_s":601}`, `{"max_deliver":0}`,
		`{"max_deliver":-2}`, `{"max_deliver":10001}`, `{"otra":1}`, `{"max_deliver":"5"}`, ``} {
		if rec := do(t, h, "POST", "/api/cola/config", body); rec.Code != http.StatusBadRequest {
			t.Errorf("%s: código = %d", body, rec.Code)
		}
	}
	h = NewHandler(runner.NewManager(&pubDoble{}), colaConfig{got: &got, err: errors.New("sin durable")})
	if rec := do(t, h, "POST", "/api/cola/config", `{"max_deliver":5}`); rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("error de JetStream: código = %d", rec.Code)
	}
	h = NewHandler(runner.NewManager(&pubDoble{}), colaDoble{})
	if rec := do(t, h, "POST", "/api/cola/config", `{"max_deliver":5}`); rec.Code != http.StatusNotImplemented {
		t.Fatalf("sin configurador: código = %d", rec.Code)
	}
}

// natsDoble hace de natsvisor.
type natsDoble struct {
	modo  string
	caida int
}

func (n *natsDoble) Estado(ctx context.Context) (int, json.RawMessage, error) {
	return http.StatusOK, json.RawMessage(`{"arranques":1}`), nil
}

func (n *natsDoble) Reiniciar(ctx context.Context, modo string, caidaS int) (int, json.RawMessage, error) {
	n.modo, n.caida = modo, caidaS
	return http.StatusAccepted, json.RawMessage(`{"modo":"` + modo + `"}`), nil
}

func TestNatsControl(t *testing.T) {
	nd := &natsDoble{}
	h := NewHandlerWith(runner.NewManager(&pubDoble{}), colaDoble{}, nd)
	if rec := do(t, h, "GET", "/api/nats", ""); rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "arranques") {
		t.Fatalf("estado: %d %s", rec.Code, rec.Body)
	}
	rec := do(t, h, "POST", "/api/nats/reiniciar", `{"modo":"kill","caida_s":5}`)
	if rec.Code != http.StatusAccepted || nd.modo != "kill" || nd.caida != 5 {
		t.Fatalf("reiniciar: %d %+v", rec.Code, nd)
	}
	for _, body := range []string{`{"modo":"x"}`, `{"modo":"term","caida_s":61}`, `{"modo":"kill","otra":1}`, ``} {
		if rec := do(t, h, "POST", "/api/nats/reiniciar", body); rec.Code != http.StatusBadRequest {
			t.Errorf("%s: código = %d", body, rec.Code)
		}
	}
	h = NewHandler(runner.NewManager(&pubDoble{}), colaDoble{})
	if rec := do(t, h, "POST", "/api/nats/reiniciar", `{"modo":"kill"}`); rec.Code != http.StatusNotImplemented {
		t.Fatalf("sin control: código = %d", rec.Code)
	}
}

func TestPostPruebaBurstsAndLostAck(t *testing.T) {
	h := NewHandler(runner.NewManager(&pubDoble{}), colaDoble{})
	if rec := do(t, h, "POST", "/api/prueba", `{"eventos":3,"rafaga_eventos":3,"rafaga_cada_s":1,"sin_puback_cada":2}`); rec.Code != http.StatusCreated {
		t.Fatalf("válido: código = %d %s", rec.Code, rec.Body)
	}
	h = NewHandler(runner.NewManager(&pubDoble{}), colaDoble{})
	if rec := do(t, h, "POST", "/api/prueba", `{"eventos":3,"rafaga_eventos":3}`); rec.Code != http.StatusBadRequest {
		t.Fatalf("ráfaga sin período: código = %d", rec.Code)
	}
}

type colaDoble struct {
	info QueueInfo
	err  error
}

func (c colaDoble) Queue(ctx context.Context) (QueueInfo, error) { return c.info, c.err }

func do(t *testing.T, h http.Handler, method, path, body string) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequest(method, path, strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func decode[T any](t *testing.T, rec *httptest.ResponseRecorder) T {
	t.Helper()
	var v T
	if err := json.Unmarshal(rec.Body.Bytes(), &v); err != nil {
		t.Fatalf("respuesta no es JSON (%d): %q", rec.Code, rec.Body.String())
	}
	return v
}

func TestPostPruebaCreated(t *testing.T) {
	m := runner.NewManager(&pubDoble{})
	h := NewHandler(m, colaDoble{})
	rec := do(t, h, "POST", "/api/prueba", `{"eventos":10,"tasa":0,"duplicar_cada":2,"duplicar_sin_msgid":false}`)
	if rec.Code != http.StatusCreated {
		t.Fatalf("código = %d: %s", rec.Code, rec.Body)
	}
	got := decode[map[string]string](t, rec)
	if got["id"] == "" {
		t.Fatalf("id vacío: %v", got)
	}
	// La prueba es consultable y termina.
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		r := do(t, h, "GET", "/api/prueba/"+got["id"], "")
		if r.Code != http.StatusOK {
			t.Fatalf("GET código = %d", r.Code)
		}
		s := decode[map[string]any](t, r)
		if s["estado"] == runner.EstadoTerminada {
			if s["publicados"].(float64) != 10 || s["duplicados_enviados"].(float64) != 5 {
				t.Fatalf("resumen = %v", s)
			}
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("la prueba no terminó")
}

func TestPostPruebaValidation(t *testing.T) {
	h := NewHandler(runner.NewManager(&pubDoble{}), colaDoble{})
	cases := map[string]string{
		"eventos=0":   `{"eventos":0}`,
		"tasa grande": `{"eventos":10,"tasa":99999}`,
		"JSON roto":   `{"eventos":`,
		"tipo malo":   `{"eventos":"diez"}`,
		"clave rara":  `{"eventos":10,"otra":1}`,
		"vacío":       ``,
		"dos objetos": `{"eventos":1}{"eventos":2}`,
	}
	for name, body := range cases {
		rec := do(t, h, "POST", "/api/prueba", body)
		if rec.Code != http.StatusBadRequest {
			t.Errorf("%s: código = %d", name, rec.Code)
			continue
		}
		if msg := decode[map[string]string](t, rec)["error"]; msg == "" {
			t.Errorf("%s: sin mensaje de error", name)
		}
	}
	rec := do(t, h, "POST", "/api/prueba", `{"eventos":0}`)
	if msg := decode[map[string]string](t, rec)["error"]; !strings.Contains(msg, "eventos") {
		t.Fatalf("el mensaje debería mencionar eventos: %q", msg)
	}
}

func TestPostPruebaCustomPayload(t *testing.T) {
	h := NewHandler(runner.NewManager(&pubDoble{}), colaDoble{})
	rec := do(t, h, "POST", "/api/prueba", `{"eventos":1,"tamano_bytes":2048,"datos":{"origen":"erp"}}`)
	if rec.Code != http.StatusCreated {
		t.Fatalf("válido: código = %d %s", rec.Code, rec.Body.String())
	}
	for _, body := range []string{
		`{"eventos":1,"tamano_bytes":16385}`,
		`{"eventos":1,"datos":[1]}`,
		`{"eventos":1,"datos":"x"}`,
	} {
		h := NewHandler(runner.NewManager(&pubDoble{}), colaDoble{})
		if rec := do(t, h, "POST", "/api/prueba", body); rec.Code != http.StatusBadRequest {
			t.Fatalf("%s: código = %d", body, rec.Code)
		}
	}
}

func TestPostPruebaBodyTooLarge(t *testing.T) {
	h := NewHandler(runner.NewManager(&pubDoble{}), colaDoble{})
	rec := do(t, h, "POST", "/api/prueba", `{"eventos":1,"x":"`+strings.Repeat("a", 1<<20)+`"}`)
	if rec.Code != http.StatusBadRequest {
		t.Fatalf("código = %d", rec.Code)
	}
}

func TestPostPruebaBusy(t *testing.T) {
	m := runner.NewManager(&pubDoble{block: true})
	h := NewHandler(m, colaDoble{})
	if rec := do(t, h, "POST", "/api/prueba", `{"eventos":10}`); rec.Code != http.StatusCreated {
		t.Fatalf("primera: %d", rec.Code)
	}
	rec := do(t, h, "POST", "/api/prueba", `{"eventos":10}`)
	if rec.Code != http.StatusConflict {
		t.Fatalf("segunda: código = %d", rec.Code)
	}
	if msg := decode[map[string]string](t, rec)["error"]; msg == "" {
		t.Fatal("409 sin mensaje")
	}
	if rec := do(t, h, "POST", "/api/prueba/detener", ""); rec.Code != http.StatusNoContent {
		t.Fatalf("detener: %d", rec.Code)
	}
	if rec := do(t, h, "POST", "/api/prueba", `{"eventos":10}`); rec.Code != http.StatusConflict && rec.Code != http.StatusCreated {
		t.Fatalf("tras detener: %d", rec.Code)
	}
	m.Stop()
}

func TestGetPruebaNotFound(t *testing.T) {
	h := NewHandler(runner.NewManager(&pubDoble{}), colaDoble{})
	if rec := do(t, h, "GET", "/api/prueba/no-existe", ""); rec.Code != http.StatusNotFound {
		t.Fatalf("código = %d", rec.Code)
	}
}

func TestGetColaConfirmados(t *testing.T) {
	cola := colaDoble{info: QueueInfo{StreamMsgs: 100, LastSeq: 100, NumPending: 30, NumAckPending: 10, ConsumerExiste: true}}
	h := NewHandler(runner.NewManager(&pubDoble{}), cola)
	rec := do(t, h, "GET", "/api/cola", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("código = %d", rec.Code)
	}
	q := decode[QueueInfo](t, rec)
	if q.Confirmados != 60 || q.NumPending != 30 || q.NumAckPending != 10 || q.TsNs == 0 {
		t.Fatalf("cola = %+v", q)
	}

	cola.info = QueueInfo{LastSeq: 10, NumPending: 30, ConsumerExiste: true}
	rec = do(t, NewHandler(runner.NewManager(&pubDoble{}), cola), "GET", "/api/cola", "")
	if q := decode[QueueInfo](t, rec); q.Confirmados != 0 {
		t.Fatalf("Confirmados negativo no acotado: %+v", q)
	}
}

func TestGetColaWithoutConsumer(t *testing.T) {
	cola := colaDoble{info: QueueInfo{StreamMsgs: 5, LastSeq: 5, ConsumerExiste: false}}
	rec := do(t, NewHandler(runner.NewManager(&pubDoble{}), cola), "GET", "/api/cola", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("código = %d", rec.Code)
	}
	q := decode[QueueInfo](t, rec)
	if q.NumPending != 0 || q.ConsumerExiste {
		t.Fatalf("cola = %+v", q)
	}
}

func TestGetColaError(t *testing.T) {
	rec := do(t, NewHandler(runner.NewManager(&pubDoble{}), colaDoble{err: errors.New("sin NATS")}), "GET", "/api/cola", "")
	if rec.Code != http.StatusServiceUnavailable {
		t.Fatalf("código = %d", rec.Code)
	}
}

func TestHealthz(t *testing.T) {
	if rec := do(t, NewHandler(runner.NewManager(&pubDoble{}), colaDoble{}), "GET", "/healthz", ""); rec.Code != http.StatusOK {
		t.Fatalf("código = %d", rec.Code)
	}
}

// colaConSalud implementa HealthChecker.
type colaConSalud struct {
	colaDoble
	err error
}

func (c colaConSalud) Healthy() error { return c.err }

func TestHealthzReportsNATSDown(t *testing.T) {
	h := NewHandler(runner.NewManager(&pubDoble{}), colaConSalud{err: errors.New("NATS RECONNECTING")})
	rec := do(t, h, "GET", "/healthz", "")
	if rec.Code != http.StatusServiceUnavailable || !strings.Contains(rec.Body.String(), "RECONNECTING") {
		t.Fatalf("código = %d, cuerpo = %q", rec.Code, rec.Body.String())
	}
	if rec := do(t, NewHandler(runner.NewManager(&pubDoble{}), colaConSalud{}), "GET", "/healthz", ""); rec.Code != http.StatusOK {
		t.Fatalf("sano: código = %d", rec.Code)
	}
}

type colaInspector struct {
	colaDoble
	evs    []QueueEvent
	purged bool
	err    error
}

func (c *colaInspector) RecentEvents(ctx context.Context, limit int) ([]QueueEvent, error) {
	if c.err != nil {
		return nil, c.err
	}
	if limit < len(c.evs) {
		return c.evs[:limit], nil
	}
	return c.evs, nil
}

func (c *colaInspector) PurgeStream(ctx context.Context) error {
	if c.err != nil {
		return c.err
	}
	c.purged = true
	return nil
}

func TestColaEventosAndPurgar(t *testing.T) {
	ci := &colaInspector{evs: []QueueEvent{
		{Seq: 2, MsgID: "m2", Subject: "poc.events.order.paid", Time: "2026-01-01T00:00:02Z", Ack: "pendiente"},
		{Seq: 1, MsgID: "m1", Subject: "poc.events.user.signup", Time: "2026-01-01T00:00:01Z", Ack: "ack"},
	}}
	h := NewHandler(runner.NewManager(&pubDoble{}), ci)
	rec := do(t, h, "GET", "/api/cola/eventos?limit=1", "")
	if rec.Code != http.StatusOK {
		t.Fatalf("eventos: %d %s", rec.Code, rec.Body)
	}
	got := decode[struct{ Eventos []QueueEvent `json:"eventos"` }](t, rec)
	if len(got.Eventos) != 1 || got.Eventos[0].Seq != 2 || got.Eventos[0].Ack != "pendiente" {
		t.Fatalf("eventos = %+v", got.Eventos)
	}
	if rec := do(t, h, "GET", "/api/cola/eventos?limit=99", ""); rec.Code != http.StatusBadRequest {
		t.Fatalf("limit=99: %d", rec.Code)
	}
	if rec := do(t, h, "POST", "/api/cola/purgar", ""); rec.Code != http.StatusOK || !ci.purged {
		t.Fatalf("purgar: %d purged=%v", rec.Code, ci.purged)
	}
	hPlain := NewHandler(runner.NewManager(&pubDoble{}), colaDoble{})
	if rec := do(t, hPlain, "GET", "/api/cola/eventos", ""); rec.Code != http.StatusNotImplemented {
		t.Fatalf("sin inspector: %d", rec.Code)
	}
}
