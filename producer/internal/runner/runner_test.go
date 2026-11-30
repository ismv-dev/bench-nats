package runner

import (
	"context"
	"encoding/json"
	"errors"
	"math"
	"regexp"
	"sync"
	"testing"
	"time"
)

// fakePublisher registra cada llamada. Marca Duplicate=true cuando se repite un
// msgID enviado con sendMsgID=true (como la deduplicación de JetStream), puede
// fallar cada N llamadas o bloquearse hasta que se cancele el contexto.
type fakePublisher struct {
	mu        sync.Mutex
	calls     []call
	seen      map[string]bool
	seq       uint64
	failEvery int
	block     bool
	started   chan struct{}
	once      sync.Once
}

type call struct {
	subject   string
	msgID     string
	data      []byte
	sendMsgID bool
	noAck     bool
}

// PublishNoAck guarda el mensaje como lo haría JetStream (y lo recuerda para
// deduplicar), pero sin devolver PubAck.
func (f *fakePublisher) PublishNoAck(ctx context.Context, subject, msgID string, data []byte, sendMsgID bool) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, call{subject, msgID, append([]byte(nil), data...), sendMsgID, true})
	if sendMsgID && f.seen[msgID] {
		return nil
	}
	if sendMsgID {
		f.seen[msgID] = true
	}
	f.seq++
	return nil
}

func newFake() *fakePublisher {
	return &fakePublisher{seen: map[string]bool{}, started: make(chan struct{})}
}

func (f *fakePublisher) Publish(ctx context.Context, subject, msgID string, data []byte, sendMsgID bool) (PubResult, error) {
	f.once.Do(func() { close(f.started) })
	if f.block {
		<-ctx.Done()
		return PubResult{}, ctx.Err()
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, call{subject, msgID, append([]byte(nil), data...), sendMsgID, false})
	if f.failEvery > 0 && len(f.calls)%f.failEvery == 0 {
		return PubResult{}, errors.New("falla simulada")
	}
	if sendMsgID && f.seen[msgID] {
		return PubResult{Seq: f.seq, Duplicate: true}, nil
	}
	if sendMsgID {
		f.seen[msgID] = true
	}
	f.seq++
	return PubResult{Seq: f.seq}, nil
}

func (f *fakePublisher) snapshot() []call {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]call(nil), f.calls...)
}

// runToEnd lanza una prueba y espera a que deje de estar "corriendo".
func runToEnd(t *testing.T, m *Manager, p Params) Summary {
	t.Helper()
	id, err := m.Start(p)
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	deadline := time.Now().Add(20 * time.Second)
	for time.Now().Before(deadline) {
		s, ok := m.Get(id)
		if !ok {
			t.Fatalf("Get(%q) no encontrado", id)
		}
		if s.Estado != EstadoCorriendo {
			return s
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatal("la prueba no terminó a tiempo")
	return Summary{}
}

func TestValidate(t *testing.T) {
	bad := []Params{
		{Eventos: 0},
		{Eventos: 1_000_001},
		{Eventos: 10, Tasa: -1},
		{Eventos: 10, Tasa: 10_001},
		{Eventos: 10, DuplicarCada: -1},
		{Eventos: 10, RafagaEventos: 5},
		{Eventos: 10, RafagaCadaS: 5},
		{Eventos: 10, RafagaEventos: 5, RafagaCadaS: 3601},
		{Eventos: 10, RafagaEventos: -1, RafagaCadaS: 1},
		{Eventos: 10, SinPubAckCada: -1},
	}
	for _, p := range bad {
		if err := p.Validate(); err == nil {
			t.Errorf("Validate(%+v) debería fallar", p)
		}
	}
	for _, p := range []Params{{Eventos: 100, Tasa: 0}, {Eventos: 1_000_000, Tasa: 10_000}, {Eventos: 1, DuplicarCada: 1}} {
		if err := p.Validate(); err != nil {
			t.Errorf("Validate(%+v) = %v", p, err)
		}
	}
}

func TestStartRejectsInvalidParams(t *testing.T) {
	m := NewManager(newFake())
	if _, err := m.Start(Params{Eventos: 0}); err == nil || errors.Is(err, ErrBusy) {
		t.Fatalf("esperaba error de validación, obtuve %v", err)
	}
}

func TestPublishesAllEventsWithUniqueMsgIDs(t *testing.T) {
	f := newFake()
	s := runToEnd(t, NewManager(f), Params{Eventos: 100})
	calls := f.snapshot()
	if len(calls) != 100 {
		t.Fatalf("llamadas = %d, quiero 100", len(calls))
	}
	ids := map[string]bool{}
	for _, c := range calls {
		if !c.sendMsgID {
			t.Fatal("los originales deben enviar Nats-Msg-Id")
		}
		ids[c.msgID] = true
	}
	if len(ids) != 100 {
		t.Fatalf("msgID distintos = %d", len(ids))
	}
	if s.Publicados != 100 || s.Solicitados != 100 || s.Estado != EstadoTerminada {
		t.Fatalf("resumen inesperado: %+v", s)
	}
	if s.FinNs < s.InicioNs || s.InicioNs == 0 {
		t.Fatalf("tiempos inválidos: %+v", s)
	}
}

func TestSubjectFormat(t *testing.T) {
	f := newFake()
	runToEnd(t, NewManager(f), Params{Eventos: 200})
	re := regexp.MustCompile(`^poc\.events\.(user\.signup|order\.created|order\.paid)$`)
	for _, c := range f.snapshot() {
		if !re.MatchString(c.subject) {
			t.Fatalf("subject inválido: %q", c.subject)
		}
	}
}

func TestPayloadShape(t *testing.T) {
	f := newFake()
	m := NewManager(f)
	runID := runToEnd(t, m, Params{Eventos: 50}).ID
	uuidRe := regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`)
	clienteRe := regexp.MustCompile(`^c-\d{4}$`)
	montoRe := regexp.MustCompile(`"monto":\d+\.\d{2}[,}]`)
	for _, c := range f.snapshot() {
		var ev map[string]any
		if err := json.Unmarshal(c.data, &ev); err != nil {
			t.Fatalf("JSON inválido: %v", err)
		}
		for _, k := range []string{"event_id", "prueba_id", "tipo", "cliente", "monto", "enviado_ns"} {
			if _, ok := ev[k]; !ok {
				t.Fatalf("falta %q en %s", k, c.data)
			}
		}
		id, _ := ev["event_id"].(string)
		if !uuidRe.MatchString(id) {
			t.Fatalf("event_id no es UUID v4: %q", id)
		}
		if id != c.msgID {
			t.Fatalf("event_id %q != msgID %q", id, c.msgID)
		}
		if pid, _ := ev["prueba_id"].(string); pid != runID {
			t.Fatalf("prueba_id %q != id de la prueba %q", pid, runID)
		}
		if cl, _ := ev["cliente"].(string); !clienteRe.MatchString(cl) {
			t.Fatalf("cliente inválido: %q", cl)
		}
		monto, _ := ev["monto"].(float64)
		if monto < 0 || monto > 1000 || math.Abs(monto*100-math.Round(monto*100)) > 1e-6 {
			t.Fatalf("monto inválido: %v", monto)
		}
		if !montoRe.Match(c.data) {
			t.Fatalf("monto sin 2 decimales: %s", c.data)
		}
		if ns, _ := ev["enviado_ns"].(float64); ns <= 0 {
			t.Fatalf("enviado_ns inválido: %v", ev["enviado_ns"])
		}
		if c.subject != "poc.events."+ev["tipo"].(string) {
			t.Fatalf("subject %q no coincide con tipo %q", c.subject, ev["tipo"])
		}
	}
}

func TestDuplicateEveryN(t *testing.T) {
	f := newFake()
	s := runToEnd(t, NewManager(f), Params{Eventos: 100, DuplicarCada: 5})
	if n := len(f.snapshot()); n != 120 {
		t.Fatalf("llamadas = %d, quiero 120", n)
	}
	if s.DuplicadosEnviados != 20 || s.DuplicadosDescartados != 20 || s.Publicados != 100 {
		t.Fatalf("resumen inesperado: %+v", s)
	}
}

func TestDuplicateWithoutMsgID(t *testing.T) {
	f := newFake()
	s := runToEnd(t, NewManager(f), Params{Eventos: 100, DuplicarCada: 5, DuplicarSinMsgID: true})
	if s.DuplicadosEnviados != 20 || s.DuplicadosDescartados != 0 || s.Publicados != 100 {
		t.Fatalf("resumen inesperado: %+v", s)
	}
	calls := f.snapshot()
	extras := 0
	for i, c := range calls {
		if c.sendMsgID {
			continue
		}
		extras++
		if i == 0 || calls[i-1].msgID != c.msgID || string(calls[i-1].data) != string(c.data) {
			t.Fatalf("el duplicado %d no repite su original", i)
		}
		var ev map[string]any
		_ = json.Unmarshal(c.data, &ev)
		if ev["event_id"] != calls[i-1].msgID {
			t.Fatalf("el duplicado no repite el event_id del original")
		}
	}
	if extras != 20 {
		t.Fatalf("extras sin Msg-Id = %d, quiero 20", extras)
	}
}

func TestLostPubAckIsResentAndDeduplicated(t *testing.T) {
	f := newFake()
	m := NewManager(f)
	s := runToEnd(t, m, Params{Eventos: 100, SinPubAckCada: 10})
	if s.Publicados != 100 || s.SinPubAck != 10 || s.ReenviosDescartados != 10 || s.Fallidos != 0 {
		t.Fatalf("resumen inesperado: %+v", s)
	}
	calls := f.snapshot()
	if len(calls) != 110 {
		t.Fatalf("llamadas = %d, quiero 110", len(calls))
	}
	for i, c := range calls {
		if !c.noAck {
			continue
		}
		if !c.sendMsgID || i+1 >= len(calls) || calls[i+1].msgID != c.msgID || calls[i+1].noAck {
			t.Fatalf("la publicación sin PubAck %d no se reenvió con el mismo Msg-Id", i)
		}
	}
	if f.seq != 100 {
		t.Fatalf("mensajes guardados = %d, quiero 100 (los reenvíos se descartan)", f.seq)
	}
	if tot := m.Totals(); tot.SinPubAck != 10 || tot.ReenviosDescartados != 10 || tot.Publicados != 100 {
		t.Fatalf("totales = %+v", tot)
	}
}

func TestLostPubAckWithoutMsgIDStoresTwice(t *testing.T) {
	f := newFake()
	m := NewManager(f)
	s := runToEnd(t, m, Params{Eventos: 50, SinPubAckCada: 5, DuplicarSinMsgID: true})
	if s.Publicados != 50 || s.SinPubAck != 10 || s.ReenviosDescartados != 0 {
		t.Fatalf("resumen inesperado: %+v", s)
	}
	if f.seq != 60 {
		t.Fatalf("mensajes guardados = %d, quiero 60 (sin Msg-Id el reenvío se guarda)", f.seq)
	}
	if tot := m.Totals(); tot.SinPubAck != 10 || tot.ReenviosDescartados != 0 {
		t.Fatalf("totales = %+v", tot)
	}
}

func TestScheduleWithoutBursts(t *testing.T) {
	t0 := time.Unix(0, 0)
	s := newSchedule(t0, 10*time.Millisecond, 0, 0, 0)
	for i := 0; i < 5; i++ {
		at, nb := s.next()
		if nb || !at.Equal(t0.Add(time.Duration(i)*10*time.Millisecond)) {
			t.Fatalf("evento %d: %v %v", i, at.Sub(t0), nb)
		}
	}
}

func TestScheduleMergesBaseAndBursts(t *testing.T) {
	t0 := time.Unix(0, 0)
	// Base: 1 ev/s. Ráfagas: 3 eventos cada 2 s, separados 100 ms.
	s := newSchedule(t0, time.Second, 3, 2*time.Second, 100*time.Millisecond)
	want := []struct {
		ms    int
		burst bool
	}{
		{0, true}, {100, false}, {200, false}, // ráfaga 1 (la base en 0 cede a la ráfaga)
		{0, false},                                 // base 0 (atrasada: sale enseguida)
		{1000, false},                              // base 1
		{2000, true}, {2100, false}, {2200, false}, // ráfaga 2
		{2000, false}, {3000, false}, // base 2 y 3
		{4000, true},
	}
	for i, w := range want {
		at, nb := s.next()
		if got := int(at.Sub(t0) / time.Millisecond); got != w.ms || nb != w.burst {
			t.Fatalf("evento %d: %d ms ráfaga=%v, quiero %d ms ráfaga=%v", i, got, nb, w.ms, w.burst)
		}
	}
}

func TestScheduleOnlyBursts(t *testing.T) {
	t0 := time.Unix(0, 0)
	s := newSchedule(t0, 0, 2, time.Second, 0)
	for i, w := range []int{0, 0, 1000, 1000, 2000} {
		at, _ := s.next()
		if got := int(at.Sub(t0) / time.Millisecond); got != w {
			t.Fatalf("evento %d: %d ms, quiero %d", i, got, w)
		}
	}
}

func TestBurstsRun(t *testing.T) {
	f := newFake()
	t0 := time.Now()
	s := runToEnd(t, NewManager(f), Params{Eventos: 25, RafagaEventos: 10, RafagaCadaS: 1})
	d := time.Since(t0)
	if s.Publicados != 25 || s.Rafagas != 3 {
		t.Fatalf("resumen inesperado: %+v", s)
	}
	// Tres ráfagas: en 0, 1 y 2 s.
	if d < 1900*time.Millisecond || d > 5*time.Second {
		t.Fatalf("duración = %v", d)
	}
}

func TestFailedPublishCounted(t *testing.T) {
	f := newFake()
	f.failEvery = 10
	s := runToEnd(t, NewManager(f), Params{Eventos: 100})
	if s.Fallidos != 10 || s.Publicados != 90 || s.Estado != EstadoTerminada {
		t.Fatalf("resumen inesperado: %+v", s)
	}
}

func TestBusyReturnsErrBusy(t *testing.T) {
	f := newFake()
	f.block = true
	m := NewManager(f)
	first, err := m.Start(Params{Eventos: 10})
	if err != nil {
		t.Fatal(err)
	}
	<-f.started
	if _, err := m.Start(Params{Eventos: 10}); !errors.Is(err, ErrBusy) {
		t.Fatalf("esperaba ErrBusy, obtuve %v", err)
	}
	m.Stop()
	s, ok := m.Get(first)
	if !ok || s.Estado != EstadoDetenida {
		t.Fatalf("estado previo = %+v", s)
	}
	f.block = false
	if _, err := m.Start(Params{Eventos: 5}); err != nil {
		t.Fatalf("Start tras Stop: %v", err)
	}
	m.Stop()
}

func TestStopWithoutRunIsNoop(t *testing.T) {
	NewManager(newFake()).Stop()
}

func TestGetUnknown(t *testing.T) {
	if _, ok := NewManager(newFake()).Get("nope"); ok {
		t.Fatal("Get de id inexistente debe devolver false")
	}
}

func TestPacing(t *testing.T) {
	f := newFake()
	t0 := time.Now()
	s := runToEnd(t, NewManager(f), Params{Eventos: 40, Tasa: 200})
	d := time.Since(t0)
	if d < 150*time.Millisecond || d >= 2*time.Second {
		t.Fatalf("duración = %v", d)
	}
	if s.TasaReal <= 0 || s.TasaReal > 400 {
		t.Fatalf("TasaReal = %v", s.TasaReal)
	}
}

func TestPercentiles(t *testing.T) {
	ms := make([]float64, 0, 100)
	for i := 100; i >= 1; i-- {
		ms = append(ms, float64(i))
	}
	p := PercentilesOf(ms)
	if p.P50 != 50 || p.P95 != 95 || p.P99 != 99 || p.Max != 100 {
		t.Fatalf("percentiles = %+v", p)
	}
	if z := PercentilesOf(nil); z != (Percentiles{}) {
		t.Fatalf("vacío = %+v", z)
	}
}

func TestLatencySamplesBounded(t *testing.T) {
	s := runToEnd(t, NewManager(newFake()), Params{Eventos: 60_000})
	if s.MuestrasLatencia > 50_000 || s.MuestrasLatencia == 0 {
		t.Fatalf("MuestrasLatencia = %d", s.MuestrasLatencia)
	}
	if s.Publicados != 60_000 {
		t.Fatalf("Publicados = %d", s.Publicados)
	}
}

func TestTotalsAccumulateAcrossRuns(t *testing.T) {
	m := NewManager(newFake())
	runToEnd(t, m, Params{Eventos: 50})
	runToEnd(t, m, Params{Eventos: 50, DuplicarCada: 10})
	tot := m.Totals()
	if tot.Publicados != 100 || tot.AckCount != 100 {
		t.Fatalf("totales = %+v", tot)
	}
	if tot.DuplicadosEnviados != 5 || tot.DuplicadosDescartados != 5 {
		t.Fatalf("duplicados = %+v", tot)
	}
	if len(tot.AckBuckets) != len(AckBucketBounds) {
		t.Fatalf("buckets = %d", len(tot.AckBuckets))
	}
	for i := 1; i < len(tot.AckBuckets); i++ {
		if tot.AckBuckets[i] < tot.AckBuckets[i-1] {
			t.Fatalf("buckets decrecientes: %v", tot.AckBuckets)
		}
	}
	if last := tot.AckBuckets[len(tot.AckBuckets)-1]; last != tot.AckCount {
		t.Fatalf("último bucket = %d, AckCount = %d", last, tot.AckCount)
	}
	if tot.AckSum < 0 {
		t.Fatalf("AckSum = %v", tot.AckSum)
	}
}
