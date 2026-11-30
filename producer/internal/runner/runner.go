// Package runner contiene la lógica de las pruebas de carga del productor.
//
// No depende de terceros: publica a través de la interfaz Publisher, que en
// producción implementa el adaptador de nats.go (internal/natsx) y en las
// pruebas un doble en memoria.
package runner

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	mrand "math/rand/v2"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Publisher publica un mensaje en JetStream. Si sendMsgID es true, envía la
// cabecera Nats-Msg-Id con msgID para que JetStream deduplique.
//
// PublishNoAck publica sin pedir ni esperar el PubAck (publicación core de
// NATS): JetStream guarda el mensaje, pero el productor nunca sabe si llegó.
// Sirve para simular un productor que muere antes de recibir el PubAck.
type Publisher interface {
	Publish(ctx context.Context, subject, msgID string, data []byte, sendMsgID bool) (PubResult, error)
	PublishNoAck(ctx context.Context, subject, msgID string, data []byte, sendMsgID bool) error
}

// PubResult es la confirmación (PubAck) de JetStream.
type PubResult struct {
	Seq       uint64
	Duplicate bool
}

// Params son los parámetros de una prueba.
//
// Carga personalizada: Datos es un objeto JSON propio que viaja tal cual en
// cada evento (campo "datos"), y TamanoBytes fija el tamaño total del evento
// en bytes: se completa con un campo "relleno" de caracteres aleatorios
// (incompresibles). 0 = sin relleno (el evento ocupa lo mínimo, ~190 bytes
// más los datos). Si el mínimo ya supera TamanoBytes, no se agrega relleno.
//
// Ráfagas periódicas: con RafagaEventos y RafagaCadaS > 0, cada RafagaCadaS
// segundos (la primera al empezar) salen RafagaEventos eventos seguidos, sin
// pausa. Entre ráfagas se publica a Tasa ev/s; con ráfagas, Tasa 0 significa
// "solo ráfagas". Todos cuentan dentro de Eventos.
//
// PubAck perdido: con SinPubAckCada = N, cada N eventos el productor publica
// sin esperar el PubAck (como si muriera justo antes de recibirlo) y luego lo
// reenvía igual, con el mismo Nats-Msg-Id, como haría al reiniciar. JetStream
// descarta el reenvío. DuplicarSinMsgID también quita el Nats-Msg-Id de estos
// reenvíos: entonces el stream guarda dos copias y PostgreSQL absorbe una.
type Params struct {
	Eventos          int             `json:"eventos"`
	Tasa             int             `json:"tasa"`
	DuplicarCada     int             `json:"duplicar_cada"`
	DuplicarSinMsgID bool            `json:"duplicar_sin_msgid"`
	TamanoBytes      int             `json:"tamano_bytes"`
	Datos            json.RawMessage `json:"datos,omitempty"`
	RafagaEventos    int             `json:"rafaga_eventos,omitempty"`
	RafagaCadaS      int             `json:"rafaga_cada_s,omitempty"`
	SinPubAckCada    int             `json:"sin_puback_cada,omitempty"`
}

// Límites de los parámetros.
const (
	MaxEventos = 1_000_000
	MaxTasa    = 10_000
	// MaxTamano acota cada evento: con lotes de 100, el consumidor (80 MiB)
	// llegó a 72 MB y PostgreSQL a 107 MB con eventos de 64 KiB. El caudal
	// total, que es lo que agota la memoria de NATS, lo acota MaxCaudal.
	MaxTamano = 16 << 10
	MaxDatos  = 8 << 10
	// MaxRafagaCada acota la separación entre ráfagas (1 hora).
	MaxRafagaCada = 3600
)

// Validate comprueba los parámetros. Los mensajes van en español porque se
// muestran tal cual en la página web.
func (p Params) Validate() error {
	switch {
	case p.Eventos < 1 || p.Eventos > MaxEventos:
		return fmt.Errorf("eventos debe estar entre 1 y %d", MaxEventos)
	case p.Tasa < 0 || p.Tasa > MaxTasa:
		return fmt.Errorf("tasa debe estar entre 0 (sin pausa) y %d eventos/s", MaxTasa)
	case p.DuplicarCada < 0:
		return errors.New("duplicar_cada debe ser 0 (sin duplicados) o mayor")
	case p.TamanoBytes < 0 || p.TamanoBytes > MaxTamano:
		return fmt.Errorf("tamano_bytes debe estar entre 0 (mínimo) y %d", MaxTamano)
	case p.RafagaEventos < 0 || p.RafagaEventos > MaxEventos:
		return fmt.Errorf("rafaga_eventos debe estar entre 0 (sin ráfagas) y %d", MaxEventos)
	case p.RafagaCadaS < 0 || p.RafagaCadaS > MaxRafagaCada:
		return fmt.Errorf("rafaga_cada_s debe estar entre 0 (sin ráfagas) y %d segundos", MaxRafagaCada)
	case (p.RafagaEventos > 0) != (p.RafagaCadaS > 0):
		return errors.New("las ráfagas necesitan rafaga_eventos y rafaga_cada_s mayores que 0 (o ambos en 0)")
	case p.SinPubAckCada < 0:
		return errors.New("sin_puback_cada debe ser 0 (siempre con PubAck) o mayor")
	}
	_, err := compactDatos(p.Datos)
	return err
}

// compactDatos valida Datos y lo devuelve compactado: un objeto JSON de hasta
// MaxDatos bytes, con números representables en float64 (el consumidor los
// lee así) y sin el carácter NUL (PostgreSQL no lo admite en jsonb).
func compactDatos(raw json.RawMessage) ([]byte, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return nil, nil
	}
	var obj map[string]any
	if trimmed[0] != '{' || json.Unmarshal(trimmed, &obj) != nil {
		return nil, errors.New("datos debe ser un objeto JSON válido, p. ej. {\"cliente\": \"acme\"}")
	}
	if hasNUL(obj) {
		return nil, errors.New("datos no puede contener el carácter NUL (\\u0000)")
	}
	var buf bytes.Buffer
	if err := json.Compact(&buf, trimmed); err != nil {
		return nil, errors.New("datos debe ser un objeto JSON válido")
	}
	if buf.Len() > MaxDatos {
		return nil, fmt.Errorf("datos ocupa %d bytes; el máximo es %d", buf.Len(), MaxDatos)
	}
	return buf.Bytes(), nil
}

func hasNUL(v any) bool {
	switch x := v.(type) {
	case string:
		return strings.ContainsRune(x, 0)
	case map[string]any:
		for k, e := range x {
			if strings.ContainsRune(k, 0) || hasNUL(e) {
				return true
			}
		}
	case []any:
		for _, e := range x {
			if hasNUL(e) {
				return true
			}
		}
	}
	return false
}

// Percentiles de latencia en milisegundos (nearest-rank).
type Percentiles struct {
	P50 float64 `json:"p50"`
	P95 float64 `json:"p95"`
	P99 float64 `json:"p99"`
	Max float64 `json:"max"`
}

// Estados de una prueba.
const (
	EstadoCorriendo = "corriendo"
	EstadoTerminada = "terminada"
	EstadoDetenida  = "detenida"
)

// Summary es el resumen (en curso o final) de una prueba.
type Summary struct {
	ID                    string      `json:"id"`
	Estado                string      `json:"estado"`
	Params                Params      `json:"params"`
	Solicitados           int         `json:"solicitados"`
	Publicados            int         `json:"publicados"`
	BytesPublicados       int64       `json:"bytes_publicados"`
	TamanoMedio           float64     `json:"tamano_medio"`
	DuplicadosEnviados    int         `json:"duplicados_enviados"`
	DuplicadosDescartados int         `json:"duplicados_descartados"`
	Fallidos              int         `json:"fallidos"`
	Rafagas               int         `json:"rafagas"`
	SinPubAck             int         `json:"sin_puback"`           // publicaciones cuyo PubAck se perdió
	ReenviosDescartados   int         `json:"reenvios_descartados"` // reenvíos que NATS descartó por Nats-Msg-Id
	MuestrasLatencia      int         `json:"muestras_latencia"`
	TasaReal              float64     `json:"tasa_real"`
	TasaMaxima            int         `json:"tasa_maxima"` // > 0 si el caudal limitó la tasa
	LatAck                Percentiles `json:"lat_ack_ms"`
	InicioNs              int64       `json:"inicio_ns"`
	FinNs                 int64       `json:"fin_ns"`
}

// ErrBusy indica que ya hay una prueba en curso.
var ErrBusy = errors.New("ya hay una prueba en curso")

// AckBucketBounds son los límites (en segundos) del histograma de latencia de
// ack que se expone en /metrics.
var AckBucketBounds = []float64{0.001, 0.002, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1}

// Totals son contadores acumulados entre pruebas (para Prometheus).
// AckBuckets es acumulativo: AckBuckets[i] cuenta las muestras <= AckBucketBounds[i].
type Totals struct {
	Publicados            uint64
	BytesPublicados       uint64
	DuplicadosEnviados    uint64
	DuplicadosDescartados uint64
	Fallidos              uint64
	SinPubAck             uint64
	ReenviosDescartados   uint64
	AckBuckets            []uint64
	AckSum                float64
	AckCount              uint64
}

const (
	reservoirSize = 50_000
	keepRuns      = 20
)

var tipos = [...]string{"user.signup", "order.created", "order.paid"}

// Manager ejecuta una prueba a la vez y guarda los resúmenes recientes.
type Manager struct {
	pub Publisher

	mu     sync.Mutex
	runs   map[string]*run
	order  []string
	active *run

	tmu    sync.Mutex
	totals Totals
}

type run struct {
	mu     sync.Mutex
	sum    Summary
	lat    reservoir
	cancel context.CancelFunc
	done   chan struct{}
}

// NewManager crea un Manager que publica con pub.
func NewManager(pub Publisher) *Manager {
	return &Manager{
		pub:    pub,
		runs:   map[string]*run{},
		totals: Totals{AckBuckets: make([]uint64, len(AckBucketBounds))},
	}
}

// Start valida p y lanza la prueba en segundo plano. Devuelve ErrBusy si ya
// hay otra en curso.
func (m *Manager) Start(p Params) (string, error) {
	if err := p.Validate(); err != nil {
		return "", err
	}
	p.Datos, _ = compactDatos(p.Datos) // ya validado
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.active != nil {
		select {
		case <-m.active.done:
		default:
			return "", ErrBusy
		}
	}
	ctx, cancel := context.WithCancel(context.Background())
	r := &run{
		sum: Summary{
			ID:          newUUID(),
			Estado:      EstadoCorriendo,
			Params:      p,
			Solicitados: p.Eventos,
			InicioNs:    time.Now().UnixNano(),
		},
		lat:    reservoir{max: reservoirSize},
		cancel: cancel,
		done:   make(chan struct{}),
	}
	m.runs[r.sum.ID] = r
	m.order = append(m.order, r.sum.ID)
	for len(m.order) > keepRuns {
		delete(m.runs, m.order[0])
		m.order = m.order[1:]
	}
	m.active = r
	go m.execute(ctx, r, p)
	return r.sum.ID, nil
}

// Stop detiene la prueba en curso (si la hay) y espera a que termine.
func (m *Manager) Stop() {
	m.mu.Lock()
	r := m.active
	m.mu.Unlock()
	if r == nil {
		return
	}
	r.cancel()
	<-r.done
}

// Get devuelve el resumen de la prueba id.
func (m *Manager) Get(id string) (Summary, bool) {
	m.mu.Lock()
	r, ok := m.runs[id]
	m.mu.Unlock()
	if !ok {
		return Summary{}, false
	}
	return r.summary(), true
}

// Totals devuelve una copia de los contadores acumulados.
func (m *Manager) Totals() Totals {
	m.tmu.Lock()
	defer m.tmu.Unlock()
	t := m.totals
	t.AckBuckets = append([]uint64(nil), m.totals.AckBuckets...)
	return t
}

func (m *Manager) observeAck(sec float64, size int) {
	m.tmu.Lock()
	defer m.tmu.Unlock()
	for i, b := range AckBucketBounds {
		if sec <= b {
			m.totals.AckBuckets[i]++
		}
	}
	m.totals.AckSum += sec
	m.totals.AckCount++
	m.totals.Publicados++
	m.totals.BytesPublicados += uint64(size)
}

func (m *Manager) addTotals(dupSent, dupDiscarded, failed uint64) {
	m.tmu.Lock()
	defer m.tmu.Unlock()
	m.totals.DuplicadosEnviados += dupSent
	m.totals.DuplicadosDescartados += dupDiscarded
	m.totals.Fallidos += failed
}

func (m *Manager) addLostAck(discarded bool) {
	m.tmu.Lock()
	defer m.tmu.Unlock()
	m.totals.SinPubAck++
	if discarded {
		m.totals.ReenviosDescartados++
	}
}

// schedule decide cuándo sale cada evento. Sin ráfagas es la agenda absoluta
// de siempre: el evento i sale en start + i*interval (interval 0 = sin pausa).
// Con ráfagas se mezclan dos agendas: la base (cada interval; 0 = sin tráfico
// base) y las ráfagas (burstSize eventos cada burstEvery, la primera en
// start, separados por burstGap dentro de la ráfaga).
type schedule struct {
	start      time.Time
	interval   time.Duration
	burstSize  int
	burstEvery time.Duration
	burstGap   time.Duration

	baseN   int       // eventos base ya agendados
	bursts  int       // ráfagas ya empezadas
	inBurst int       // eventos que faltan de la ráfaga en curso
	burstAt time.Time // hora del próximo evento de la ráfaga en curso
}

func newSchedule(start time.Time, interval time.Duration, burstSize int, burstEvery, burstGap time.Duration) *schedule {
	if burstSize <= 0 || burstEvery <= 0 {
		burstSize, burstEvery = 0, 0
	}
	return &schedule{start: start, interval: interval, burstSize: burstSize, burstEvery: burstEvery, burstGap: burstGap}
}

// next devuelve la hora del próximo evento y si empieza una ráfaga nueva.
func (s *schedule) next() (time.Time, bool) {
	if s.burstSize == 0 {
		at := s.start.Add(time.Duration(s.baseN) * s.interval)
		s.baseN++
		return at, false
	}
	if s.inBurst > 0 {
		at := s.burstAt
		s.burstAt = s.burstAt.Add(s.burstGap)
		s.inBurst--
		return at, false
	}
	nextBurst := s.start.Add(time.Duration(s.bursts) * s.burstEvery)
	if s.interval > 0 {
		if base := s.start.Add(time.Duration(s.baseN) * s.interval); base.Before(nextBurst) {
			s.baseN++
			return base, false
		}
	}
	s.bursts++
	s.inBurst = s.burstSize - 1
	s.burstAt = nextBurst.Add(s.burstGap)
	return nextBurst, true
}

// execute genera y publica los eventos de uno en uno (sin acumularlos en
// memoria). Con Tasa > 0 sigue una agenda absoluta: el evento i sale en
// inicio + i*intervalo, así los retrasos no se acumulan.
func (m *Manager) execute(ctx context.Context, r *run, p Params) {
	defer close(r.done)
	defer r.cancel()

	pruebaID := r.sum.ID // fijo desde Start
	var pool []byte
	if p.TamanoBytes > 0 {
		pool = newPool(2 * MaxTamano)
	}
	rate := p.Tasa
	bursts := p.RafagaEventos > 0 && p.RafagaCadaS > 0
	var burstGap time.Duration
	sample := encodeEvent(pruebaID, pruebaID, "order.created", "c-0000", 100_000, time.Now().UnixNano(),
		p.Datos, p.TamanoBytes, pool)
	if maxRate := limitRate(len(sample)); maxRate > 0 {
		limited := false
		if bursts {
			// Las ráfagas también respetan el tope de caudal (se espacian).
			burstGap = time.Second / time.Duration(maxRate)
			limited = true
			if rate > maxRate {
				rate = maxRate
			}
		} else if rate == 0 || rate > maxRate {
			rate = maxRate
			limited = true
		}
		if limited {
			r.mu.Lock()
			r.sum.TasaMaxima = maxRate
			r.mu.Unlock()
		}
	}
	var interval time.Duration
	if rate > 0 {
		interval = time.Second / time.Duration(rate)
	}
	start := time.Now()
	sch := newSchedule(start, interval, p.RafagaEventos, time.Duration(p.RafagaCadaS)*time.Second, burstGap)
	timer := time.NewTimer(time.Hour)
	timer.Stop()
	stopped := false

	for i := 0; i < p.Eventos; i++ {
		if ctx.Err() != nil {
			stopped = true
			break
		}
		at, newBurst := sch.next()
		if wait := time.Until(at); wait > 0 {
			timer.Reset(wait)
			select {
			case <-ctx.Done():
				timer.Stop()
				stopped = true
			case <-timer.C:
			}
			if stopped {
				break
			}
		}
		if newBurst {
			r.mu.Lock()
			r.sum.Rafagas++
			r.mu.Unlock()
		}

		tipo := tipos[mrand.IntN(len(tipos))]
		id := newUUID()
		data := encodeEvent(id, pruebaID, tipo, fmt.Sprintf("c-%04d", mrand.IntN(10_000)), mrand.IntN(100_001),
			time.Now().UnixNano(), p.Datos, p.TamanoBytes, pool)
		subject := "poc.events." + tipo

		lostAck := p.SinPubAckCada > 0 && (i+1)%p.SinPubAckCada == 0
		var resent, resentDiscarded bool
		if lostAck {
			// El productor "muere" antes del PubAck: el mensaje sale, pero nunca
			// sabe si llegó. Al "reiniciar" lo reenvía igual (mismo event_id).
			_ = m.pub.PublishNoAck(ctx, subject, id, data, !p.DuplicarSinMsgID)
			resent = true
		}
		t0 := time.Now()
		res, err := m.pub.Publish(ctx, subject, id, data, !(resent && p.DuplicarSinMsgID))
		lat := time.Since(t0)
		if err != nil && ctx.Err() != nil {
			stopped = true
			break
		}
		resentDiscarded = resent && err == nil && res.Duplicate
		r.mu.Lock()
		if resent {
			r.sum.SinPubAck++
			if resentDiscarded {
				r.sum.ReenviosDescartados++
			}
		}
		if err != nil {
			r.sum.Fallidos++
		} else {
			r.sum.Publicados++
			r.sum.BytesPublicados += int64(len(data))
			r.lat.add(float64(lat) / float64(time.Millisecond))
		}
		r.mu.Unlock()
		if resent {
			m.addLostAck(resentDiscarded)
		}
		if err != nil {
			m.addTotals(0, 0, 1)
		} else {
			m.observeAck(lat.Seconds(), len(data))
		}

		if p.DuplicarCada > 0 && (i+1)%p.DuplicarCada == 0 {
			res, derr := m.pub.Publish(ctx, subject, id, data, !p.DuplicarSinMsgID)
			if derr != nil && ctx.Err() != nil {
				stopped = true
				break
			}
			var discarded, failed uint64
			r.mu.Lock()
			r.sum.DuplicadosEnviados++
			switch {
			case derr != nil:
				r.sum.Fallidos++
				failed = 1
			case res.Duplicate:
				r.sum.DuplicadosDescartados++
				discarded = 1
			}
			r.mu.Unlock()
			m.addTotals(1, discarded, failed)
		}
	}

	r.mu.Lock()
	r.sum.FinNs = time.Now().UnixNano()
	if stopped {
		r.sum.Estado = EstadoDetenida
	} else {
		r.sum.Estado = EstadoTerminada
	}
	r.mu.Unlock()
}

func (r *run) summary() Summary {
	r.mu.Lock()
	s := r.sum
	samples := append([]float64(nil), r.lat.samples...)
	r.mu.Unlock()

	s.MuestrasLatencia = len(samples)
	if s.Publicados > 0 {
		s.TamanoMedio = float64(s.BytesPublicados) / float64(s.Publicados)
	}
	s.LatAck = PercentilesOf(samples)
	end := s.FinNs
	if end == 0 {
		end = time.Now().UnixNano()
	}
	if secs := float64(end-s.InicioNs) / 1e9; secs > 0 {
		s.TasaReal = float64(s.Publicados) / secs
	}
	return s
}

// PercentilesOf calcula P50/P95/P99/Max por nearest-rank. Ordena ms en el lugar.
func PercentilesOf(ms []float64) Percentiles {
	n := len(ms)
	if n == 0 {
		return Percentiles{}
	}
	sort.Float64s(ms)
	rank := func(p float64) float64 {
		k := int(math.Ceil(p*float64(n)/100 - 1e-9))
		if k < 1 {
			k = 1
		}
		if k > n {
			k = n
		}
		return ms[k-1]
	}
	return Percentiles{P50: rank(50), P95: rank(95), P99: rank(99), Max: ms[n-1]}
}

// reservoir guarda como mucho max muestras uniformes (algoritmo R).
type reservoir struct {
	max     int
	seen    int
	samples []float64
}

func (r *reservoir) add(v float64) {
	r.seen++
	if len(r.samples) < r.max {
		r.samples = append(r.samples, v)
		return
	}
	if j := mrand.IntN(r.seen); j < r.max {
		r.samples[j] = v
	}
}

// MaxCaudal limita los bytes/s publicados. La memoria de NATS crece con el
// caudal (cachea bloques de 8 MB del stream mientras escribe y el consumidor
// lee). Medido con 64 MiB: 2 y 4 MiB/s sostenidos 60 s sin reinicios; 8 MiB/s,
// 4 reinicios por minuto por OOM (también con GOMEMLIMIT=36MiB). Si la tasa
// pedida (o "sin pausa") superaría este caudal, la prueba se frena sola a
// MaxCaudal / tamaño. Se cambia con CAUDAL_MAX_MIB (ver cmd/producer).
var MaxCaudal = 4 << 20

// limitRate devuelve la tasa máxima (ev/s) para no superar MaxCaudal con
// eventos de size bytes, o 0 si el caudal no limita en la práctica (eventos
// pequeños: el tope superaría MaxTasa y no vale la pena pausar).
func limitRate(size int) int {
	if size <= 0 {
		return 0
	}
	maxRate := MaxCaudal / size
	if maxRate >= MaxTasa {
		return 0
	}
	return max(1, maxRate)
}

// relleno: alfabeto de 64 caracteres seguros en JSON (sin comillas ni barras).
const rellenoAlfabeto = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_"

// newPool genera n caracteres aleatorios una vez por prueba. Cada evento toma
// un tramo desde un desplazamiento al azar: el relleno no se repite dentro del
// evento (no se comprime de más) y no cuesta generar aleatorios por evento.
func newPool(n int) []byte {
	pool := make([]byte, n)
	for i := range pool {
		pool[i] = rellenoAlfabeto[mrand.IntN(len(rellenoAlfabeto))]
	}
	return pool
}

const rellenoVacio = len(`,"relleno":""`)

// encodeEvent escribe el JSON del evento a mano: monto siempre con 2 decimales
// (centavos enteros) y sin reflexión. prueba_id es el id de la prueba que lo
// generó: permite verificar en PostgreSQL que llegaron todos. datos (ya
// compactado) va tal cual; con tamano > 0 se agrega "relleno" hasta que el
// evento ocupe exactamente tamano bytes (si el mínimo no lo supera).
func encodeEvent(id, pruebaID, tipo, cliente string, centavos int, enviadoNs int64,
	datos []byte, tamano int, pool []byte) []byte {
	b := make([]byte, 0, max(224+len(datos), tamano))
	b = append(b, `{"event_id":"`...)
	b = append(b, id...)
	b = append(b, `","prueba_id":"`...)
	b = append(b, pruebaID...)
	b = append(b, `","tipo":"`...)
	b = append(b, tipo...)
	b = append(b, `","cliente":"`...)
	b = append(b, cliente...)
	b = append(b, `","monto":`...)
	b = strconv.AppendInt(b, int64(centavos/100), 10)
	b = append(b, '.')
	if c := centavos % 100; c < 10 {
		b = append(b, '0', byte('0'+c))
	} else {
		b = strconv.AppendInt(b, int64(c), 10)
	}
	b = append(b, `,"enviado_ns":`...)
	b = strconv.AppendInt(b, enviadoNs, 10)
	if len(datos) > 0 {
		b = append(b, `,"datos":`...)
		b = append(b, datos...)
	}
	if need := tamano - len(b) - rellenoVacio - 1; need > 0 && len(pool) >= need {
		off := mrand.IntN(len(pool) - need + 1)
		b = append(b, `,"relleno":"`...)
		b = append(b, pool[off:off+need]...)
		b = append(b, '"')
	}
	b = append(b, '}')
	return b
}

// newUUID devuelve un UUID v4 con crypto/rand.
func newUUID() string {
	var u [16]byte
	if _, err := rand.Read(u[:]); err != nil {
		panic(err) // crypto/rand no falla en Linux
	}
	u[6] = (u[6] & 0x0f) | 0x40
	u[8] = (u[8] & 0x3f) | 0x80
	var out [36]byte
	hex.Encode(out[0:8], u[0:4])
	out[8] = '-'
	hex.Encode(out[9:13], u[4:6])
	out[13] = '-'
	hex.Encode(out[14:18], u[6:8])
	out[18] = '-'
	hex.Encode(out[19:23], u[8:10])
	out[23] = '-'
	hex.Encode(out[24:36], u[10:16])
	return string(out[:])
}
