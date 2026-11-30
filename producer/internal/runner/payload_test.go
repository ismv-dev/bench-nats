package runner

import (
	"encoding/json"
	"strings"
	"testing"
)

func decodeEvent(t *testing.T, data []byte) map[string]any {
	t.Helper()
	var ev map[string]any
	if err := json.Unmarshal(data, &ev); err != nil {
		t.Fatalf("JSON inválido (%d bytes): %v", len(data), err)
	}
	return ev
}

func TestPayloadSizeIsExact(t *testing.T) {
	for _, size := range []int{300, 1024, 4096, MaxTamano} {
		f := newFake()
		s := runToEnd(t, NewManager(f), Params{Eventos: 20, TamanoBytes: size})
		calls := f.snapshot()
		for _, c := range calls {
			if len(c.data) != size {
				t.Fatalf("tamano_bytes=%d: evento de %d bytes", size, len(c.data))
			}
			ev := decodeEvent(t, c.data)
			if r, _ := ev["relleno"].(string); r == "" || strings.ContainsAny(r, `"\`) {
				t.Fatalf("tamano_bytes=%d: relleno inválido", size)
			}
		}
		if calls[0].data[len(calls[0].data)-60] == calls[1].data[len(calls[1].data)-60] &&
			string(calls[0].data[len(calls[0].data)-50:]) == string(calls[1].data[len(calls[1].data)-50:]) {
			t.Fatalf("tamano_bytes=%d: el relleno se repite entre eventos", size)
		}
		if s.BytesPublicados != int64(20*size) || s.TamanoMedio != float64(size) {
			t.Fatalf("resumen: bytes=%d medio=%v", s.BytesPublicados, s.TamanoMedio)
		}
	}
}

func TestPayloadBelowMinimumHasNoPadding(t *testing.T) {
	f := newFake()
	runToEnd(t, NewManager(f), Params{Eventos: 10, TamanoBytes: 50})
	for _, c := range f.snapshot() {
		if _, ok := decodeEvent(t, c.data)["relleno"]; ok || len(c.data) < 180 {
			t.Fatalf("no debería tener relleno: %s", c.data)
		}
	}
}

func TestDatosTravelCompacted(t *testing.T) {
	f := newFake()
	p := Params{Eventos: 5, TamanoBytes: 2000, Datos: json.RawMessage(` { "origen" : "erp", "lineas": [1, 2.5, {"sku": "ñ-01"}] } `)}
	runToEnd(t, NewManager(f), p)
	for _, c := range f.snapshot() {
		if !strings.Contains(string(c.data), `"datos":{"origen":"erp","lineas":[1,2.5,{"sku":"ñ-01"}]}`) {
			t.Fatalf("datos no viajan compactados: %s", c.data[:200])
		}
		if len(c.data) != 2000 {
			t.Fatalf("con datos, %d bytes", len(c.data))
		}
		if _, ok := decodeEvent(t, c.data)["datos"].(map[string]any); !ok {
			t.Fatal("datos no es un objeto")
		}
	}
}

func TestValidateCustomPayload(t *testing.T) {
	bad := []Params{
		{Eventos: 1, TamanoBytes: -1},
		{Eventos: 1, TamanoBytes: MaxTamano + 1},
		{Eventos: 1, Datos: json.RawMessage(`[1,2]`)},
		{Eventos: 1, Datos: json.RawMessage(`"texto"`)},
		{Eventos: 1, Datos: json.RawMessage(`{"a":`)},
		{Eventos: 1, Datos: json.RawMessage(`{"a":"x\u0000y"}`)},
		{Eventos: 1, Datos: json.RawMessage(`{"a":1e400}`)},
		{Eventos: 1, Datos: json.RawMessage(`{"a":"` + strings.Repeat("x", MaxDatos) + `"}`)},
	}
	for _, p := range bad {
		if p.Validate() == nil {
			t.Errorf("debería fallar: tamano=%d datos=%.40s", p.TamanoBytes, p.Datos)
		}
	}
	good := []Params{
		{Eventos: 1, TamanoBytes: MaxTamano},
		{Eventos: 1, Datos: json.RawMessage(`null`)},
		{Eventos: 1, Datos: json.RawMessage(`{}`)},
		{Eventos: 1, Datos: json.RawMessage(`{"texto":"barra \\u0000 literal"}`)},
	}
	for _, p := range good {
		if err := p.Validate(); err != nil {
			t.Errorf("no debería fallar (%s): %v", p.Datos, err)
		}
	}
}

func TestTotalsCountBytes(t *testing.T) {
	m := NewManager(newFake())
	runToEnd(t, m, Params{Eventos: 10, TamanoBytes: 1000})
	if got := m.Totals().BytesPublicados; got != 10_000 {
		t.Fatalf("BytesPublicados = %d", got)
	}
}

func TestLimitRate(t *testing.T) {
	cases := map[int]int{190: 0, 419: 0, 1000: 4194, 16384: 256, MaxCaudal * 2: 1}
	for size, want := range cases {
		if got := limitRate(size); got != want {
			t.Errorf("limitRate(%d) = %d, quiero %d", size, got, want)
		}
	}
}

func TestBigEventsAreThrottledToMaxCaudal(t *testing.T) {
	f := newFake()
	s := runToEnd(t, NewManager(f), Params{Eventos: 200, TamanoBytes: MaxTamano}) // "sin pausa"
	if s.TasaMaxima != MaxCaudal/MaxTamano {
		t.Fatalf("TasaMaxima = %d", s.TasaMaxima)
	}
	if bps := s.TasaReal * s.TamanoMedio; bps > float64(MaxCaudal)*1.1 {
		t.Fatalf("caudal %.0f B/s supera MaxCaudal", bps)
	}
	small := runToEnd(t, NewManager(newFake()), Params{Eventos: 50})
	if small.TasaMaxima != 0 {
		t.Fatalf("eventos mínimos no deberían limitarse: %d", small.TasaMaxima)
	}
}
