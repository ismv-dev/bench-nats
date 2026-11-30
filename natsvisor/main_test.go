package main

import (
	"net/http"
	"net/http/httptest"
	"os"
	"os/signal"
	"syscall"
	"testing"
	"time"
)

// TestHelperProcess hace de nats-server: espera una señal o sale con un código.
func TestHelperProcess(t *testing.T) {
	if os.Getenv("NATSVISOR_HELPER") != "1" {
		return
	}
	if code := os.Getenv("NATSVISOR_EXIT"); code != "" {
		os.Exit(3)
	}
	c := make(chan os.Signal, 1)
	signal.Notify(c, syscall.SIGTERM)
	select {
	case <-c:
		os.Exit(0)
	case <-time.After(30 * time.Second):
		os.Exit(2)
	}
}

func helper(t *testing.T, exit bool) *Supervisor {
	t.Helper()
	t.Setenv("NATSVISOR_HELPER", "1")
	if exit {
		t.Setenv("NATSVISOR_EXIT", "1")
	}
	return New([]string{os.Args[0], "-test.run=^TestHelperProcess$"})
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(10 * time.Millisecond)
	}
	t.Fatalf("tiempo agotado esperando %s", what)
}

func TestRestartKillAndTerm(t *testing.T) {
	s := helper(t, false)
	stop := make(chan os.Signal, 1)
	result := make(chan int, 1)
	go func() { result <- s.Run(stop) }()
	waitFor(t, "el primer arranque", func() bool { return s.Estado().PID > 0 })
	first := s.Estado().PID

	if !s.Request(Restart{Modo: "kill", CaidaS: 0}) {
		t.Fatal("Request rechazado")
	}
	waitFor(t, "el reinicio por kill", func() bool { e := s.Estado(); return e.Arranques == 2 && !e.Reiniciando })
	if s.Estado().PID == first {
		t.Fatal("el PID no cambió tras el reinicio")
	}

	if !s.Request(Restart{Modo: "term", CaidaS: 1}) {
		t.Fatal("Request rechazado")
	}
	if s.Request(Restart{Modo: "kill"}) {
		t.Fatal("un segundo reinicio en curso debería rechazarse")
	}
	t0 := time.Now()
	waitFor(t, "el reinicio por term", func() bool { e := s.Estado(); return e.Arranques == 3 && !e.Reiniciando })
	if d := time.Since(t0); d < 900*time.Millisecond {
		t.Fatalf("la caída de 1 s duró %v", d)
	}
	if e := s.Estado(); e.Ultimo == "" {
		t.Fatalf("estado sin descripción del último reinicio: %+v", e)
	}

	// Que el hijo recién arrancado alcance a instalar su manejador de SIGTERM
	// (si no, muere por la señal y sale con 137, como cualquier proceso).
	time.Sleep(300 * time.Millisecond)
	stop <- syscall.SIGTERM
	if code := <-result; code != 0 {
		t.Fatalf("código de salida tras SIGTERM = %d", code)
	}
}

func TestUnexpectedExitPropagatesCode(t *testing.T) {
	s := helper(t, true)
	if code := s.Run(make(chan os.Signal)); code != 3 {
		t.Fatalf("código = %d, quiero 3", code)
	}
}

func TestHandlerValidation(t *testing.T) {
	s := New([]string{"/no-existe"})
	h := s.Handler()
	for _, q := range []string{"modo=otro", "modo=kill&caida_s=61", "modo=kill&caida_s=x", ""} {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/reiniciar?"+q, nil))
		if rec.Code != http.StatusBadRequest {
			t.Errorf("%q: código = %d", q, rec.Code)
		}
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/reiniciar?modo=term&caida_s=5", nil))
	if rec.Code != http.StatusAccepted {
		t.Fatalf("válido: código = %d", rec.Code)
	}
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/reiniciar?modo=kill", nil))
	if rec.Code != http.StatusConflict {
		t.Fatalf("en curso: código = %d", rec.Code)
	}
	rec = httptest.NewRecorder()
	h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/estado", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("estado: código = %d", rec.Code)
	}
}
