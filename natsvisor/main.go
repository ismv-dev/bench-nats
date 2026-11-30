// Comando natsvisor: supervisor mínimo de nats-server para la falla
// "reinicio de NATS en operación".
//
// Es el PID 1 del contenedor de NATS. Arranca nats-server como hijo y expone
// una API de control (solo en la red interna, :8223):
//
//	POST /reiniciar?modo=kill|term&caida_s=N   202; 409 si ya hay un reinicio en curso
//	GET  /estado                               {"pid", "arranques", "inicio_ns", "reiniciando", ...}
//
// modo=kill mata el proceso de golpe (SIGKILL); JetStream recupera su estado
// desde el disco al volver. modo=term lo apaga en orden (SIGTERM). El servidor
// queda caído caida_s segundos antes de volver a arrancar.
//
// Si nats-server termina sin que se haya pedido (p. ej. OOM), natsvisor sale
// con el mismo código y la política de reinicio del contenedor actúa como
// antes. SIGTERM/SIGINT (podman stop) se reenvían al hijo.
package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/exec"
	"os/signal"
	"runtime/debug"
	"strconv"
	"sync"
	"syscall"
	"time"
)

// Límites de la API.
const (
	MaxCaida    = 60 // segundos
	termTimeout = 15 * time.Second
)

// Restart es un pedido de reinicio.
type Restart struct {
	Modo   string `json:"modo"`
	CaidaS int    `json:"caida_s"`
}

// Validate comprueba el pedido.
func (r Restart) Validate() error {
	if r.Modo != "kill" && r.Modo != "term" {
		return errors.New("modo debe ser kill (SIGKILL) o term (SIGTERM)")
	}
	if r.CaidaS < 0 || r.CaidaS > MaxCaida {
		return fmt.Errorf("caida_s debe estar entre 0 y %d", MaxCaida)
	}
	return nil
}

// Estado es lo que devuelve GET /estado.
type Estado struct {
	PID          int    `json:"pid"`
	Arranques    int    `json:"arranques"`
	InicioNs     int64  `json:"inicio_ns"`
	Reiniciando  bool   `json:"reiniciando"`
	CaidaHastaNs int64  `json:"caida_hasta_ns,omitempty"`
	Ultimo       string `json:"ultimo,omitempty"`
}

// Supervisor arranca y reinicia el proceso hijo.
type Supervisor struct {
	argv     []string
	restarts chan Restart

	mu  sync.Mutex
	est Estado
}

// New crea un supervisor para argv (argv[0] es el ejecutable).
func New(argv []string) *Supervisor {
	return &Supervisor{argv: argv, restarts: make(chan Restart, 1)}
}

// Estado devuelve una copia del estado.
func (s *Supervisor) Estado() Estado {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.est
}

// Request encola un reinicio. Devuelve false si ya hay uno en curso.
func (s *Supervisor) Request(r Restart) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.est.Reiniciando {
		return false
	}
	select {
	case s.restarts <- r:
		s.est.Reiniciando = true
		return true
	default:
		return false
	}
}

func (s *Supervisor) start() (*exec.Cmd, <-chan error, error) {
	cmd := exec.Command(s.argv[0], s.argv[1:]...)
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	if err := cmd.Start(); err != nil {
		return nil, nil, err
	}
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	s.mu.Lock()
	s.est.PID = cmd.Process.Pid
	s.est.Arranques++
	s.est.InicioNs = time.Now().UnixNano()
	s.est.CaidaHastaNs = 0
	s.mu.Unlock()
	log.Printf("natsvisor: %s arrancó (pid %d)", s.argv[0], cmd.Process.Pid)
	return cmd, done, nil
}

// exitCode traduce el resultado de Wait a un código de salida.
func exitCode(err error) int {
	if err == nil {
		return 0
	}
	var ee *exec.ExitError
	if errors.As(err, &ee) {
		if code := ee.ExitCode(); code >= 0 {
			return code
		}
		return 137 // terminado por una señal
	}
	return 1
}

// Run supervisa el hijo hasta que termine sin pedido previo o llegue una
// señal de stop. Devuelve el código de salida del proceso.
func (s *Supervisor) Run(stop <-chan os.Signal) int {
	cmd, done, err := s.start()
	if err != nil {
		log.Printf("natsvisor: no se pudo arrancar %s: %v", s.argv[0], err)
		return 1
	}
	for {
		select {
		case err := <-done:
			log.Printf("natsvisor: el proceso terminó sin pedido de reinicio (%v)", err)
			return exitCode(err)

		case sig := <-stop:
			log.Printf("natsvisor: %v, apagando nats-server", sig)
			_ = cmd.Process.Signal(syscall.SIGTERM)
			return exitCode(<-done)

		case r := <-s.restarts:
			sig := syscall.SIGKILL
			if r.Modo == "term" {
				sig = syscall.SIGTERM
			}
			log.Printf("natsvisor: reinicio pedido (modo %s, caída %d s)", r.Modo, r.CaidaS)
			_ = cmd.Process.Signal(sig)
			var werr error
			select {
			case werr = <-done:
			case <-time.After(termTimeout):
				_ = cmd.Process.Kill()
				werr = <-done
			}
			hasta := time.Now().Add(time.Duration(r.CaidaS) * time.Second)
			s.mu.Lock()
			s.est.PID = 0
			s.est.CaidaHastaNs = hasta.UnixNano()
			s.est.Ultimo = fmt.Sprintf("%s · caída %d s · salida %d", r.Modo, r.CaidaS, exitCode(werr))
			s.mu.Unlock()
			select {
			case <-time.After(time.Until(hasta)):
			case sig := <-stop:
				log.Printf("natsvisor: %v durante la caída, saliendo", sig)
				return 0
			}
			cmd, done, err = s.start()
			s.mu.Lock()
			s.est.Reiniciando = false
			s.mu.Unlock()
			if err != nil {
				log.Printf("natsvisor: no se pudo volver a arrancar: %v", err)
				return 1
			}
		}
	}
}

// Handler devuelve la API de control.
func (s *Supervisor) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /estado", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, s.Estado())
	})
	mux.HandleFunc("POST /reiniciar", func(w http.ResponseWriter, r *http.Request) {
		req := Restart{Modo: r.URL.Query().Get("modo"), CaidaS: 0}
		if v := r.URL.Query().Get("caida_s"); v != "" {
			n, err := strconv.Atoi(v)
			if err != nil {
				writeJSON(w, http.StatusBadRequest, map[string]string{"error": "caida_s debe ser un entero"})
				return
			}
			req.CaidaS = n
		}
		if err := req.Validate(); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
			return
		}
		if !s.Request(req) {
			writeJSON(w, http.StatusConflict, map[string]string{"error": "ya hay un reinicio de NATS en curso"})
			return
		}
		writeJSON(w, http.StatusAccepted, req)
	})
	return mux
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func main() {
	log.SetFlags(log.LstdFlags | log.Lmicroseconds)
	// Comparte el cgroup (64 MiB) con nats-server: que el supervisor no crezca.
	debug.SetMemoryLimit(8 << 20)
	argv := os.Args[1:]
	if len(argv) == 0 {
		argv = []string{"/nats-server", "-c", "/etc/nats/nats.conf"}
	}
	listen := os.Getenv("CONTROL_LISTEN")
	if listen == "" {
		listen = ":8223"
	}
	s := New(argv)
	srv := &http.Server{Addr: listen, Handler: s.Handler(), ReadHeaderTimeout: 5 * time.Second}
	go func() {
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Printf("natsvisor: API de control: %v", err)
		}
	}()
	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGTERM, syscall.SIGINT)
	os.Exit(s.Run(stop))
}
