// Comando producer: API HTTP que lanza pruebas de publicación en JetStream y
// expone el estado de la cola del consumidor pg-writer.
package main

import (
	"context"
	"errors"
	"log"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"nats-poc/producer/internal/api"
	"nats-poc/producer/internal/natsctl"
	"nats-poc/producer/internal/natsx"
	"nats-poc/producer/internal/runner"
)

func env(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

// healthcheck consulta /healthz del propio proceso. La imagen es scratch (sin
// curl ni wget), así que el healthcheck del contenedor es `/producer -healthcheck`.
func healthcheck(listen string) int {
	host, port, err := net.SplitHostPort(listen)
	if err != nil {
		return 1
	}
	if host == "" || host == "0.0.0.0" || host == "::" {
		host = "127.0.0.1"
	}
	c := http.Client{Timeout: 2 * time.Second}
	res, err := c.Get("http://" + net.JoinHostPort(host, port) + "/healthz")
	if err != nil {
		return 1
	}
	res.Body.Close()
	if res.StatusCode != http.StatusOK {
		return 1
	}
	return 0
}

func main() {
	log.SetFlags(log.LstdFlags | log.Lmicroseconds)
	natsURL := env("NATS_URL", "nats://127.0.0.1:4222")
	listen := env("LISTEN", ":8091")
	if len(os.Args) > 1 && os.Args[1] == "-healthcheck" {
		os.Exit(healthcheck(listen))
	}
	if v := os.Getenv("CAUDAL_MAX_MIB"); v != "" {
		mib, err := strconv.Atoi(v)
		if err != nil || mib < 1 || mib > 1024 {
			log.Fatalf("CAUDAL_MAX_MIB debe ser un entero entre 1 y 1024: %q", v)
		}
		runner.MaxCaudal = mib << 20
	}
	log.Printf("caudal máximo de publicación: %d MiB/s", runner.MaxCaudal>>20)

	adapter, err := natsx.Connect(natsURL)
	if err != nil {
		log.Fatal(err)
	}
	defer adapter.Close()

	// El stream puede tardar si JetStream aún está recuperando su estado.
	for attempt := 1; ; attempt++ {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		err = adapter.EnsureStream(ctx)
		cancel()
		if err == nil {
			break
		}
		if attempt >= 20 {
			log.Fatalf("no se pudieron crear los streams: %v", err)
		}
		log.Printf("creando streams: %v (reintento %d)", err, attempt)
		time.Sleep(time.Second)
	}
	log.Printf("streams %s y %s listos", natsx.StreamName, natsx.DLQStream)

	manager := runner.NewManager(adapter)
	// Supervisor de nats-server (falla "reinicio de NATS"). Vacío = desactivado.
	var ctl api.NatsController
	if u := os.Getenv("NATS_CONTROL_URL"); u != "" {
		ctl = natsctl.New(u)
		log.Printf("control de NATS en %s", u)
	}
	srv := &http.Server{
		Addr:              listen,
		Handler:           api.NewHandlerWith(manager, adapter, ctl),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       60 * time.Second,
		MaxHeaderBytes:    16 << 10,
	}

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGTERM, syscall.SIGINT)
	go func() {
		<-stop
		log.Print("apagando")
		manager.Stop()
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(ctx)
	}()

	log.Printf("productor escuchando en %s (NATS %s)", listen, natsURL)
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Fatal(err)
	}
}
