// Package natsctl es el cliente HTTP de natsvisor, el supervisor de
// nats-server que permite reiniciarlo en operación. Implementa api.NatsController.
package natsctl

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// Client llama a la API de control de natsvisor (p. ej. http://nats:8223).
type Client struct {
	base string
	hc   *http.Client
}

// New crea un cliente para la URL base.
func New(base string) *Client {
	return &Client{base: strings.TrimRight(base, "/"), hc: &http.Client{Timeout: 3 * time.Second}}
}

// Estado devuelve GET /estado tal cual.
func (c *Client) Estado(ctx context.Context) (int, json.RawMessage, error) {
	return c.do(ctx, http.MethodGet, "/estado")
}

// Reiniciar pide un reinicio de nats-server.
func (c *Client) Reiniciar(ctx context.Context, modo string, caidaS int) (int, json.RawMessage, error) {
	q := url.Values{"modo": {modo}, "caida_s": {strconv.Itoa(caidaS)}}
	return c.do(ctx, http.MethodPost, "/reiniciar?"+q.Encode())
}

func (c *Client) do(ctx context.Context, method, path string) (int, json.RawMessage, error) {
	req, err := http.NewRequestWithContext(ctx, method, c.base+path, nil)
	if err != nil {
		return 0, nil, err
	}
	res, err := c.hc.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer res.Body.Close()
	body, err := io.ReadAll(io.LimitReader(res.Body, 16<<10))
	if err != nil {
		return 0, nil, err
	}
	if !json.Valid(body) {
		return 0, nil, fmt.Errorf("respuesta no JSON (%d)", res.StatusCode)
	}
	return res.StatusCode, body, nil
}
