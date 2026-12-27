// Package server serves the webhook, health and metrics endpoints.
package server

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"strconv"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

const (
	readHeaderTimeout = 2 * time.Second
	readTimeout       = 30 * time.Second
	shutdownTimeout   = 10 * time.Second
)

// Server is the HTTP server.
type Server struct {
	http  *http.Server
	ready atomic.Bool
}

// New returns a server for the given address.
func New(bind string, port uint16, webhook http.Handler, gatherer prometheus.Gatherer) *Server {
	s := &Server{}
	mux := http.NewServeMux()
	mux.Handle("POST /webhook", webhook)
	mux.Handle("GET /metrics", promhttp.HandlerFor(gatherer, promhttp.HandlerOpts{}))
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusOK)
	})
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, _ *http.Request) {
		if !s.ready.Load() {
			http.Error(w, "the Kubernetes API has not answered yet", http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	})
	host := bind
	if len(host) > 1 && host[0] == '[' && host[len(host)-1] == ']' {
		host = host[1 : len(host)-1]
	}
	s.http = &http.Server{
		Addr:              net.JoinHostPort(host, strconv.Itoa(int(port))),
		Handler:           mux,
		ReadHeaderTimeout: readHeaderTimeout,
		ReadTimeout:       readTimeout,
	}
	return s
}

// SetReady makes the readiness endpoint succeed.
func (s *Server) SetReady() { s.ready.Store(true) }

// Handler returns the routes of the server.
func (s *Server) Handler() http.Handler { return s.http.Handler }

// Run serves until ctx ends, then waits for open requests.
func (s *Server) Run(ctx context.Context) error {
	var config net.ListenConfig
	listener, err := config.Listen(ctx, "tcp", s.http.Addr)
	if err != nil {
		return fmt.Errorf("listen: %w", err)
	}
	failed := make(chan error, 1)
	go func() { failed <- s.http.Serve(listener) }()
	select {
	case err := <-failed:
		return fmt.Errorf("serve: %w", err)
	case <-ctx.Done():
	}
	stop, cancel := context.WithTimeout(context.WithoutCancel(ctx), shutdownTimeout)
	defer cancel()
	if err := s.http.Shutdown(stop); err != nil {
		_ = s.http.Close()
		<-failed
		return fmt.Errorf("shut down: %w", err)
	}
	if err := <-failed; !errors.Is(err, http.ErrServerClosed) {
		return fmt.Errorf("serve: %w", err)
	}
	return nil
}
