package server_test

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strconv"
	"syscall"
	"testing"
	"time"

	"github.com/USA-RedDragon/renovate-server/internal/server"
	"github.com/prometheus/client_golang/prometheus"
)

const loopback = "127.0.0.1"

func startServer(ctx context.Context, t *testing.T, webhook http.Handler, delay, timeout time.Duration) (string, <-chan error) {
	t.Helper()
	var lc net.ListenConfig
	listener, err := lc.Listen(ctx, "tcp", net.JoinHostPort(loopback, "0"))
	if err != nil {
		t.Fatal(err)
	}
	addr := listener.Addr().String()
	_, port, err := net.SplitHostPort(addr)
	if err != nil {
		t.Fatal(err)
	}
	if err := listener.Close(); err != nil {
		t.Fatal(err)
	}
	number, err := strconv.ParseUint(port, 10, 16)
	if err != nil {
		t.Fatal(err)
	}
	s := server.New(loopback, uint16(number), webhook, prometheus.NewRegistry(), func(context.Context) error { return nil })
	result := make(chan error, 1)
	go func() { result <- s.Run(ctx, delay, timeout) }()
	return addr, result
}

func connect(ctx context.Context, t *testing.T, addr string) net.Conn {
	t.Helper()
	var dialer net.Dialer
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		conn, err := dialer.DialContext(ctx, "tcp", addr)
		if err == nil {
			t.Cleanup(func() { _ = conn.Close() })
			return conn
		}
		if !errors.Is(err, syscall.ECONNREFUSED) {
			t.Fatal(err)
		}
		select {
		case <-ctx.Done():
			t.Fatalf("waiting to connect: %v", ctx.Err())
		case <-ticker.C:
		}
	}
}

func waitForListenerClose(ctx context.Context, t *testing.T, addr string) {
	t.Helper()
	var dialer net.Dialer
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		conn, err := dialer.DialContext(ctx, "tcp", addr)
		if errors.Is(err, syscall.ECONNREFUSED) {
			return
		}
		if err != nil && !errors.Is(err, syscall.ECONNRESET) {
			t.Fatal(err)
		}
		if conn != nil {
			_ = conn.Close()
		}
		select {
		case <-ctx.Done():
			t.Fatalf("waiting for listener to close: %v", ctx.Err())
		case <-ticker.C:
		}
	}
}

func beginWebhook(ctx context.Context, t *testing.T, addr string, entered <-chan struct{}) net.Conn {
	t.Helper()
	conn := connect(ctx, t, addr)
	if _, err := fmt.Fprintf(conn, "POST /webhook HTTP/1.1\r\nHost: %s\r\nContent-Length: 0\r\n\r\n", addr); err != nil {
		t.Fatal(err)
	}
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatalf("waiting for webhook to start: %v", ctx.Err())
	}
	return conn
}

func TestRunWithdrawsReadinessBeforeDraining(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	serveCtx, stop := context.WithCancel(ctx)
	defer stop()
	addr, result := startServer(serveCtx, t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusAccepted) }), 300*time.Millisecond, time.Second)
	conn := connect(ctx, t, addr)
	deadline, _ := ctx.Deadline()
	if err := conn.SetDeadline(deadline); err != nil {
		t.Fatal(err)
	}
	reader := bufio.NewReader(conn)
	probe := func() int {
		t.Helper()
		if _, err := fmt.Fprintf(conn, "GET /readyz HTTP/1.1\r\nHost: %s\r\n\r\n", addr); err != nil {
			t.Fatal(err)
		}
		resp, err := http.ReadResponse(reader, nil)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		if _, err := io.Copy(io.Discard, resp.Body); err != nil {
			t.Fatal(err)
		}
		return resp.StatusCode
	}
	if status := probe(); status != http.StatusOK {
		t.Fatalf("initial readiness = %d", status)
	}
	stop()
	for status := probe(); status != http.StatusServiceUnavailable; status = probe() {
		if status != http.StatusOK {
			t.Fatalf("draining readiness = %d", status)
		}
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+addr+"/webhook", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted || !resp.Close {
		t.Fatalf("drain response = %d, close = %t", resp.StatusCode, resp.Close)
	}
	if err := <-result; err != nil {
		t.Fatal(err)
	}
}

func TestRunDrainsInflightWebhook(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	serveCtx, stop := context.WithCancel(ctx)
	defer stop()
	entered := make(chan struct{})
	release := make(chan struct{})
	addr, result := startServer(serveCtx, t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(entered)
		select {
		case <-release:
			w.WriteHeader(http.StatusAccepted)
		case <-r.Context().Done():
		}
	}), 0, time.Second)
	conn := beginWebhook(ctx, t, addr, entered)
	stop()
	waitForListenerClose(ctx, t, addr)
	select {
	case err := <-result:
		t.Fatalf("Run returned before the active webhook finished: %v", err)
	default:
	}
	close(release)
	deadline, _ := ctx.Deadline()
	if err := conn.SetReadDeadline(deadline); err != nil {
		t.Fatal(err)
	}
	resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted {
		t.Errorf("webhook status = %d, want %d", resp.StatusCode, http.StatusAccepted)
	}
	select {
	case err := <-result:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatalf("waiting for Run to return: %v", ctx.Err())
	}
}

func TestRunClosesActiveConnectionOnShutdownTimeout(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	serveCtx, stop := context.WithCancel(ctx)
	defer stop()
	entered := make(chan struct{})
	exited := make(chan struct{})
	addr, result := startServer(serveCtx, t, http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		close(entered)
		<-r.Context().Done()
		close(exited)
	}), 0, 50*time.Millisecond)
	conn := beginWebhook(ctx, t, addr, entered)
	stop()
	select {
	case err := <-result:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("Run returned %v, want deadline exceeded", err)
		}
	case <-ctx.Done():
		t.Fatalf("waiting for shutdown timeout: %v", ctx.Err())
	}
	if err := conn.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	var b [1]byte
	if _, err := conn.Read(b[:]); !errors.Is(err, io.EOF) {
		t.Errorf("read after shutdown timeout: got %v, want EOF", err)
	}
	select {
	case <-exited:
	case <-ctx.Done():
		t.Fatalf("handler request context not canceled: %v", ctx.Err())
	}
}

func TestRunDropsIncompleteHeaders(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	serveCtx, stop := context.WithCancel(ctx)
	defer stop()
	addr, result := startServer(serveCtx, t, http.NotFoundHandler(), 0, time.Second)
	conn := connect(ctx, t, addr)
	if _, err := fmt.Fprint(conn, "GET /healthz HTTP/1.1\r\nHost: localhost\r\n"); err != nil {
		t.Fatal(err)
	}
	if err := conn.SetReadDeadline(time.Now().Add(4 * time.Second)); err != nil {
		t.Fatal(err)
	}
	var buf [1]byte
	if _, err := conn.Read(buf[:]); !errors.Is(err, io.EOF) {
		t.Errorf("read with incomplete headers: got %v, want EOF within four seconds", err)
	}
	if err := conn.Close(); err != nil {
		t.Fatal(err)
	}
	stop()
	select {
	case err := <-result:
		if err != nil {
			t.Error(err)
		}
	case <-ctx.Done():
		t.Errorf("waiting for Run to return: %v", ctx.Err())
	}
}
