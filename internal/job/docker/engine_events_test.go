package docker_test

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"
)

func TestEngineEvents(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Second)
	defer cancel()
	observed := make(chan struct{})
	engine := wireEngine(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/v1.40/events" || r.URL.Query().Get("filters") != `{"label":["example.installation=one"],"type":["container"]}` {
			t.Errorf("unexpected events request %s", r.RequestURI)
		}
		_, _ = io.WriteString(w, "{\"Action\":\"start\"}\n{\"Action\":\"die\"}\n")
		if err := http.NewResponseController(w).Flush(); err != nil {
			t.Error(err)
		}
		<-r.Context().Done()
		close(observed)
	})
	wakes := 0
	err := engine.Events(ctx, installationFilter, func() {
		wakes++
		if wakes == 3 {
			cancel()
		}
	})
	if wakes != 3 || !errors.Is(err, context.Canceled) {
		t.Fatalf("events: %d wakes, %v", wakes, err)
	}
	select {
	case <-observed:
	case <-time.After(time.Second):
		t.Fatal("stream still active")
	}
}

func TestEngineDisconnectedEvents(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, body string
		wakes      int
	}{
		{"eof", "{}\n", 2},
		{"malformed", "broken\n", 1},
		{"oversize", `{"key":"` + strings.Repeat("e", 1<<20) + `"}`, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			engine := wireEngine(t, func(w http.ResponseWriter, _ *http.Request) { _, _ = io.WriteString(w, tc.body) })
			wakes := 0
			if err := engine.Events(t.Context(), installationFilter, func() { wakes++ }); err == nil || wakes != tc.wakes {
				t.Errorf("stream: %v, %d wakes", err, wakes)
			}
		})
	}
}
