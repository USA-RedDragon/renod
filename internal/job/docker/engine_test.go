package docker_test

import (
	"context"
	"errors"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/USA-RedDragon/renovate-server/internal/job/docker"
)

func wireEngine(t *testing.T, handler http.HandlerFunc) *docker.Engine {
	t.Helper()
	dir, err := os.MkdirTemp("", "wire-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := os.RemoveAll(dir); err != nil {
			t.Error(err)
		}
	})
	socket := filepath.Join(dir, "api")
	var lc net.ListenConfig
	listener, err := lc.Listen(t.Context(), "unix", socket)
	if err != nil {
		t.Fatal(err)
	}
	srv := &http.Server{Handler: handler, ReadHeaderTimeout: time.Second}
	done := make(chan error, 1)
	go func() { done <- srv.Serve(listener) }()
	t.Cleanup(func() {
		if err := srv.Close(); err != nil {
			t.Error(err)
		}
		if err := <-done; !errors.Is(err, http.ErrServerClosed) {
			t.Error(err)
		}
	})
	engine, err := docker.NewEngine(socket)
	if err != nil {
		t.Fatal(err)
	}
	return engine
}

const (
	versionPath = "/version"
	pingPath    = "/v1.40/_ping"
	infoPath    = "/v1.40/info"
	supported   = `{"ApiVersion":"1.56","MinAPIVersion":"1.40"}`
	daemonID    = `{"ID":"example-engine"}`
)

func TestEngineCheck(t *testing.T) {
	t.Parallel()
	for _, socket := range []string{"", "relative", "tcp://localhost:1234", "unix:///run/docker.sock"} {
		if _, err := docker.NewEngine(socket); err == nil {
			t.Errorf("accepted %s", socket)
		}
	}
	for _, tc := range []struct {
		name, version, ping, info string
		valid                     bool
	}{
		{"compatible", supported, "OK", daemonID, true},
		{"podman", `{"ApiVersion":"1.40"}`, "OK\n", daemonID, true},
		{"old", `{"ApiVersion":"1.39"}`, "OK", daemonID, false},
		{"new", `{"ApiVersion":"1.56","MinAPIVersion":"1.44"}`, "OK", daemonID, false},
		{"invalid", `{"ApiVersion":"1.40x"}`, "OK", daemonID, false},
		{"ping", supported, "no", daemonID, false},
		{"missing identity", supported, "OK", `{}`, false},
		{"oversize", supported, "OK", daemonID + strings.Repeat(" ", 5<<20), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			paths := map[string]string{versionPath: tc.version, pingPath: tc.ping, infoPath: tc.info}
			engine := wireEngine(t, func(w http.ResponseWriter, r *http.Request) {
				value, ok := paths[r.URL.Path]
				if !ok || r.Method != http.MethodGet {
					t.Errorf("unexpected %s %s", r.Method, r.URL.Path)
				}
				_, _ = io.WriteString(w, value)
			})
			id, err := engine.Check(t.Context())
			if (err == nil) != tc.valid || tc.valid && id != "example-engine" {
				t.Fatalf("Check: %q %v", id, err)
			}
		})
	}
}

func TestEngineNoRedirect(t *testing.T) {
	t.Parallel()
	engine := wireEngine(t, func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != versionPath && r.URL.Path != infoPath {
			t.Error("followed redirect")
		}
		http.Redirect(w, r, "/redirect", http.StatusFound)
	})
	if _, err := engine.Check(t.Context()); err == nil {
		t.Error("accepted redirect")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := engine.Check(ctx); err == nil {
		t.Error("ignored cancellation")
	}
}
func TestPodmanStoreIdentity(t *testing.T) {
	t.Parallel()
	check := func(id, root string) string {
		engine := wireEngine(t, func(w http.ResponseWriter, r *http.Request) {
			values := map[string]string{versionPath: `{"ApiVersion":"1.44","Components":[{"Name":"Podman Engine"}]}`, pingPath: "OK", infoPath: `{"ID":"` + id + `","DockerRootDir":"` + root + `","Driver":"vfs","Name":"example-host","Rootless":true}`}
			_, _ = io.WriteString(w, values[r.URL.Path])
		})
		key, err := engine.Check(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		return key
	}
	first := check("one", "/store")
	if first == "" || first != check("two", "/store") || first == check("one", "/other") {
		t.Fatal("Podman generates a random compatibility ID on every request; bind to its persistent store")
	}
}
func TestProbeOverlapsSlowEngineQueries(t *testing.T) {
	t.Parallel()
	ready := make(chan struct{})
	engine := wireEngine(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case versionPath:
			select {
			case <-ready:
			case <-r.Context().Done():
				return
			}
			_, _ = io.WriteString(w, supported)
		case infoPath:
			close(ready)
			_, _ = io.WriteString(w, daemonID)
		case pingPath:
			_, _ = io.WriteString(w, "OK")
		}
	})
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if _, err := engine.Check(ctx); err != nil {
		t.Fatal(err)
	}
}
