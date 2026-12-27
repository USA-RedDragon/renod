package docker_test

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/USA-RedDragon/renovate-server/internal/job/docker"
)

const (
	containerName = "example-gate"
	containerID   = "abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789"
	imageID       = "sha256:" + containerID
	containerPath = "/v1.40/containers/"
	createPath    = containerPath + "create"
	gatePath      = "/gate"
)

func TestEngineCreateInspect(t *testing.T) {
	t.Parallel()
	spec := docker.CreateRequest{
		ContainerConfig: docker.ContainerConfig{
			Image: imageID, User: "12021:0", WorkingDir: "/work",
			Entrypoint: []string{gatePath}, Cmd: []string{"run"},
			Labels:      map[string]string{"example": "one"},
			Healthcheck: docker.Healthcheck{Test: []string{"NONE"}}, StopSignal: "SIGTERM",
		},
		HostConfig: docker.HostConfig{
			NetworkMode: "isolated", ReadonlyRootfs: true, CapDrop: []string{"ALL"},
			SecurityOpt: []string{"no-new-privileges:true"}, RestartPolicy: docker.RestartPolicy{Name: "no"},
			Memory: 1 << 30, CPUQuota: 120000, CPUPeriod: 100000, PidsLimit: 256,
			Tmpfs:     map[string]string{"/work": "size=1m"},
			LogConfig: docker.LogConfig{Type: "local", Config: map[string]string{"max-size": "1m"}},
			Mounts:    []docker.Mount{{Type: "bind", Source: "/delivery", Target: gatePath, ReadOnly: true}},
		},
	}
	engine := wireEngine(t, func(w http.ResponseWriter, r *http.Request) {
		switch r.Method + " " + r.URL.Path {
		case "POST " + createPath:
			if r.URL.Query().Get("name") != containerName || r.Header.Get("Content-Type") != "application/json" {
				t.Error("invalid create request")
			}
			var data struct {
				User       string
				HostConfig map[string]any
			}
			if err := json.NewDecoder(r.Body).Decode(&data); err != nil {
				t.Error(err)
			}
			if data.User != spec.User || data.HostConfig["CpuPeriod"] != float64(100000) || data.HostConfig["CpuQuota"] != float64(120000) || data.HostConfig["ReadonlyRootfs"] != true || data.HostConfig["Privileged"] != false || data.HostConfig["AutoRemove"] != false {
				t.Error("incorrect create payload")
			}
			w.WriteHeader(http.StatusCreated)
			_, _ = fmt.Fprintf(w, `{"Id":%q,"Warnings":null}`, containerID)
		case "GET " + containerPath + containerName + "/json":
			_, _ = fmt.Fprintf(w, `{"Id":%q,"Name":"/example-gate","Image":%q,"State":{"Status":"exited","ExitCode":7,"OOMKilled":true,"FinishedAt":"2026-01-01T00:00:00Z"},"Config":{"User":"12021:0"},"HostConfig":{"CpuPeriod":100000},"Mounts":[{"Destination":"/gate"}]}`, containerID, imageID)
		default:
			t.Errorf("unexpected %s %s", r.Method, r.URL.Path)
		}
	})
	id, err := engine.Create(t.Context(), containerName, spec)
	if err != nil || id != containerID {
		t.Fatalf("create %q %v", id, err)
	}
	c, err := engine.Inspect(t.Context(), containerName)
	if err != nil || c.ID != id || c.Name != "/"+containerName || c.Image != imageID ||
		!c.State.OOMKilled || c.State.ExitCode != 7 || c.State.FinishedAt.IsZero() ||
		c.Config.User != spec.User || c.HostConfig.CPUPeriod != spec.HostConfig.CPUPeriod ||
		len(c.Mounts) != 1 || c.Mounts[0].Destination != gatePath {
		t.Fatalf("incorrect inspect result: %v", err)
	}
}

func TestEngineMutations(t *testing.T) {
	t.Parallel()
	const stop, remove = "stop", "remove"
	for _, tc := range []struct {
		action, method, route string
		code                  int
		ok                    bool
	}{
		{"start", http.MethodPost, "/start", http.StatusNoContent, true},
		{"start", http.MethodPost, "/start", http.StatusNotModified, true},
		{stop, http.MethodPost, "/stop?t=10", http.StatusNoContent, true},
		{stop, http.MethodPost, "/stop?t=10", http.StatusNotModified, true},
		{"kill", http.MethodPost, "/kill", http.StatusNoContent, true},
		{remove, http.MethodDelete, "?v=1", http.StatusNoContent, true},
		{remove, http.MethodDelete, "?v=1", http.StatusNotModified, false},
	} {
		t.Run(tc.action, func(t *testing.T) {
			t.Parallel()
			engine := wireEngine(t, func(w http.ResponseWriter, r *http.Request) {
				if r.Method != tc.method || r.RequestURI != containerPath+containerID+tc.route {
					t.Errorf("unexpected %s %s", r.Method, r.RequestURI)
				}
				w.WriteHeader(tc.code)
			})
			op := engine.Start
			switch tc.action {
			case stop:
				op = engine.Stop
			case "kill":
				op = engine.Kill
			case remove:
				op = engine.Remove
			}
			if err := op(t.Context(), containerName); err == nil {
				t.Error("mutated by name")
			}
			if err := op(t.Context(), containerID); (err == nil) != tc.ok {
				t.Errorf("unexpected mutation result: %v", err)
			}
		})
	}
}

func TestEngineCreateFailures(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		status int
		body   string
		target error
	}{
		{http.StatusCreated, `{"Id":"short"}`, nil},
		{http.StatusCreated, `{"Id":"` + containerID + `","Warnings":["marker"]}`, nil},
		{http.StatusNotFound, "marker", docker.ErrNotFound},
		{http.StatusConflict, "marker", docker.ErrConflict},
	} {
		t.Run(http.StatusText(tc.status), func(t *testing.T) {
			t.Parallel()
			engine := wireEngine(t, func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(tc.status)
				_, _ = io.WriteString(w, tc.body)
			})
			_, err := engine.Create(t.Context(), containerName, docker.CreateRequest{ContainerConfig: docker.ContainerConfig{Image: imageID}})
			if err == nil || strings.Contains(err.Error(), "marker") || tc.target != nil && !errors.Is(err, tc.target) {
				t.Fatalf("unexpected create error %v", err)
			}
		})
	}
}
