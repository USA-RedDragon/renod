package docker_test

import (
	"fmt"
	"io"
	"net/http"
	"testing"

	"github.com/USA-RedDragon/renovate-server/internal/job/docker"
)

const (
	installationFilter = "example.installation=one"
	nullResponse       = "null"
)

func TestEngineList(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, body string
		ok         bool
	}{
		{"managed", `[{"Id":"` + containerID + `","Names":["/example-gate"],"Labels":{"example.installation":"one"}}]`, true},
		{"foreign", `[{"Id":"` + containerID + `","Labels":{"example.installation":"two"}}]`, false},
		{"invalid", `[{"Id":"../bad","Labels":{"example.installation":"one"}}]`, false},
		{"missing", nullResponse, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			engine := wireEngine(t, func(w http.ResponseWriter, r *http.Request) {
				q := r.URL.Query()
				if r.Method != http.MethodGet || r.URL.Path != containerPath+"json" || q.Get("all") != "1" || q.Get("filters") != `{"label":["example.installation=one"]}` {
					t.Errorf("unexpected list: %s", r.RequestURI)
				}
				_, _ = io.WriteString(w, tc.body)
			})
			var rows []docker.Summary
			rows, err := engine.List(t.Context(), installationFilter)
			if (err == nil) != tc.ok {
				t.Fatalf("list: %v", err)
			}
			if tc.ok && (len(rows) != 1 || rows[0].ID != containerID || len(rows[0].Names) != 1 || rows[0].Names[0] != "/"+containerName) {
				t.Error("incorrect inventory")
			}
			if _, err := engine.List(t.Context(), ""); err == nil {
				t.Error("allowed unfiltered list")
			}
		})
	}
}

func TestEngineNetwork(t *testing.T) {
	t.Parallel()
	const bridge = "bridge"
	const networkName = "example-egress"
	for _, tc := range []struct {
		name, driver, options string
		ok                    bool
	}{
		{networkName, bridge, "{}", true},
		{networkName, bridge, `{"com.docker.network.bridge.default_bridge":"true"}`, false},
		{networkName, "host", "{}", false},
		{networkName, "null", "{}", false},
		{"other", bridge, "{}", false},
	} {
		t.Run(tc.driver, func(t *testing.T) {
			t.Parallel()
			engine := wireEngine(t, func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/v1.40/networks/example-egress" || r.Method != http.MethodGet {
					t.Error("unexpected network request")
				}
				_, _ = fmt.Fprintf(w, `{"Name":%q,"Driver":%q,"Options":%s}`, tc.name, tc.driver, tc.options)
			})
			if err := engine.Network(t.Context(), networkName); (err == nil) != tc.ok {
				t.Errorf("network: %v", err)
			}
			for _, bad := range []string{bridge, "host", "default", "none", "../test"} {
				if err := engine.Network(t.Context(), bad); err == nil {
					t.Errorf("accepted %q", bad)
				}
			}
		})
	}
}
