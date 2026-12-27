package docker_test

import (
	"fmt"
	"net/http"
	"runtime"
	"testing"
)

func TestEngineImage(t *testing.T) {
	t.Parallel()
	const (
		repo   = "registry.example:5000/example-org/worker"
		pin    = "@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
		named  = repo + pin
		tagged = repo + ":full" + pin
	)
	for _, tc := range []struct {
		name, ref, id, digest, config, arch string
		ok                                  bool
	}{
		{"local", imageID, imageID, "", "{}", runtime.GOARCH, true},
		{"registry", named, imageID, named, "{}", runtime.GOARCH, true},
		{"tagged", tagged, imageID, named, "{}", runtime.GOARCH, true},
		{"wrong repo", named, imageID, "registry.example/example-org/other" + pin, "{}", runtime.GOARCH, false},
		{"wrong local", imageID, "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", "", "{}", runtime.GOARCH, false},
		{"invalid ID", named, "short", named, "{}", runtime.GOARCH, false},
		{"volumes", named, imageID, named, `{"Volumes":{"/work":{}}}`, runtime.GOARCH, false},
		{"missing config", named, imageID, named, nullResponse, runtime.GOARCH, false},
		{"wrong platform", named, imageID, named, "{}", "unknown", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			engine := wireEngine(t, func(w http.ResponseWriter, r *http.Request) {
				ref := tc.ref
				if ref == tagged {
					ref = named
				}
				if r.Method != http.MethodGet || r.URL.Path != "/v1.40/images/"+ref+"/json" {
					t.Errorf("unexpected %s %s", r.Method, r.RequestURI)
				}
				_, _ = fmt.Fprintf(w, `{"Id":%q,"RepoDigests":[%q],"Config":%s,"Os":"linux","Architecture":%q}`, tc.id, tc.digest, tc.config, tc.arch)
			})
			id, err := engine.Image(t.Context(), tc.ref)
			if (err == nil) != tc.ok || tc.ok && id != imageID {
				t.Errorf("image: %q %v", id, err)
			}
		})
	}
}

func TestEngineNeverPull(t *testing.T) {
	t.Parallel()
	engine := wireEngine(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/v1.40/images/"+imageID+"/json" {
			t.Errorf("unexpected %s %s", r.Method, r.RequestURI)
		}
		w.WriteHeader(http.StatusNotFound)
	})
	for _, ref := range []string{imageID, "registry.example/example-org/worker:latest", "../other", "sha256:abcdef"} {
		if _, err := engine.Image(t.Context(), ref); err == nil {
			t.Errorf("accepted %s", ref)
		}
	}
}
