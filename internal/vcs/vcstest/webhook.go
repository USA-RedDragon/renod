// Package vcstest checks webhook behavior shared by signed VCS providers.
package vcstest

import (
	"bytes"
	"errors"
	"net/http"
	"slices"
	"testing"

	"github.com/USA-RedDragon/renovate-server/internal/vcs"
)

// Request pairs a provider's headers with the exact bytes it signed.
type Request struct {
	Headers http.Header
	Body    []byte
}

// Fixture describes one repository. Providers supporting edits supply all three
// edits of the same issue or pull request, with only SelfEdit sent by the worker.
type Fixture struct {
	Decoder         vcs.Decoder
	SignatureHeader string
	Repository      string
	Push            Request
	Feature         Request
	BodyEdit        Request
	TitleEdit       Request
	SelfEdit        Request
}

// Run checks signature enforcement and repository selection for signed deliveries.
func Run(t *testing.T, f Fixture) {
	t.Helper()
	check := func(name string, req Request, want ...string) {
		t.Run(name, func(t *testing.T) {
			d := preflight(t, f.Decoder, req)
			body := bytes.Clone(req.Body)
			event, err := d.Decode(body)
			if err != nil || event == "" {
				t.Fatalf("Decode = %q, %v; want authenticated event", event, err)
			}
			clear(body)
			got, err := d.Repositories(t.Context())
			if err != nil || !slices.Equal(got, want) {
				t.Fatalf("Repositories = %q, %v; want %q", got, err, want)
			}
		})
	}
	check("default branch", f.Push, f.Repository)
	check("feature branch", f.Feature)
	if f.BodyEdit.Body != nil || f.TitleEdit.Body != nil || f.SelfEdit.Body != nil {
		check("body edit", f.BodyEdit, f.Repository)
		check("title edit", f.TitleEdit)
		check("self edit", f.SelfEdit)
	}
	t.Run("tampered body", func(t *testing.T) {
		d := preflight(t, f.Decoder, f.Push)
		event, err := d.Decode(append(bytes.Clone(f.Push.Body), '\n'))
		if event != "" || !errors.Is(err, vcs.ErrSignature) {
			t.Fatalf("Decode = %q, %v; want no event and ErrSignature", event, err)
		}
	})
	key := f.SignatureHeader
	for name, alter := range map[string]func(http.Header){
		"missing signature":   func(h http.Header) { h.Del(key) },
		"malformed signature": func(h http.Header) { h.Set(key, "invalid") },
		"duplicate signature": func(h http.Header) { h.Add(key, h.Get(key)) },
	} {
		t.Run(name, func(t *testing.T) {
			h := f.Push.Headers.Clone()
			alter(h)
			if _, ok := f.Decoder.Preflight(h); ok {
				t.Fatal("Preflight accepted invalid signature headers")
			}
		})
	}
}

func preflight(t *testing.T, decoder vcs.Decoder, req Request) vcs.Delivery {
	t.Helper()
	d, ok := decoder.Preflight(req.Headers.Clone())
	if !ok || d == nil {
		t.Fatal("Preflight rejected signed request")
	}
	return d
}
