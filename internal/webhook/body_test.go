package webhook_test

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/USA-RedDragon/renovate-server/internal/filter"
	"github.com/USA-RedDragon/renovate-server/internal/metrics"
	"github.com/USA-RedDragon/renovate-server/internal/webhook"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

const (
	deliveryLimit = 25 << 20
	bodyPush      = `{"ref":"refs/heads/main",` + repo + `}`
)

func bodyHandler(m *metrics.Metrics) *webhook.Handler {
	return webhook.New(secret, filter.New([]string{ownerGlob}, true), func(context.Context, string) error { return nil }, m, nil, webhook.Options{})
}

func TestRejectBeforeRead(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name, sig string
		length    int64
		want      int
	}{
		{"missing", "", 1, http.StatusUnauthorized},
		{"short", "sha256=ab", 1, http.StatusUnauthorized},
		{"not hex", "sha256=" + strings.Repeat("z", 64), 1, http.StatusUnauthorized},
		{"wrong prefix", "sha512=" + strings.Repeat("a", 64), 1, http.StatusUnauthorized},
		{"oversized", sign(secret, bodyPush), deliveryLimit + 1, http.StatusRequestEntityTooLarge},
		{"oversized unsigned", "", deliveryLimit + 1, http.StatusRequestEntityTooLarge},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			m := metrics.New(prometheus.NewRegistry())
			r := signedRequest(t.Context(), push, bodyPush)
			r.Header.Del(signatureHeader)
			if tc.sig != "" {
				r.Header.Set(signatureHeader, tc.sig)
			}
			r.ContentLength = tc.length
			r.Body = io.NopCloser(readFunc(func([]byte) (int, error) { t.Error("unexpected read"); return 0, io.EOF }))
			w := httptest.NewRecorder()
			bodyHandler(m).ServeHTTP(w, r)
			if w.Code != tc.want {
				t.Errorf("status %d, want %d", w.Code, tc.want)
			}
			if got := testutil.ToFloat64(m.SignatureFailures); (got == 1) != (tc.want == http.StatusUnauthorized) || testutil.CollectAndCount(m.Deliveries) != 0 {
				t.Errorf("signature failures %v or unexpected delivery", got)
			}
		})
	}
}
