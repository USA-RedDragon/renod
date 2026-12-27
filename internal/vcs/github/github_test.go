package github_test

import (
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/USA-RedDragon/renovate-server/internal/vcs"
	"github.com/USA-RedDragon/renovate-server/internal/vcs/github"
)

func newKey(t *testing.T) (*rsa.PrivateKey, string) {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	return key, string(pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(key)}))
}

func checkJWT(t *testing.T, key *rsa.PublicKey, r *http.Request) {
	t.Helper()
	parts := strings.Split(strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer "), ".")
	if len(parts) != 3 {
		t.Errorf("%s: not a JWT", r.URL.Path)
		return
	}
	sig, err := base64.RawURLEncoding.DecodeString(parts[2])
	if err != nil {
		t.Error(err)
	}
	sum := sha256.Sum256([]byte(parts[0] + "." + parts[1]))
	if err := rsa.VerifyPKCS1v15(key, crypto.SHA256, sum[:], sig); err != nil {
		t.Errorf("%s: %v", r.URL.Path, err)
	}
	data, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		t.Error(err)
	}
	var claims struct {
		Iat, Exp int64
		Iss      string
	}
	if err := json.Unmarshal(data, &claims); err != nil {
		t.Error(err)
	}
	now := time.Now().Unix()
	if claims.Iss != "42" || claims.Iat > now || claims.Exp <= now || claims.Exp-claims.Iat > 600 {
		t.Errorf("claims = %+v", claims)
	}
}

func TestRepositoryToken(t *testing.T) {
	t.Parallel()
	key, text := newKey(t)
	mux := http.NewServeMux()
	mux.HandleFunc("GET /repos/example-org/app/installation", func(w http.ResponseWriter, r *http.Request) {
		checkJWT(t, &key.PublicKey, r)
		fmt.Fprint(w, `{"id":7}`)
	})
	mux.HandleFunc("POST /app/installations/7/access_tokens", func(w http.ResponseWriter, r *http.Request) {
		checkJWT(t, &key.PublicKey, r)
		var in struct{ Repositories []string }
		if err := json.NewDecoder(r.Body).Decode(&in); err != nil {
			t.Error(err)
		}
		if len(in.Repositories) != 1 || in.Repositories[0] != "app" {
			t.Errorf("token scoped to %q", in.Repositories)
		}
		w.WriteHeader(http.StatusCreated)
		fmt.Fprint(w, `{"token":"ghs_example"}`)
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)

	c, err := github.New(srv.URL+"/", 42, text, srv.Client())
	if err != nil {
		t.Fatal(err)
	}
	token, err := c.RepositoryToken(t.Context(), "example-org/app")
	if err != nil || token != "ghs_example" {
		t.Errorf("token %q, err %v", token, err)
	}
	if _, err := c.RepositoryToken(t.Context(), "example-org/gone"); !errors.Is(err, vcs.ErrNotAccessible) {
		t.Errorf("got %v, want ErrNotAccessible", err)
	}
}

func TestRepositoryTokenRejectsRedirectToOtherOrigin(t *testing.T) {
	t.Parallel()
	_, text := newKey(t)
	destination := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		t.Error("unexpected request to a different origin")
		fmt.Fprint(w, `{"id":7}`)
	}))
	t.Cleanup(destination.Close)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, destination.URL, http.StatusMovedPermanently)
	}))
	t.Cleanup(srv.Close)
	c, err := github.New(srv.URL, 42, text, srv.Client())
	if err != nil {
		t.Fatal(err)
	}
	_, err = c.RepositoryToken(t.Context(), "example-org/alice")
	var status *github.StatusError
	if !errors.As(err, &status) || status.Status != http.StatusMovedPermanently {
		t.Errorf("got %v, want original redirect status", err)
	}
}

func TestNewRejectsBadKey(t *testing.T) {
	t.Parallel()
	if _, err := github.New("https://api.example.com", 1, "nope", http.DefaultClient); !errors.Is(err, github.ErrInvalidKey) {
		t.Errorf("got %v, want ErrInvalidKey", err)
	}
}
