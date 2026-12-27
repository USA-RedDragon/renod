// Package github is a client for the parts of the GitHub App API that
// renovate-server uses.
package github

import (
	"bytes"
	"context"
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
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/USA-RedDragon/renovate-server/internal/metrics"
	"github.com/USA-RedDragon/renovate-server/internal/vcs"
)

var (
	_ vcs.Decoder           = (*Webhook)(nil)
	_ vcs.Lister            = (*Client)(nil)
	_ vcs.Credentials       = (*Client)(nil)
	_ vcs.CredentialCleanup = (*Client)(nil)
)

const (
	maxErrorBody = 1 << 10
	// GitHub rejects a JWT that lasts longer than ten minutes. The issue time
	// is set back a minute to allow for clock drift.
	jwtLifetime = 9 * time.Minute
	jwtBackdate = time.Minute
)

var (
	// ErrInvalidKey is returned for a private key that is not an RSA key in PEM form.
	ErrInvalidKey = errors.New("the GitHub App private key is not an RSA key in PEM form")
)

// StatusError is an unexpected HTTP status from the API.
type StatusError struct {
	Method     string
	Path       string
	Status     int
	Body       string
	RetryAfter string
	limited    bool
}

func (e *StatusError) Error() string {
	return fmt.Sprintf("%s %s: status %d: %s", e.Method, e.Path, e.Status, e.Body)
}

func isRateLimited(err error) bool {
	var status *StatusError
	return errors.As(err, &status) && status.limited
}

// Repository is a repository as the API and webhook payloads describe it.
type Repository struct {
	ID            int64  `json:"id"`
	FullName      string `json:"full_name"`
	DefaultBranch string `json:"default_branch"`
	Archived      bool   `json:"archived"`
	Disabled      bool   `json:"disabled"`
	Fork          bool   `json:"fork"`
}

func (r Repository) metadata() vcs.Repository {
	return vcs.Repository{FullName: r.FullName, Archived: r.Archived, Disabled: r.Disabled, Fork: r.Fork}
}

// Client calls the API as a GitHub App.
type Client struct {
	endpoint         string
	appID            int64
	key              *rsa.PrivateKey
	http             apiClient
	installationHTTP apiClient
	botID            atomic.Int64
	botLookup        chan struct{}

	mints          chan struct{}
	mintWorkers    sync.WaitGroup
	draining       bool
	revokeMu       sync.Mutex
	pending        map[vcs.Credential]pendingRelease
	store          vcs.ReleaseStore
	storeGate      chan struct{}
	retryGate      chan struct{}
	retryCancel    context.CancelFunc
	retryAfter     vcs.Credential
	batch          chan struct{}
	writing        bool
	blocked        bool
	sharedCooldown revocationCooldown

	credentialCooldowns map[string]revocationCooldown
	cooldownSweepAt     time.Time
	metrics             *metrics.Metrics
}

// New returns a client for the App with the given ID and PEM private key.
func New(endpoint string, appID int64, privateKey string, client *http.Client) (*Client, error) {
	return NewWithMetrics(endpoint, appID, privateKey, client, nil)
}

// NewWithMetrics returns a client that records GitHub API and revocation metrics.
func NewWithMetrics(endpoint string, appID int64, privateKey string, client *http.Client, m *metrics.Metrics) (*Client, error) {
	key, err := parseKey(privateKey)
	if err != nil {
		return nil, err
	}
	clientCopy := *client
	clientCopy.CheckRedirect = func(req *http.Request, via []*http.Request) error {
		if !sameOrigin(req.URL, via[0].URL) {
			return http.ErrUseLastResponse
		}
		if client.CheckRedirect != nil {
			return client.CheckRedirect(req, via)
		}
		if len(via) >= 10 {
			return http.ErrUseLastResponse
		}
		return nil
	}
	installationHTTP := *client
	installationHTTP.CheckRedirect = func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}
	return &Client{
		endpoint:         strings.TrimRight(endpoint, "/"),
		appID:            appID,
		key:              key,
		http:             apiClient{Client: &clientCopy, metrics: m, scope: "app"},
		installationHTTP: apiClient{Client: &installationHTTP, metrics: m, scope: "installation"},
		botLookup:        make(chan struct{}, 1),
		mints:            make(chan struct{}, 16),
		pending:          make(map[vcs.Credential]pendingRelease),
		storeGate:        make(chan struct{}, 1),
		retryGate:        make(chan struct{}, 1),
		metrics:          m,
	}, nil
}

func sameOrigin(a, b *url.URL) bool {
	return a.Scheme == b.Scheme && strings.EqualFold(a.Host, b.Host)
}

func parseKey(text string) (*rsa.PrivateKey, error) {
	block, _ := pem.Decode([]byte(text))
	if block == nil {
		return nil, ErrInvalidKey
	}
	if key, err := x509.ParsePKCS1PrivateKey(block.Bytes); err == nil {
		return key, nil
	}
	parsed, err := x509.ParsePKCS8PrivateKey(block.Bytes)
	if err != nil {
		return nil, ErrInvalidKey
	}
	key, ok := parsed.(*rsa.PrivateKey)
	if !ok {
		return nil, ErrInvalidKey
	}
	return key, nil
}

func (c *Client) jwt() (string, error) {
	now := time.Now()
	claims, err := json.Marshal(map[string]any{
		"iat": now.Add(-jwtBackdate).Unix(),
		"exp": now.Add(jwtLifetime).Unix(),
		"iss": strconv.FormatInt(c.appID, 10),
	})
	if err != nil {
		return "", err
	}
	enc := base64.RawURLEncoding
	unsigned := enc.EncodeToString([]byte(`{"alg":"RS256","typ":"JWT"}`)) + "." + enc.EncodeToString(claims)
	sum := sha256.Sum256([]byte(unsigned))
	sig, err := rsa.SignPKCS1v15(rand.Reader, c.key, crypto.SHA256, sum[:])
	if err != nil {
		return "", fmt.Errorf("sign the App JWT: %w", err)
	}
	return unsigned + "." + enc.EncodeToString(sig), nil
}

func newRequest(ctx context.Context, method, target, token string, body io.Reader) (*http.Request, error) {
	req, err := http.NewRequestWithContext(ctx, method, target, body)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Accept", "application/vnd.github+json")
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("User-Agent", "renovate-server")
	req.Header.Set("X-GitHub-Api-Version", "2022-11-28")
	return req, nil
}

func do(ctx context.Context, client apiClient, method, target, token string, in, out any) (*http.Response, error) {
	var body io.Reader
	if in != nil {
		data, err := json.Marshal(in)
		if err != nil {
			return nil, err
		}
		body = bytes.NewReader(data)
	}
	req, err := newRequest(ctx, method, target, token, body)
	if err != nil {
		return nil, err
	}
	path := req.URL.RequestURI()
	resp, err := client.Do(req)
	if err != nil {
		client.observe(nil, false)
		return nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode < http.StatusOK || resp.StatusCode >= http.StatusMultipleChoices {
		text, _ := io.ReadAll(io.LimitReader(resp.Body, maxErrorBody))
		status := &StatusError{Method: method, Path: path, Status: resp.StatusCode, Body: string(text), RetryAfter: resp.Header.Get("Retry-After")}
		status.limited = responseRateLimited(resp, status.Body)
		client.observe(resp, status.limited)
		return nil, status
	}
	client.observe(resp, false)
	if err := json.NewDecoder(resp.Body).Decode(out); err != nil {
		return nil, fmt.Errorf("decode %s %s: %w", method, path, err)
	}
	return resp, nil
}

type tokenRequest struct {
	Repositories []string          `json:"repositories,omitempty"`
	Permissions  map[string]string `json:"permissions,omitempty"`
}

func (c *Client) installationToken(ctx context.Context, jwt string, id int64, in tokenRequest) (string, error) {
	select {
	case c.mints <- struct{}{}:
	case <-ctx.Done():
		return "", ctx.Err()
	}
	c.revokeMu.Lock()
	blocked := c.blocked || c.draining
	c.revokeMu.Unlock()
	if blocked {
		<-c.mints
		return "", errors.New("installation token issuance paused")
	}
	type result struct {
		token string
		err   error
	}
	// The unbuffered send transfers ownership. If the caller leaves, the
	// worker must still receive the POST response and release the token.
	ready := make(chan result)
	c.mintWorkers.Go(func() {
		defer func() { <-c.mints }()
		if ctx.Err() != nil {
			return
		}
		mint, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		token, err := c.mint(mint, jwt, id, in)
		cancel()
		select {
		case ready <- result{token, err}:
		case <-ctx.Done():
			if token != "" {
				c.DiscardToken(context.WithoutCancel(ctx), token)
			}
		}
	})
	select {
	case out := <-ready:
		return out.token, out.err
	case <-ctx.Done():
		return "", ctx.Err()
	}
}

func (c *Client) begin() bool {
	c.revokeMu.Lock()
	defer c.revokeMu.Unlock()
	if c.draining {
		return false
	}
	c.mintWorkers.Add(1)
	return true
}

// Drain stops admission, joins token users and late responses, then retries cleanup.
// The job controller must be stopped first, since it takes ownership after Acquire.
func (c *Client) Drain(ctx context.Context) {
	c.revokeMu.Lock()
	c.draining = true
	if c.retryCancel != nil {
		c.retryCancel()
	}
	c.revokeMu.Unlock()
	c.mintWorkers.Wait()
	c.revokeMu.Lock()
	pending := len(c.pending) != 0
	c.revokeMu.Unlock()
	if pending {
		c.retryRevocations(ctx, retryDrain)
	}
}

func (c *Client) mint(ctx context.Context, jwt string, id int64, in tokenRequest) (string, error) {
	var out struct {
		Token string `json:"token"`
	}
	path := fmt.Sprintf("/app/installations/%d/access_tokens", id)
	if _, err := do(ctx, c.http, http.MethodPost, c.endpoint+path, jwt, in, &out); err != nil {
		return "", err
	}
	return out.Token, nil
}

// RepositoryToken returns an installation token that can access only the
// repository with the given owner/name. GitHub expires it after an hour.
func (c *Client) RepositoryToken(ctx context.Context, fullName string) (string, error) {
	if !c.begin() {
		return "", context.Canceled
	}
	defer c.mintWorkers.Done()
	owner, name, _ := strings.Cut(fullName, "/")
	jwt, err := c.jwt()
	if err != nil {
		return "", err
	}
	var installation struct {
		ID int64 `json:"id"`
	}
	path := "/repos/" + url.PathEscape(owner) + "/" + url.PathEscape(name) + "/installation"
	if _, err := do(ctx, c.http, http.MethodGet, c.endpoint+path, jwt, nil, &installation); err != nil {
		var status *StatusError
		if errors.As(err, &status) && status.Status == http.StatusNotFound {
			return "", fmt.Errorf("%w: %s", vcs.ErrNotAccessible, fullName)
		}
		return "", err
	}
	return c.installationToken(ctx, jwt, installation.ID, tokenRequest{Repositories: []string{name}})
}
