// Package gitlab implements a GitLab repository provider with a shared worker token.
package gitlab

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"path"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/USA-RedDragon/renovate-server/internal/vcs"
)

const (
	apiSuffix          = "/api/v4"
	requestTimeout     = 4 * time.Second
	maxRequests        = 8
	maxResponseSize    = 8 << 20
	defaultCooldown    = 30 * time.Second
	maxCooldown        = 5 * time.Minute
	errRateLimited     = vcs.UnavailableError("GitLab API is rate limited")
	errInvalidResponse = vcs.UpstreamError("invalid GitLab API response")

	// ErrWorkerAuth indicates that GitLab refused the configured token for its user API.
	ErrWorkerAuth = vcs.UpstreamError("GitLab rejected gitlab.token (check the token and its api scope)")
)

// Options configures one GitLab instance and one worker identity.
type Options struct {
	Endpoint     string
	Token        string
	CAFile       string
	ExcludeForks bool
}

// Client uses the worker token for discovery, identity and access checks.
type Client struct {
	endpoint     string
	token        string
	excludeForks bool
	http         *http.Client
	requests     chan struct{}
	identity     chan struct{}
	botID        atomic.Int64
	blocked      atomic.Int64
}

type statusError struct{ code int }

func (e statusError) Error() string { return fmt.Sprintf("GitLab API returned HTTP %d", e.code) }

// Endpoint validates and normalizes an HTTPS GitLab API v4 root for Renovate.
func Endpoint(raw string) (string, error) {
	u, err := url.Parse(raw)
	if err != nil || u.Scheme != "https" || u.Hostname() == "" || u.User != nil || u.Opaque != "" ||
		u.RawQuery != "" || u.ForceQuery || strings.Contains(raw, "#") || u.RawPath != "" || strings.Contains(raw, "%") {
		return "", errors.New("GitLab endpoint must be an HTTPS API v4 URL without credentials, query or fragment")
	}
	p := strings.TrimSuffix(u.Path, "/")
	if !strings.HasSuffix(p, apiSuffix) || p != path.Clean(p) {
		return "", errors.New("GitLab endpoint must end in /api/v4/")
	}
	u.Path = p + "/"
	return u.String(), nil
}

// New creates a client; it makes no network requests.
func New(opts Options) (*Client, error) {
	endpoint, err := Endpoint(opts.Endpoint)
	if err != nil {
		return nil, err
	}
	if !opaqueToken(opts.Token) {
		return nil, errors.New("invalid GitLab worker token")
	}
	var pool *x509.CertPool
	if opts.CAFile != "" {
		pool, err = roots(opts.CAFile)
		if err != nil {
			return nil, err
		}
	}
	transport := &http.Transport{
		Proxy:                  http.ProxyFromEnvironment,
		DialContext:            (&net.Dialer{Timeout: requestTimeout, KeepAlive: 30 * time.Second}).DialContext,
		TLSClientConfig:        &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS12},
		TLSHandshakeTimeout:    requestTimeout,
		IdleConnTimeout:        60 * time.Second,
		MaxIdleConnsPerHost:    maxRequests,
		MaxConnsPerHost:        maxRequests,
		MaxResponseHeaderBytes: 32 << 10,
		ForceAttemptHTTP2:      true,
	}
	return &Client{
		endpoint: endpoint, token: opts.Token, excludeForks: opts.ExcludeForks,
		requests: make(chan struct{}, maxRequests), identity: make(chan struct{}, 1),
		http: &http.Client{
			Transport: transport, Timeout: requestTimeout,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
	}, nil
}

func roots(file string) (*x509.CertPool, error) {
	data, err := os.ReadFile(file)
	if err != nil {
		return nil, errors.New("cannot read GitLab CA file")
	}
	pool, err := x509.SystemCertPool()
	if err != nil {
		return nil, errors.New("cannot load system trust for GitLab")
	}
	for rest := strings.TrimSpace(string(data)); ; {
		if !strings.HasPrefix(rest, "-----BEGIN CERTIFICATE-----") {
			return nil, errors.New("invalid GitLab CA certificate bundle")
		}
		block, after := pem.Decode([]byte(rest))
		if block == nil || block.Type != "CERTIFICATE" || len(block.Headers) != 0 {
			return nil, errors.New("invalid GitLab CA certificate bundle")
		}
		cert, err := x509.ParseCertificate(block.Bytes)
		if err != nil {
			return nil, errors.New("invalid GitLab CA certificate bundle")
		}
		pool.AddCert(cert)
		rest = strings.TrimSpace(string(after))
		if rest == "" {
			return pool, nil
		}
	}
}

func opaqueToken(value string) bool {
	if len(value) == 0 || len(value) > 1024 {
		return false
	}
	for i := range len(value) {
		if value[i] <= ' ' || value[i] > '~' || value[i] == ',' {
			return false
		}
	}
	return true
}

func (c *Client) get(ctx context.Context, resource string, out any) (http.Header, error) {
	return c.request(ctx, http.MethodGet, c.endpoint+resource, http.NoBody, out)
}

func (c *Client) request(ctx context.Context, method, target string, body io.Reader, out any) (http.Header, error) {
	ctx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if time.Now().UnixNano() < c.blocked.Load() {
		return nil, errRateLimited
	}
	select {
	case c.requests <- struct{}{}:
		defer func() { <-c.requests }()
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	if time.Now().UnixNano() < c.blocked.Load() {
		return nil, errRateLimited
	}
	req, err := http.NewRequestWithContext(ctx, method, target, body)
	if err != nil {
		return nil, vcs.UpstreamError("cannot construct GitLab API request")
	}
	req.Header.Set("Accept", "application/json")
	if method == http.MethodPost {
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer "+c.token)
	} else {
		req.Header.Set("Private-Token", c.token)
	}
	return c.do(ctx, req, out)
}

func (c *Client) do(ctx context.Context, req *http.Request, out any) (http.Header, error) {
	resp, err := c.http.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, vcs.UpstreamError("GitLab API request failed")
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusTooManyRequests || (resp.StatusCode == http.StatusForbidden && isQuotaResponse(resp.Header)) {
		c.cooldown(resp.Header)
		return nil, errRateLimited
	}
	if resp.StatusCode != http.StatusOK {
		return nil, statusError{resp.StatusCode}
	}
	return resp.Header, decodeResponse(resp.Body, out)
}

func decodeResponse(body io.Reader, out any) error {
	limited := &io.LimitedReader{R: body, N: maxResponseSize + 1}
	decoder := json.NewDecoder(limited)
	if err := decoder.Decode(out); err != nil {
		return errInvalidResponse
	}
	if decoder.Decode(new(json.RawMessage)) != io.EOF || limited.N <= 0 {
		return errInvalidResponse
	}
	return nil
}

func isQuotaResponse(h http.Header) bool {
	return h.Get("Retry-After") != "" || (h.Get("RateLimit-Remaining") == "0" && h.Get("RateLimit-Reset") != "")
}

func (c *Client) cooldown(h http.Header) {
	now := time.Now()
	delay := defaultCooldown
	retry := h.Get("Retry-After")
	if seconds, err := strconv.ParseInt(retry, 10, 64); err == nil && seconds > 0 {
		delay = time.Duration(min(seconds, int64(maxCooldown/time.Second))) * time.Second
	} else if until, err := http.ParseTime(retry); err == nil && until.After(now) {
		delay = until.Sub(now)
	}
	if seconds, err := strconv.ParseInt(h.Get("RateLimit-Reset"), 10, 64); err == nil && seconds > now.Unix() {
		until := time.Unix(seconds, 0)
		delay = max(delay, until.Sub(now))
	}
	next := now.Add(min(delay, maxCooldown)).UnixNano()
	for previous := c.blocked.Load(); previous < next; previous = c.blocked.Load() {
		if c.blocked.CompareAndSwap(previous, next) {
			return
		}
	}
}

// Principal resolves and caches the authenticated worker's immutable user ID.
func (c *Client) Principal(ctx context.Context) (int64, error) {
	if id := c.botID.Load(); id > 0 {
		return id, nil
	}
	select {
	case c.identity <- struct{}{}:
		defer func() { <-c.identity }()
	case <-ctx.Done():
		return 0, ctx.Err()
	}
	if id := c.botID.Load(); id > 0 {
		return id, nil
	}
	var user struct {
		ID int64 `json:"id"`
	}
	if _, err := c.get(ctx, "user", &user); err != nil {
		var status statusError
		if errors.As(err, &status) && (status.code == http.StatusUnauthorized || status.code == http.StatusForbidden) {
			return 0, fmt.Errorf("%w: %w", ErrWorkerAuth, err)
		}
		return 0, err
	}
	if user.ID <= 0 {
		return 0, errInvalidResponse
	}
	c.botID.Store(user.ID)
	return user.ID, nil
}
