// Package vcs defines the contracts and values shared by repository providers and their consumers.
package vcs

import (
	"context"
	"errors"
	"net/http"
	"time"
)

// ErrNotAccessible means a repository can no longer be run, not a temporary API failure.
var ErrNotAccessible = errors.New("repository is not accessible")

// ErrReleaseDeferred means a credential release was paused without contacting its issuer.
var ErrReleaseDeferred = errors.New("credential release deferred")

// Repository is the metadata needed to select a repository for a run.
type Repository struct {
	FullName string
	Archived bool
	Disabled bool
	Fork     bool
}

// Platform supplies the Renovate environment and default run deadline.
type Platform struct {
	Name, Endpoint string
	Deadline       time.Duration
}

// Credential is persisted verbatim and returned to its issuer for cleanup.
type Credential struct {
	Value, ExpiresBy string
}

// ReleaseStore keeps unused credentials until release succeeds or they expire.
// Updates must atomically merge additions and exact removals across writers,
// preserve unrelated entries, and return only after durable storage. Protect
// the contents as secrets (for example, a private file with mode 0600).
type ReleaseStore interface {
	PendingReleases(ctx context.Context) ([]Credential, error)
	UpdateReleases(ctx context.Context, add, remove []Credential) error
}

// Lister lists the repositories accessible to the provider. It may return some
// repositories together with an error.
type Lister interface {
	Repositories(ctx context.Context) ([]Repository, error)
}

// Credentials supplies an opaque credential for one run.
type Credentials interface {
	Acquire(ctx context.Context, repository string) (Credential, error)
}

// CredentialCleanup returns unused and finished credentials to their issuer.
type CredentialCleanup interface {
	Release(ctx context.Context, credential Credential) error
	Discard(ctx context.Context, credential Credential)
}

// Decoder checks delivery headers before the handler reserves a body slot.
type Decoder interface {
	Preflight(headers http.Header) (Delivery, bool)
}

// Delivery belongs to one request. Decode authenticates and parses the borrowed
// body without retaining it. Repositories may perform lookups after its release.
type Delivery interface {
	Decode(body []byte) (event string, err error)
	Repositories(ctx context.Context) ([]string, error)
}

// ErrSignature indicates an unauthenticated delivery; its event must not be counted.
var ErrSignature = errors.New("invalid signature")

// InvalidError is a public explanation of a malformed delivery.
type InvalidError string

func (e InvalidError) Error() string { return string(e) }

// UnavailableError is a public explanation of a temporary failure.
type UnavailableError string

func (e UnavailableError) Error() string { return string(e) }

// UpstreamError is a public explanation of a provider request failure.
type UpstreamError string

func (e UpstreamError) Error() string { return string(e) }

// RequestOutcome classifies HTTP attempts using the provider's own rate limit signal.
func RequestOutcome(resp *http.Response, limited bool) string {
	switch {
	case resp == nil:
		return "transport_error"
	case limited:
		return "rate_limited"
	case resp.StatusCode >= http.StatusInternalServerError:
		return "server_error"
	case resp.StatusCode >= http.StatusOK && resp.StatusCode < http.StatusMultipleChoices:
		return "success"
	}
	return "client_error"
}
