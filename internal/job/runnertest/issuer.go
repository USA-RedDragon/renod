// Package runnertest exercises the durable job contract against backend fixtures.
package runnertest

import (
	"context"
	"crypto/rand"
	"slices"
	"sync"
	"time"

	"github.com/USA-RedDragon/renovate-server/internal/vcs"
)

// Issuer supplies both the controller and the backend with the same authority.
type Issuer interface {
	vcs.Credentials
	vcs.CredentialCleanup
}

// Calls contains successful grants and attempted returns, including failures.
type Calls struct {
	Acquired, Released, Discarded []vcs.Credential
}

// Recorder issues opaque markers. Configure hooks between calls, not during them.
type Recorder struct {
	Lifetime  time.Duration
	OnAcquire func(context.Context, string) error
	OnRelease func(context.Context, vcs.Credential) error
	mu        sync.Mutex
	calls     Calls
}

func (r *Recorder) Acquire(ctx context.Context, repository string) (vcs.Credential, error) {
	if r.OnAcquire != nil {
		if err := r.OnAcquire(ctx, repository); err != nil {
			return vcs.Credential{}, err
		}
	}
	lifetime := r.Lifetime
	if lifetime == 0 {
		lifetime = time.Hour
	}
	token := vcs.Credential{Value: rand.Text(), ExpiresBy: time.Now().Add(lifetime).UTC().Format(time.RFC3339Nano)}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls.Acquired = append(r.calls.Acquired, token)
	return token, nil
}

func (r *Recorder) Release(ctx context.Context, token vcs.Credential) error {
	r.mu.Lock()
	r.calls.Released = append(r.calls.Released, token)
	r.mu.Unlock()
	if r.OnRelease != nil {
		return r.OnRelease(ctx, token)
	}
	return nil
}

func (r *Recorder) Discard(_ context.Context, token vcs.Credential) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.calls.Discarded = append(r.calls.Discarded, token)
}

func (r *Recorder) Calls() Calls {
	r.mu.Lock()
	defer r.mu.Unlock()
	return Calls{Acquired: slices.Clone(r.calls.Acquired), Released: slices.Clone(r.calls.Released), Discarded: slices.Clone(r.calls.Discarded)}
}
