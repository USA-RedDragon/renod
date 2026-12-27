// Package leader elects the replica that reconciles Jobs and runs sweeps.
package leader

import (
	"context"
	"log/slog"
	"os"
	"sync"
	"time"

	"github.com/USA-RedDragon/renovate-server/internal/metrics"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/uuid"
	coordination "k8s.io/client-go/kubernetes/typed/coordination/v1"
	"k8s.io/client-go/tools/leaderelection"
	"k8s.io/client-go/tools/leaderelection/resourcelock"
	"k8s.io/client-go/util/retry"
)

// Identity is stable across restarts of the sole server container in a Pod.
// Without a downward API Pod UID, each process must use a distinct identity.
func Identity(uid string) string {
	host, _ := os.Hostname()
	if uid == "" {
		uid = string(uuid.NewUUID())
	}
	return host + "_" + uid
}

// Run calls work for each term. Work must join its workers before returning.
func Run(ctx context.Context, client coordination.LeasesGetter, namespace, identity string, m *metrics.Metrics, work func(context.Context)) {
	lock := &resourcelock.LeaseLock{
		LeaseMeta:  metav1.ObjectMeta{Name: "renovate-server", Namespace: namespace},
		Client:     client,
		LockConfig: resourcelock.ResourceLockConfig{Identity: identity},
	}
	for ctx.Err() == nil {
		runTerm(ctx, lock, m, work)
		if ctx.Err() != nil {
			release(ctx, lock)
			return
		}
		slog.Warn("Lost leadership, rejoining election")
	}
}

type termLock struct {
	*resourcelock.LeaseLock
	started <-chan struct{}
	stop    context.CancelFunc
}

// After a pause, client-go normally keeps retrying until RenewDeadline even
// when it has already observed another holder. End this term on that read.
func (l termLock) Get(ctx context.Context) (*resourcelock.LeaderElectionRecord, []byte, error) {
	record, data, err := l.LeaseLock.Get(ctx)
	select {
	case <-l.started:
		if apierrors.IsNotFound(err) || err == nil && record.HolderIdentity != l.Identity() {
			l.stop()
			return nil, nil, context.Canceled
		}
	default:
	}
	return record, data, err
}

func runTerm(ctx context.Context, lock *resourcelock.LeaseLock, m *metrics.Metrics, work func(context.Context)) {
	// client-go starts the callback asynchronously and ReleaseOnCancel can
	// release even before its context is canceled. Join the work ourselves.
	term, cancel := context.WithCancel(ctx)
	defer cancel()
	started := make(chan struct{})
	stopped := make(chan struct{})
	var leadership sync.Mutex
	loseLease := func() {
		leadership.Lock()
		m.Leader.Set(0)
		cancel()
		leadership.Unlock()
	}
	go leaderelection.RunOrDie(term, leaderelection.LeaderElectionConfig{
		Lock:          termLock{LeaseLock: lock, started: started, stop: loseLease},
		LeaseDuration: 6 * time.Second,
		RenewDeadline: 4 * time.Second,
		RetryPeriod:   time.Second,
		Callbacks: leaderelection.LeaderCallbacks{
			OnStartedLeading: func(context.Context) { close(started) },
			OnStoppedLeading: func() { cancel(); close(stopped) },
		},
	})
	select {
	case <-started:
		leadership.Lock()
		active := term.Err() == nil
		if active {
			m.Leader.Set(1)
		}
		leadership.Unlock()
		if active {
			work(term)
			m.Leader.Set(0)
			m.Queued.Set(0)
			m.Running.Set(0)
			m.Repositories.Set(0)
			m.CredentialReleasesPending.Set(0)
			m.TransientCredentialReleasesPending.Set(0)
		}
		<-stopped
	case <-stopped:
	}
}

func release(ctx context.Context, lock *resourcelock.LeaseLock) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
	defer cancel()
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		record, _, err := lock.Get(ctx)
		if err != nil || record.HolderIdentity != lock.Identity() {
			return err
		}
		record.HolderIdentity = ""
		record.LeaseDurationSeconds = 1
		record.RenewTime = metav1.Now()
		return lock.Update(ctx, *record)
	})
	if err != nil {
		slog.Warn("Failed to release leader lease", "error", err)
	}
}
