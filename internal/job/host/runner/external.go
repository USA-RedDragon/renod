package runner

import (
	"context"
	"os"

	"time"

	"github.com/USA-RedDragon/renovate-server/internal/job"
	"github.com/USA-RedDragon/renovate-server/internal/job/host"
	"github.com/USA-RedDragon/renovate-server/internal/queue"
)

// Attempt identifies the external execution to inspect, not authority to launch it.
func Attempt(run job.Run) (Ticket, time.Time, bool) {
	ref, ok := run.Reference.(reference)
	return ref.Ticket, ref.Deadline, ok && ref.Name == run.Name && ref.Attempt != ""
}

// Prepared returns the frozen launch settings without exposing the credential.
func (t Ticket) Prepared(ctx context.Context, store *host.Store) (Spec, error) {
	var spec Spec
	err := t.access(ctx, store, queue.Waiting, false, func(_ *os.Root, r *record) error { spec = r.Spec; return nil })
	return spec, err
}

// Deliver serializes local publication with completion and retirement. The callback
// must not perform network I/O or deliver twice when recovering a claimed attempt.
func (t Ticket) Deliver(ctx context.Context, store *host.Store, publish func(*os.Root, Execution) error) error {
	return t.access(ctx, store, queue.Running, false, func(root *os.Root, r *record) error {
		credential, err := t.readToken(root)
		if err != nil {
			return err
		}
		return publish(root, Execution{r.Spec, r.Repository, credential, r.Deadline})
	})
}
