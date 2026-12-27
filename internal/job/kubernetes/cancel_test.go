package kubernetes_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/USA-RedDragon/renovate-server/internal/queue"
	"k8s.io/apimachinery/pkg/runtime"
	clienttesting "k8s.io/client-go/testing"
)

func TestCancelBeforeStorage(t *testing.T) {
	t.Parallel()
	e := newEnv(t, 1)
	const repo = "example-org/app"
	e.enqueue(repo, queue.TriggerManual, queue.Queued)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	runs, err := e.runner.List(ctx)
	if err != nil || len(runs) != 1 {
		t.Fatal("expected one queued run")
	}
	token, err := e.tokens.Acquire(ctx, repo)
	if err != nil {
		t.Fatal(err)
	}
	cancel()
	if _, _, err := e.runner.Start(ctx, runs[0], token); !errors.Is(err, context.Canceled) {
		t.Fatal("started a canceled run")
	}
	if len(e.tokens.revoked) != 1 || e.tokens.revoked[0] != token.Value {
		t.Fatal("lost the unclaimed credential")
	}
	for _, a := range e.client.Actions() {
		if a.Matches("create", "secrets") {
			t.Fatal("stored a discarded credential")
		}
	}
}

func TestCancelBlockedEnqueue(t *testing.T) {
	t.Parallel()
	e := newEnv(t, 1)
	entered, release := make(chan struct{}), make(chan struct{})
	e.client.PrependReactor("list", "jobs", func(clienttesting.Action) (bool, runtime.Object, error) {
		select {
		case <-entered:
		default:
			close(entered)
			<-release
		}
		return false, nil, nil
	})
	first := make(chan error, 1)
	go func() { _, err := e.queue.Enqueue(t.Context(), "test/first", queue.TriggerManual); first <- err }()
	<-entered
	ctx, cancel := context.WithCancel(t.Context())
	second := make(chan error, 1)
	cancel()
	go func() { _, err := e.queue.Enqueue(ctx, "test/canceled", queue.TriggerWebhook); second <- err }()
	select {
	case err := <-second:
		if !errors.Is(err, context.Canceled) {
			t.Errorf("got %v, want context.Canceled", err)
		}
	case <-time.After(time.Second):
		close(release)
		<-second
		<-first
		t.Fatal("canceled enqueue still waiting for the first request")
	}
	close(release)
	if err := <-first; err != nil {
		t.Fatal(err)
	}
	if len(e.jobs("test/canceled")) != 0 {
		t.Error("created a job after cancellation")
	}
}
