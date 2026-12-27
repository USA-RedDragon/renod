package queue_test

import (
	"slices"
	"testing"
	"time"

	"github.com/USA-RedDragon/renovate-server/internal/queue"
)

func TestDecide(t *testing.T) {
	t.Parallel()
	waiting := queue.Entry{State: queue.Waiting, Trigger: queue.TriggerSchedule}
	urgent := queue.Entry{State: queue.Waiting, Trigger: queue.TriggerWebhook}
	running := queue.Entry{State: queue.Running}
	finished := queue.Entry{State: queue.Finished}
	for _, tc := range []struct {
		name    string
		entries []queue.Entry
		trigger queue.Trigger
		want    queue.Outcome
		update  int
	}{
		{"empty", nil, queue.TriggerSchedule, queue.Queued, -1},
		{"history", []queue.Entry{finished}, queue.TriggerManual, queue.Queued, -1},
		{"duplicate", []queue.Entry{waiting}, queue.TriggerSchedule, queue.AlreadyQueued, -1},
		{"promote", []queue.Entry{finished, waiting}, queue.TriggerManual, queue.AlreadyQueued, 1},
		{"preserve urgent", []queue.Entry{urgent}, queue.TriggerManual, queue.AlreadyQueued, -1},
		{"no demotion", []queue.Entry{urgent}, queue.TriggerSchedule, queue.AlreadyQueued, -1},
		{"already running", []queue.Entry{running}, queue.TriggerSchedule, queue.AlreadyRunning, -1},
		{"rerun", []queue.Entry{running}, queue.TriggerWebhook, queue.Rerun, 0},
		{"coalesce", []queue.Entry{running, waiting}, queue.TriggerWebhook, queue.AlreadyQueued, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			got, index := queue.Decide(tc.entries, tc.trigger)
			if got != tc.want || index != tc.update {
				t.Errorf("decision = %q, %d; want %q, %d", got, index, tc.want, tc.update)
			}
		})
	}
}

func TestPlan(t *testing.T) {
	t.Parallel()
	entries := []queue.Entry{
		{Key: "a", State: queue.Waiting, Trigger: queue.TriggerSchedule, QueuedAt: time.Unix(1, 0)},
		{Key: "b", State: queue.Waiting, Trigger: queue.TriggerManual, QueuedAt: time.Unix(3, 0)},
		{Key: "c", State: queue.Waiting, Trigger: queue.TriggerWebhook, QueuedAt: time.Unix(2, 0)},
		{Key: "d", State: queue.Waiting, Trigger: queue.TriggerWebhook, QueuedAt: time.Unix(2, 0)},
		{Key: "busy", State: queue.Running},
		{Key: "busy", State: queue.Waiting},
		{Key: "blocked", State: queue.Finished, PendingRerun: true},
		{Key: "blocked", State: queue.Waiting},
		{Key: "a", State: queue.Waiting, Trigger: queue.TriggerSchedule, QueuedAt: time.Unix(2, 0)},
	}
	for _, tc := range []struct {
		name  string
		limit int
		skip  int
		want  []int
	}{
		{"no capacity", 1, -1, nil},
		{"oldest urgent", 2, -1, []int{2}},
		{"stable ties", 3, -1, []int{2, 3}},
		{"failed start frees slot", 3, 2, []int{2, 3, 1}},
		{"one per repository", 10, -1, []int{2, 3, 1, 0}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			p := queue.NewPlan(entries, tc.limit)
			if p.Waiting() != 7 || p.Running() != 1 {
				t.Fatal("wrong initial counts")
			}
			var got []int
			for i, ok := p.Next(); ok; i, ok = p.Next() {
				got = append(got, i)
				if i != tc.skip {
					p.Started(i)
				}
			}
			if !slices.Equal(got, tc.want) {
				t.Errorf("got %v, want %v", got, tc.want)
			}
			if p.Running() > tc.limit || p.Waiting()+p.Running() != 8 {
				t.Fatal("wrong final counts")
			}
		})
	}
}
