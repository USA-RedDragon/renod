// Package queue decides which requests coalesce and which waiting runs may start.
package queue

import (
	"slices"
	"time"
)

// Trigger is the reason for a run.
type Trigger string

const (
	TriggerSchedule Trigger = "schedule"
	TriggerWebhook  Trigger = "webhook"
	TriggerManual   Trigger = "manual"
	TriggerRetry    Trigger = "retry"
)

// urgent runs start before scheduled ones, so that a checked box in the
// Dependency Dashboard does not wait for a whole sweep.
func (t Trigger) urgent() bool { return t != TriggerSchedule && t != TriggerRetry }

// Outcome is what a request does.
type Outcome string

const (
	// Queued means a new run was created.
	Queued Outcome = "queued"
	// AlreadyQueued means a run of the repository was waiting already.
	AlreadyQueued Outcome = "already queued"
	// AlreadyRunning means a scheduled run was skipped because one is active.
	AlreadyRunning Outcome = "already running"
	// Rerun requests one more run after the active one finishes.
	Rerun Outcome = "rerun after the current run"
)

// State describes an entry in the current snapshot.
type State int

const (
	Waiting State = iota
	Running
	Finished
)

// Entry contains only the facts relevant to queue decisions.
type Entry struct {
	Key          string
	Trigger      Trigger
	QueuedAt     time.Time
	State        State
	PendingRerun bool
}

// Decide considers one repository. The index identifies a waiting run to
// promote or a running one to rerun; -1 means no existing entry changes.
func Decide(entries []Entry, trigger Trigger) (Outcome, int) {
	running := -1
	for i, e := range entries {
		switch e.State {
		case Waiting:
			if trigger.urgent() && !e.Trigger.urgent() {
				return AlreadyQueued, i
			}
			return AlreadyQueued, -1
		case Running:
			running = i
		case Finished:
		}
	}
	if running < 0 {
		return Queued, -1
	}
	if !trigger.urgent() {
		return AlreadyRunning, -1
	}
	return Rerun, running
}

// Plan orders one snapshot. It is discarded after each pass.
type Plan struct {
	entries                 []Entry
	order                   []int
	blocked                 map[string]bool
	limit, waiting, running int
}

// NewPlan prioritizes urgent runs, breaking ties by age and then input order.
func NewPlan(entries []Entry, limit int) *Plan {
	p := &Plan{entries: entries, limit: limit, blocked: map[string]bool{}}
	for i, e := range entries {
		switch e.State {
		case Waiting:
			p.order = append(p.order, i)
		case Running:
			p.blocked[e.Key] = true
			p.running++
		case Finished:
			if e.PendingRerun {
				p.blocked[e.Key] = true
			}
		}
	}
	p.waiting = len(p.order)
	slices.SortStableFunc(p.order, func(i, j int) int {
		a, b := entries[i], entries[j]
		if a.Trigger.urgent() != b.Trigger.urgent() {
			if a.Trigger.urgent() {
				return -1
			}
			return 1
		}
		return a.QueuedAt.Compare(b.QueuedAt)
	})
	return p
}

// Next returns the next eligible index. Skipped or failed attempts consume no slot.
func (p *Plan) Next() (int, bool) {
	for p.running < p.limit && len(p.order) > 0 {
		i := p.order[0]
		p.order = p.order[1:]
		if !p.blocked[p.entries[i].Key] {
			return i, true
		}
	}
	return 0, false
}

// Started reserves the repository and one slot for a confirmed start.
func (p *Plan) Started(index int) {
	p.blocked[p.entries[index].Key] = true
	p.running++
	p.waiting--
}

// Dropped accounts for a request removed without starting.
func (p *Plan) Dropped() { p.waiting-- }

// Waiting counts all waiting entries, including blocked ones.
func (p *Plan) Waiting() int { return p.waiting }

// Running counts existing and newly started runs.
func (p *Plan) Running() int { return p.running }
