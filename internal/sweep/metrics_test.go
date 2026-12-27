package sweep_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/USA-RedDragon/renovate-server/internal/filter"
	"github.com/USA-RedDragon/renovate-server/internal/metrics"
	"github.com/USA-RedDragon/renovate-server/internal/sweep"
	"github.com/USA-RedDragon/renovate-server/internal/vcs"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
)

func TestSweepDuration(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		reg := prometheus.NewRegistry()
		l := &lister{repos: []vcs.Repository{{FullName: repoA}}}
		s := sweep.New(l, filter.New([]string{"example-org/*"}, true), func(_ context.Context, _ string) error {
			time.Sleep(4 * time.Second)
			return errors.New("queue failure")
		}, metrics.New(reg))
		if err := s.Sweep(t.Context()); err == nil {
			t.Fatal("failing sweep succeeded")
		}
		families, err := reg.Gather()
		if err != nil {
			t.Fatal(err)
		}
		for _, family := range families {
			if family.GetName() == "renovate_server_sweep_duration_seconds" {
				duration := family.GetMetric()[0].GetHistogram()
				if duration.GetSampleCount() != 1 || duration.GetSampleSum() != 4 {
					t.Fatalf("failed sweep duration = %v, want one 4-second observation", duration)
				}
				return
			}
		}
		t.Fatal("missing sweep duration histogram")
	})
}

func TestLastSuccessfulSweep(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		reg := prometheus.NewRegistry()
		l := &lister{}
		s := sweep.New(l, filter.New(nil, true), nil, metrics.New(reg))
		if err := s.Sweep(t.Context()); err != nil {
			t.Fatal(err)
		}
		const name = "renovate_server_last_successful_sweep_timestamp_seconds"
		want := fmt.Sprintf("# HELP %[1]s Unix timestamp of this replica's last successful sweep, or zero before its first success.\n# TYPE %[1]s gauge\n%[1]s %d\n", name, time.Now().Unix())
		time.Sleep(time.Hour)
		l.err = errors.New("list failure")
		if err := s.Sweep(t.Context()); err == nil {
			t.Fatal("failing sweep succeeded")
		}
		if err := testutil.GatherAndCompare(reg, strings.NewReader(want), name); err != nil {
			t.Fatal(err)
		}
	})
}
