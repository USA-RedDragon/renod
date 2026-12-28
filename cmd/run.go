package cmd

import (
	"fmt"

	"github.com/USA-RedDragon/renovate-server/internal/metrics"
	"github.com/USA-RedDragon/renovate-server/internal/queue"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/spf13/cobra"
)

func newRunCommand() *cobra.Command {
	return &cobra.Command{
		Use:   "run owner/name...",
		Short: "Queue a run for each repository, which the running server then starts",
		Args:  cobra.MinimumNArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			cfg, err := loadConfig(cmd)
			if err != nil {
				return err
			}
			p, err := selectProvider(cmd.Context(), cfg, true, nil)
			if err != nil {
				return err
			}
			q, err := newQueue(cmd.Context(), cfg, p, metrics.New(prometheus.NewRegistry()))
			if err != nil {
				return err
			}
			for _, repository := range args {
				outcome, err := q.Enqueue(cmd.Context(), repository, queue.TriggerManual)
				if err != nil {
					return err
				}
				if _, err := fmt.Fprintf(cmd.OutOrStdout(), "%s: %s\n", repository, outcome); err != nil {
					return err
				}
			}
			return nil
		},
	}
}
