// Package cmd holds the commands of renovate-server.
package cmd

import (
	"fmt"
	"log/slog"
	"os"

	"github.com/USA-RedDragon/configulator/v2"
	"github.com/USA-RedDragon/renovate-server/internal/config"
	"github.com/lmittmann/tint"
	"github.com/spf13/cobra"
)

// NewCommand returns the root command.
func NewCommand(version, commit string) *cobra.Command {
	cmd := &cobra.Command{
		Use:     "renovate-server",
		Short:   "Run Renovate in Kubernetes Jobs for the repositories of a GitHub App",
		Version: fmt.Sprintf("%s - %s", version, commit),
		Annotations: map[string]string{
			"version": version,
			"commit":  commit,
		},
		Args:              cobra.NoArgs,
		RunE:              runRoot,
		SilenceErrors:     true,
		SilenceUsage:      true,
		DisableAutoGenTag: true,
	}
	return cmd
}

func loadConfig(cmd *cobra.Command) (*config.Config, error) {
	c, err := configulator.FromContext[config.Config](cmd.Context())
	if err != nil {
		return nil, fmt.Errorf("failed to get config from context: %w", err)
	}
	cfg, err := c.Load()
	if err != nil {
		return nil, fmt.Errorf("failed to load config: %w", err)
	}
	setupLogger(cfg.LogLevel)
	return cfg, nil
}

func setupLogger(level config.LogLevel) {
	var l slog.Level
	switch level {
	case config.LogLevelDebug:
		l = slog.LevelDebug
	case config.LogLevelInfo:
		l = slog.LevelInfo
	case config.LogLevelWarn:
		l = slog.LevelWarn
	case config.LogLevelError:
		l = slog.LevelError
	}
	slog.SetDefault(slog.New(tint.NewTextHandler(os.Stderr, &tint.Options{Level: l})))
}

func runRoot(cmd *cobra.Command, _ []string) error {
	if _, err := loadConfig(cmd); err != nil {
		return err
	}
	slog.Info("renovate-server", "version", cmd.Annotations["version"], "commit", cmd.Annotations["commit"])
	return nil
}
