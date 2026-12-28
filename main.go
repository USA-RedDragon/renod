package main

import (
	"context"
	"log/slog"
	"os"
	"runtime/debug"

	"github.com/USA-RedDragon/configulator/v2"
	cpflag "github.com/USA-RedDragon/configulator/v2/flags/pflag"
	"github.com/USA-RedDragon/renod/cmd"
	"github.com/USA-RedDragon/renod/internal/config"
	"github.com/USA-RedDragon/renod/internal/job/docker"
	"github.com/goccy/go-yaml"
)

// buildVersion returns the module version and commit that Go stamps into the binary.
func buildVersion() (string, string) {
	version, commit := "dev", "none"
	info, ok := debug.ReadBuildInfo()
	if !ok {
		return version, commit
	}
	if info.Main.Version != "" && info.Main.Version != "(devel)" {
		version = info.Main.Version
	}
	for _, setting := range info.Settings {
		if setting.Key == "vcs.revision" {
			commit = setting.Value
		}
	}
	return version, commit
}

func main() {
	rootCmd := cmd.NewCommand(buildVersion())

	c := configulator.New(config.ConfigSchema()).
		WithEnvironmentVariables(&configulator.EnvironmentVariableOptions{
			Separator: "_",
		}).
		WithFile(&configulator.FileOptions{
			Search: []string{"config.yaml"},
			Decoders: configulator.Decoders{
				".yaml": yaml.Unmarshal,
				".yml":  yaml.Unmarshal,
			},
		})
	cpflag.Bind(c, rootCmd.PersistentFlags(), config.ConfigPFlagHooks(), nil)

	rootCmd.SetContext(c.WithContext(context.Background()))

	if err := rootCmd.Execute(); err != nil {
		slog.Error("Encountered an error.", "error", err.Error())
		if len(os.Args) == 2 && os.Args[1] == docker.WorkerCommand {
			os.Exit(docker.WorkerExitCode(err))
		}
		os.Exit(1)
	}
}
