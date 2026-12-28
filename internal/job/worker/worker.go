package worker

import _ "embed"

//go:generate go run ./internal/genmanifest

//go:embed renovate-worker.cjs
var script string

// RateLimitExitCode is reserved for failures classified by the wrapper.
const RateLimitExitCode = 75

// Wrap returns the Node invocation for a worker in the local supervisor's process group.
func Wrap(node string, command []string) []string {
	return append([]string{node, "--input-type=commonjs", "-e", script, "--", "--inherit-worker-group"}, command...)
}
