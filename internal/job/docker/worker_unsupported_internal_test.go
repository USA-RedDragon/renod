//go:build !linux

package docker

import "testing"

func TestWorkerUnsupported(t *testing.T) {
	t.Parallel()
	if Worker() == nil {
		t.Fatal("container worker requires Linux")
	}
}
