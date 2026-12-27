//go:build !linux

package docker

import "errors"

// Worker is only supported in Linux containers.
func Worker() error {
	return errors.New("container worker requires Linux")
}
