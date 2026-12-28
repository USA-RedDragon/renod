package docker

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"time"

	"github.com/USA-RedDragon/renod/internal/job/host"
	"github.com/USA-RedDragon/renod/internal/job/host/runner"
)

const delivery = "scratch/delivery"

func copyFile(root *os.Root, name string, source io.Reader, mode os.FileMode) error {
	file, err := root.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return err
	}
	_, err = io.Copy(file, source)
	if err == nil {
		err = file.Chmod(mode)
	}
	return errors.Join(err, file.Sync(), file.Close())
}

func (q *Runner) prepare(ctx context.Context, t runner.Ticket, config []byte) error {
	var attempt *os.Root
	err := q.store.WithLock(ctx, func(root *os.Root) error {
		if err := host.Mkdir(root, t.Dir()+"/scratch"); err != nil {
			return err
		}
		var err error
		attempt, err = root.OpenRoot(t.Dir())
		return err
	})
	if err != nil {
		return err
	}
	defer attempt.Close()
	if err := attempt.Mkdir(delivery, 0700); err != nil {
		return err
	}
	if err := attempt.Chmod(delivery, 0755); err != nil {
		return err
	}
	binary, err := os.Open("/proc/self/exe")
	if err != nil {
		return err
	}
	defer binary.Close()
	if err := copyFile(attempt, delivery+"/worker", binary, 0555); err != nil {
		return err
	}
	if config != nil {
		return copyFile(attempt, delivery+"/config.js", bytes.NewReader(config), 0444)
	}
	return nil
}

func workerEnv(exec runner.Execution) (map[string]string, error) {
	env := map[string]string{
		"HOME": "/tmp/home", "TMPDIR": tempPath, "XDG_CACHE_HOME": "/tmp/cache", "RENOVATE_CACHE_DIR": "/tmp/cache", "RENOVATE_BASE_DIR": "/tmp/work",
		"RENOVATE_BINARY_SOURCE": "global", "LOG_FORMAT": "json", "RENOVATE_PLATFORM": exec.Platform.Name, "RENOVATE_ENDPOINT": exec.Platform.Endpoint, "RENOVATE_REPOSITORIES": exec.Repository,
	}
	for key, value := range exec.Env {
		switch key {
		case "LOG_LEVEL", "LOG_FORMAT", "RENOVATE_BINARY_SOURCE", "RENOVATE_DRY_RUN":
			env[key] = value
		default:
			return nil, errors.New("unexpected worker override")
		}
	}
	var s settings
	if err := json.Unmarshal(exec.External, &s); err != nil {
		return nil, err
	}
	if s.Config != nil {
		env["RENOVATE_CONFIG_FILE"] = mountPath + "/config.js"
	}
	return env, nil
}

// Only a claimed ticket can publish. A second leader can finish an interrupted
// rename, but a visible grant is never replaced during the attempt.
func (q *Runner) grant(ctx context.Context, t runner.Ticket) error {
	return t.Deliver(ctx, q.store, func(root *os.Root, exec runner.Execution) error {
		target := t.Dir() + "/" + delivery + "/grant"
		if _, err := root.Lstat(target); !errors.Is(err, os.ErrNotExist) {
			return err
		}
		if !time.Now().Before(exec.Deadline) {
			return context.DeadlineExceeded
		}
		env, err := workerEnv(exec)
		if err != nil {
			return err
		}
		data, err := json.Marshal(workerGrant{Token: exec.Credential.Value, Deadline: exec.Deadline, Command: exec.Command, Env: env, RetryOnRateLimit: exec.RetryOnRateLimit})
		if err != nil {
			return err
		}
		staged := t.Dir() + "/scratch/grant"
		if err := root.Remove(staged); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
		if err := copyFile(root, staged, bytes.NewReader(data), 0444); err != nil {
			return err
		}
		if err := root.Rename(staged, target); err != nil {
			return err
		}
		dir, err := root.Open(t.Dir() + "/" + delivery)
		if err != nil {
			return err
		}
		return errors.Join(dir.Sync(), dir.Close())
	})
}
