package docker

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"

	"github.com/USA-RedDragon/renovate-server/internal/job/host"
	"github.com/USA-RedDragon/renovate-server/internal/job/host/runner"
)

const (
	privateMode       = "private"
	installationLabel = "renovate-server.installation"
	runLabel          = "renovate-server.run"
	attemptLabel      = "renovate-server.attempt"
	repositoryLabel   = "renovate-server.repository"
	mountPath         = "/run/renovate-job"
	workerPath        = mountPath + "/worker"
	noPrivileges      = "no-new-privileges:true"
	tempPath          = "/tmp"
)

func (q *Runner) name(ticket runner.Ticket) string {
	return "renovate-" + q.store.ID() + "-" + ticket.Attempt
}
func (q *Runner) labels(ticket runner.Ticket) map[string]string {
	key, id, _ := strings.Cut(ticket.Name, ".")
	return map[string]string{installationLabel: q.store.ID(), runLabel: id, attemptLabel: ticket.Attempt, repositoryLabel: key}
}
func (q *Runner) source(ticket runner.Ticket) string {
	return filepath.Join(q.dir, ticket.Dir(), delivery)
}

func (q *Runner) request(ticket runner.Ticket, image string, s settings) CreateRequest {
	h := HostConfig{
		NetworkMode: s.Network, IpcMode: privateMode, ReadonlyRootfs: true, CapDrop: []string{"ALL"}, SecurityOpt: []string{noPrivileges},
		RestartPolicy: RestartPolicy{Name: "no"}, Memory: s.Memory, PidsLimit: s.Pids,
		LogConfig: LogConfig{Type: "json-file", Config: map[string]string{"max-size": "10m", "max-file": "2"}},
		Tmpfs:     map[string]string{tempPath: fmt.Sprintf("rw,nosuid,nodev,mode=1777,size=%d", s.Tmp)},
		Mounts:    []Mount{{Type: "bind", Source: q.source(ticket), Target: mountPath, ReadOnly: true}},
	}
	if s.CPU > 0 {
		h.CPUPeriod = 100000
		h.CPUQuota = s.CPU * 100
	}
	return CreateRequest{ContainerConfig: ContainerConfig{
		Image: image, User: "12021:0", WorkingDir: tempPath, StopSignal: "SIGTERM",
		Entrypoint: []string{workerPath}, Cmd: []string{WorkerCommand}, Labels: q.labels(ticket),
	}, HostConfig: h}
}

func (q *Runner) owned(ticket runner.Ticket, c Container) bool {
	if strings.TrimPrefix(c.Name, "/") != q.name(ticket) {
		return false
	}
	for key, value := range q.labels(ticket) {
		if value == "" || c.Config.Labels[key] != value {
			return false
		}
	}
	if len(c.Mounts) != 1 {
		return false
	}
	mount := c.Mounts[0]
	return mount.Type == "bind" && !mount.RW && mount.Source == q.source(ticket) && mount.Destination == mountPath
}

func hardened(c Container, want CreateRequest) bool {
	cfg, h := c.Config, c.HostConfig
	if c.Image != want.Image || cfg.User != want.User || !slices.Equal(cfg.Entrypoint, want.Entrypoint) || !slices.Equal(cfg.Cmd, want.Cmd) || len(cfg.Healthcheck.Test) != 0 && !slices.Equal(cfg.Healthcheck.Test, []string{"NONE"}) {
		return false
	}
	if h.Privileged || !h.ReadonlyRootfs || h.AutoRemove || h.Init || h.RestartPolicy.Name != "no" || len(h.CapAdd) > 0 || !permissions(h) {
		return false
	}
	networks := c.NetworkSettings.Networks
	_, connected := networks[want.HostConfig.NetworkMode]
	if len(networks) > 0 && (!connected || len(networks) != 1) {
		return false
	}
	if connected && h.NetworkMode == "bridge" {
		h.NetworkMode = want.HostConfig.NetworkMode
	}
	return privateNamespaces(h) && limits(h, want.HostConfig)
}

func permissions(h HostConfig) bool {
	if len(h.SecurityOpt) != 1 {
		return false
	}
	if h.SecurityOpt[0] == noPrivileges && slices.Contains(h.CapDrop, "ALL") {
		return true
	}
	// Rootless Podman expands ALL into its default capability set on inspect.
	if h.SecurityOpt[0] != "no-new-privileges" {
		return false
	}
	for _, capability := range strings.Fields("CHOWN DAC_OVERRIDE FOWNER FSETID KILL NET_BIND_SERVICE SETFCAP SETGID SETPCAP SETUID SYS_CHROOT") {
		if !slices.Contains(h.CapDrop, capability) {
			return false
		}
	}
	return true
}

func privateNamespaces(h HostConfig) bool {
	return (h.PidMode == "" || h.PidMode == privateMode) && h.IpcMode == privateMode && (h.UTSMode == "" || h.UTSMode == privateMode) && len(h.Devices) == 0 && len(h.PortBindings) == 0
}
func limits(h, w HostConfig) bool {
	if len(h.Tmpfs) == 1 && h.Tmpfs[tempPath] == w.Tmpfs[tempPath]+",rprivate,tmpcopyup" {
		h.Tmpfs = w.Tmpfs
	}
	return h.NetworkMode == w.NetworkMode && h.Memory == w.Memory && h.CPUPeriod == w.CPUPeriod && h.CPUQuota == w.CPUQuota && (w.PidsLimit == 0 || h.PidsLimit == w.PidsLimit) && maps.Equal(h.Tmpfs, w.Tmpfs)
}

func (q *Runner) launch(ctx context.Context, ticket runner.Ticket, _ *os.File) error {
	spec, err := ticket.Prepared(ctx, q.store)
	if err != nil {
		return err
	}
	var s settings
	if err := json.Unmarshal(spec.External, &s); err != nil {
		return err
	}
	if err := q.checkEngine(ctx); err != nil {
		return err
	}
	image, err := q.engine.Image(ctx, s.Image)
	if err != nil {
		return fmt.Errorf("inspect worker image: %w", err)
	}
	if err := q.engine.Network(ctx, s.Network); err != nil {
		return fmt.Errorf("inspect worker network: %w", err)
	}
	if err := q.prepare(ctx, ticket, s.Config); err != nil {
		return err
	}
	want := q.request(ticket, image, s)
	id, err := q.engine.Create(ctx, q.name(ticket), want)
	if err != nil {
		return fmt.Errorf("create worker: %w", err)
	}
	if err := q.startGate(ctx, ticket, id, want); err != nil {
		return err
	}
	if _, err := ticket.Claim(ctx, q.store); err != nil {
		return err
	}
	return q.grant(ctx, ticket)
}

func (q *Runner) startGate(ctx context.Context, ticket runner.Ticket, id string, want CreateRequest) error {
	c, err := q.engine.Inspect(ctx, id)
	if err != nil {
		return err
	}
	if !q.owned(ticket, c) || !hardened(c, want) || c.State.Status != "created" {
		return errors.New("unexpected container configuration before start")
	}
	if err := q.store.WithLock(ctx, func(root *os.Root) error { return host.Write(root, ticket.Dir()+"/container", []byte(id)) }); err != nil {
		return err
	}
	startErr := q.engine.Start(ctx, id)
	c, err = q.engine.Inspect(ctx, id)
	if err != nil || !q.owned(ticket, c) || !hardened(c, want) || !c.State.Running || c.State.Status != "running" {
		return errors.Join(errors.New("worker gate not running"), startErr, err)
	}
	return nil
}
