package docker

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestRootlessInspect(t *testing.T) {
	t.Parallel()
	s := settings{Network: "example-workers", Memory: 268435456, Tmp: 33554432, CPU: 500, Pids: 64}
	want := CreateRequest{ContainerConfig: ContainerConfig{User: "12021:0", Image: "sha256:" + strings.Repeat("a", 64)}, HostConfig: HostConfig{NetworkMode: s.Network, Memory: s.Memory, CPUPeriod: 100000, CPUQuota: 50000, PidsLimit: s.Pids, Tmpfs: map[string]string{tempPath: "rw,nosuid,nodev,mode=1777,size=33554432"}}}
	c := Container{Config: want.ContainerConfig, Image: want.Image, HostConfig: want.HostConfig}
	h := &c.HostConfig
	h.CapDrop = strings.Fields("CHOWN DAC_OVERRIDE FOWNER FSETID KILL NET_BIND_SERVICE SETFCAP SETGID SETPCAP SETUID SYS_CHROOT")
	h.IpcMode = privateMode
	h.ReadonlyRootfs = true
	h.RestartPolicy.Name = "no"
	h.SecurityOpt = []string{"no-new-privileges"}
	h.Tmpfs = map[string]string{tempPath: want.HostConfig.Tmpfs[tempPath] + ",rprivate,tmpcopyup"}
	h.NetworkMode = "bridge"
	c.NetworkSettings.Networks = map[string]json.RawMessage{s.Network: nil}
	if !hardened(c, want) {
		t.Fatal("rejected Podman expanded capabilities and mount flags")
	}
	c.NetworkSettings.Networks["other"] = nil
	if hardened(c, want) {
		t.Fatal("accepted extra network")
	}
	delete(c.NetworkSettings.Networks, "other")
	c.Config.Healthcheck.Test = []string{"CMD", "unexpected"}
	if hardened(c, want) {
		t.Fatal("accepted additional image subprocess")
	}
	c.Config.Healthcheck.Test = []string{"NONE"}
	if !hardened(c, want) {
		t.Fatal("explicitly disabled healthcheck rejected")
	}
	h.CapDrop = h.CapDrop[:1]
	if hardened(c, want) {
		t.Fatal("accepted partial capability drop")
	}
}
