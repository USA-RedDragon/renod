package config

import (
	"errors"
	"math"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
)

// Docker configures the Linux container runner.
type Docker struct {
	Socket    string `name:"socket" default:"/var/run/docker.sock" description:"Absolute path to the local Docker Engine Unix socket"`
	Image     string `name:"image" description:"Preloaded worker image: registry/path@sha256:digest or full local sha256:ID. Never pulled"`
	Network   string `name:"network" description:"Name of a precreated, dedicated worker network"`
	Memory    string `name:"memory" default:"12Gi" description:"Container memory limit in whole Mi or Gi"`
	TmpSize   string `name:"tmp-size" default:"2Gi" description:"Worker tmpfs limit in whole Mi or Gi, below the memory limit"`
	CPUMillis int64  `name:"cpu-millis" default:"0" description:"CPU quota in thousandths of a core (0 sets no quota)"`
	PidsLimit int64  `name:"pids-limit" default:"0" description:"Process limit (0 uses the engine default)"`
}

const (
	registryLabel = `[a-zA-Z0-9](?:[a-zA-Z0-9-]*[a-zA-Z0-9])?`
	registry      = registryLabel + `(?:\.` + registryLabel + `)*(?::[0-9]+)?`
	component     = `[a-z0-9]+(?:(?:[._]|__|-+)[a-z0-9]+)*`
	repository    = component + `(?:/` + component + `)*(?::[\w][\w.-]{0,127})?`
)

var (
	imagePattern   = regexp.MustCompile(`^(?:` + registry + `/` + repository + `@)?sha256:[a-f0-9]{64}$`)
	networkPattern = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_.-]*$`)
)

// ValidDockerImage accepts local image IDs and digest pins with an explicit registry.
func ValidDockerImage(ref string) bool {
	host, _, named := strings.Cut(ref, "/")
	if named && host != "localhost" && !strings.ContainsAny(host, ".:") {
		return false
	}
	return imagePattern.MatchString(ref)
}

func (d Docker) validate() error {
	if !ValidDockerImage(d.Image) {
		return errors.New("jobs.docker.image requires a qualified sha256 digest pin or full local sha256 image ID")
	}
	if !filepath.IsAbs(d.Socket) || filepath.Clean(d.Socket) != d.Socket || hasNUL(d.Socket) || d.Socket == "/" {
		return errors.New("jobs.docker.socket must be a clean absolute Unix socket path")
	}
	switch strings.ToLower(d.Network) {
	case "host", "bridge", "default", "none":
		return errors.New("jobs.docker.network must be a dedicated worker network")
	}
	if !networkPattern.MatchString(d.Network) {
		return errors.New("jobs.docker.network requires a valid network name")
	}
	return d.validateLimits()
}

func (d Docker) validateLimits() error {
	memory, tmp := d.MemoryBytes(), d.TmpBytes()
	if tmp == 0 || tmp >= memory {
		return errors.New("jobs.docker.memory and jobs.docker.tmp-size must be positive whole Mi or Gi with tmp-size below memory")
	}
	if d.CPUMillis < 0 || d.CPUMillis > math.MaxInt64/1_000_000 || d.PidsLimit < 0 {
		return errors.New("invalid jobs.docker.cpu-millis or jobs.docker.pids-limit")
	}
	return nil
}

// MemoryBytes returns the validated memory limit in bytes.
func (d Docker) MemoryBytes() int64 { return sizeBytes(d.Memory) }

// TmpBytes returns the validated tmpfs limit in bytes.
func (d Docker) TmpBytes() int64 { return sizeBytes(d.TmpSize) }

func sizeBytes(s string) int64 {
	var unit int64
	switch {
	case strings.HasSuffix(s, "Mi"):
		unit = 1 << 20
	case strings.HasSuffix(s, "Gi"):
		unit = 1 << 30
	default:
		return 0
	}
	n, err := strconv.ParseInt(s[:len(s)-2], 10, 64)
	if err != nil || s[0] == '+' || n <= 0 || n > math.MaxInt64/unit {
		return 0
	}
	return n * unit
}
