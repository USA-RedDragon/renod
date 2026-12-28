package docker

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"strings"
	"time"
)

const containersPath = apiPrefix + "/containers/"

type CreateRequest struct {
	ContainerConfig
	HostConfig HostConfig
}

type ContainerConfig struct {
	Image, User, WorkingDir, StopSignal string
	Env, Entrypoint, Cmd                []string
	Labels                              map[string]string
	Healthcheck                         Healthcheck         `json:",omitzero"`
	Volumes, ExposedPorts               map[string]struct{} `json:",omitempty"`
}

type Healthcheck struct{ Test []string }

type HostConfig struct {
	Binds, CapDrop, CapAdd, SecurityOpt          []string
	ReadonlyRootfs, Privileged, AutoRemove, Init bool
	NetworkMode, PidMode, IpcMode, UTSMode       string
	RestartPolicy                                RestartPolicy
	LogConfig                                    LogConfig
	Memory                                       int64
	CPUPeriod                                    int64 `json:"CpuPeriod,omitempty"`
	CPUQuota                                     int64 `json:"CpuQuota,omitempty"`
	PidsLimit                                    int64 `json:",omitempty"`
	Tmpfs                                        map[string]string
	Devices                                      []json.RawMessage          `json:",omitempty"`
	PortBindings                                 map[string]json.RawMessage `json:",omitempty"`
	Mounts                                       []Mount                    `json:",omitempty"`
}

type LogConfig struct {
	Type   string
	Config map[string]string
}

type RestartPolicy struct{ Name string }

type Mount struct {
	Type, Source, Target string
	ReadOnly             bool
	Destination, Mode    string `json:",omitempty"`
	RW                   bool   `json:",omitempty"`
}

type Container struct {
	ID              string `json:"Id"`
	Name, Image     string
	Config          ContainerConfig
	HostConfig      HostConfig
	State           ContainerState
	Mounts          []Mount
	NetworkSettings struct{ Networks map[string]json.RawMessage }
}

type ContainerState struct {
	Status, Error                                string
	Running, Paused, Dead, OOMKilled, Restarting bool
	ExitCode                                     int
	StartedAt, FinishedAt                        time.Time
}

func validID(id string) bool { return len(id) == 64 && strings.Trim(id, "0123456789abcdef") == "" }

func validName(name string) bool {
	const alnum = "0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ"
	return name != "" && strings.ContainsRune(alnum, rune(name[0])) && strings.Trim(name, alnum+"_.-") == ""
}

func (e *Engine) Create(ctx context.Context, name string, spec CreateRequest) (string, error) {
	digest, ok := strings.CutPrefix(spec.Image, "sha256:")
	if !validName(name) || !ok || !validID(digest) {
		return "", errors.New("invalid docker name or image ID")
	}
	body, err := json.Marshal(spec)
	if err != nil {
		return "", err
	}
	var out struct {
		ID       string `json:"Id"`
		Warnings []string
	}
	if err := e.request(ctx, http.MethodPost, containersPath+"create?name="+url.QueryEscape(name), body, &out); err != nil {
		return "", err
	}
	if !validID(out.ID) {
		return "", errors.New("invalid docker create ID")
	}
	if len(out.Warnings) > 0 {
		return "", errors.New("docker create returned warnings")
	}
	return out.ID, nil
}

func (e *Engine) mutate(ctx context.Context, id, method, route string, allowUnchanged bool) error {
	if !validID(id) {
		return errors.New("docker mutation requires full container ID")
	}
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	res, err := e.do(ctx, method, containersPath+id+route, nil)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	if res.StatusCode == http.StatusNoContent || allowUnchanged && res.StatusCode == http.StatusNotModified {
		return nil
	}
	return responseError(res.StatusCode)
}

func (e *Engine) Start(ctx context.Context, id string) error {
	return e.mutate(ctx, id, http.MethodPost, "/start", true)
}

func (e *Engine) Stop(ctx context.Context, id string) error {
	return e.mutate(ctx, id, http.MethodPost, "/stop?t=10", true)
}

func (e *Engine) Kill(ctx context.Context, id string) error {
	return e.mutate(ctx, id, http.MethodPost, "/kill", false)
}

func (e *Engine) Remove(ctx context.Context, id string) error {
	return e.mutate(ctx, id, http.MethodDelete, "?v=1", false)
}

func (e *Engine) Inspect(ctx context.Context, ref string) (Container, error) {
	if !validName(ref) {
		return Container{}, errors.New("invalid docker container reference")
	}
	var out Container
	if err := e.request(ctx, http.MethodGet, containersPath+ref+"/json", nil, &out); err != nil {
		return Container{}, err
	}
	if !validID(out.ID) || validID(ref) && out.ID != ref {
		return Container{}, errors.New("invalid docker inspect ID")
	}
	return out, nil
}
