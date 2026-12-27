package docker

import (
	"context"
	"errors"
	"net/http"
	"runtime"
	"slices"
	"strings"

	"github.com/USA-RedDragon/renovate-server/internal/config"
)

func (e *Engine) Image(ctx context.Context, ref string) (string, error) {
	if !config.ValidDockerImage(ref) {
		return "", errors.New("docker image must be pinned")
	}
	repo, digest, named := strings.Cut(ref, "@")
	if named {
		if tag := strings.LastIndexByte(repo, ':'); tag > strings.LastIndexByte(repo, '/') {
			ref = repo[:tag] + "@" + digest
		}
	}
	var img struct {
		ID               string `json:"Id"`
		OS, Architecture string
		RepoDigests      []string
		Config           *ContainerConfig
	}
	if err := e.request(ctx, http.MethodGet, apiPrefix+"/images/"+ref+"/json", nil, &img); err != nil {
		return "", err
	}
	if img.OS != "linux" || img.Architecture != runtime.GOARCH {
		return "", errors.New("docker image platform does not match worker")
	}
	if img.Config == nil || len(img.Config.Volumes) > 0 {
		return "", errors.New("missing docker image config or unexpected volumes")
	}
	id, ok := strings.CutPrefix(img.ID, "sha256:")
	if !ok || !validID(id) || named && !slices.Contains(img.RepoDigests, ref) || !named && img.ID != ref {
		return "", errors.New("docker image does not match pin")
	}
	return img.ID, nil
}
