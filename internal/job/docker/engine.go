package docker

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

const (
	apiPrefix   = "/v1.40"
	maxResponse = 4 << 20
)

var (
	ErrNotFound = errors.New("docker resource not found")
	ErrConflict = errors.New("docker resource conflict")
)

func responseError(code int) error {
	switch code {
	case http.StatusNotFound:
		return ErrNotFound
	case http.StatusConflict:
		return ErrConflict
	default:
		return fmt.Errorf("docker API status %d", code)
	}
}

type Engine struct{ client *http.Client }

func NewEngine(socket string) (*Engine, error) {
	if !filepath.IsAbs(socket) {
		return nil, errors.New("docker socket must be an absolute path")
	}
	dialer := net.Dialer{Timeout: 2 * time.Second}
	transport := &http.Transport{
		DialContext: func(ctx context.Context, _, _ string) (net.Conn, error) {
			return dialer.DialContext(ctx, "unix", socket)
		},
		IdleConnTimeout:        30 * time.Second,
		ResponseHeaderTimeout:  15 * time.Second,
		MaxResponseHeaderBytes: 64 << 10,
		DisableCompression:     true,
	}
	return &Engine{client: &http.Client{
		Transport:     transport,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}}, nil
}

func (e *Engine) do(ctx context.Context, method, path string, body []byte) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, method, "http://docker"+path, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	if len(body) > 0 {
		req.Header.Set("Content-Type", "application/json")
	}
	return e.client.Do(req)
}

func (e *Engine) request(ctx context.Context, method, path string, body []byte, out any) error {
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	res, err := e.do(ctx, method, path, body)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	want := http.StatusOK
	if method == http.MethodPost {
		want = http.StatusCreated
	}
	if res.StatusCode != want {
		return responseError(res.StatusCode)
	}
	data, err := io.ReadAll(io.LimitReader(res.Body, maxResponse+1))
	if err != nil {
		return err
	}
	if len(data) > maxResponse {
		return errors.New("oversized docker response")
	}
	if text, ok := out.(*string); ok {
		*text = string(data)
		return nil
	}
	if err := json.Unmarshal(data, out); err != nil {
		return errors.New("invalid docker API response")
	}
	return nil
}

func supportsAPI(value string, minimum bool) bool {
	minor, ok := strings.CutPrefix(value, "1.")
	n, err := strconv.ParseUint(minor, 10, 16)
	if !ok || err != nil {
		return false
	}
	if minimum {
		return n <= 40
	}
	return n >= 40
}

func (e *Engine) Check(ctx context.Context) (string, error) {
	var version struct {
		APIVersion, MinAPIVersion string
		Components                []struct{ Name string }
	}
	var info struct {
		ID, Name, Driver, DockerRootDir string
		Rootless                        bool
	}
	// Podman probes both runtime and package metadata on these endpoints.
	infoErr := make(chan error, 1)
	go func() { infoErr <- e.request(ctx, http.MethodGet, apiPrefix+"/info", nil, &info) }()
	versionErr := e.request(ctx, http.MethodGet, "/version", nil, &version)
	if err := errors.Join(versionErr, <-infoErr); err != nil {
		return "", err
	}
	if !supportsAPI(version.APIVersion, false) || version.MinAPIVersion != "" && !supportsAPI(version.MinAPIVersion, true) {
		return "", errors.New("engine must support docker API v1.40")
	}
	var ping string
	if err := e.request(ctx, http.MethodGet, apiPrefix+"/_ping", nil, &ping); err != nil {
		return "", err
	}
	if strings.TrimSpace(ping) != "OK" {
		return "", errors.New("docker ping failed")
	}
	for _, part := range version.Components {
		if part.Name == "Podman Engine" {
			if !info.Rootless || !filepath.IsAbs(info.DockerRootDir) || info.Name == "" || info.Driver == "" {
				return "", errors.New("rootless Podman storage identity required")
			}
			// Podman generates a fresh compatibility ID for each info response.
			return fmt.Sprintf("podman:%q:%q:%q", info.Name, info.Driver, info.DockerRootDir), nil
		}
	}
	if strings.TrimSpace(info.ID) == "" {
		return "", errors.New("missing docker engine identity")
	}
	return info.ID, nil
}
