package docker

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/url"
	"strings"
)

type Summary struct {
	ID     string `json:"Id"`
	Labels map[string]string
	Names  []string
}

func filters(label string, events bool) (string, error) {
	key, value, _ := strings.Cut(label, "=")
	if key == "" || value == "" {
		return "", errors.New("docker installation label required")
	}
	f := map[string][]string{"label": {label}}
	if events {
		f["type"] = []string{"container"}
	}
	raw, err := json.Marshal(f)
	if err != nil {
		return "", err
	}
	return url.QueryEscape(string(raw)), nil
}

func (e *Engine) List(ctx context.Context, label string) ([]Summary, error) {
	query, err := filters(label, false)
	if err != nil {
		return nil, err
	}
	var rows []Summary
	if err := e.request(ctx, http.MethodGet, containersPath+"json?all=1&filters="+query, nil, &rows); err != nil {
		return nil, err
	}
	if rows == nil {
		return nil, errors.New("missing docker inventory")
	}
	key, value, _ := strings.Cut(label, "=")
	for _, row := range rows {
		if !validID(row.ID) || row.Labels[key] != value {
			return nil, errors.New("invalid docker inventory entry")
		}
	}
	return rows, nil
}

func (e *Engine) Network(ctx context.Context, name string) error {
	switch strings.ToLower(name) {
	case "host", "none", "bridge", "default":
		return errors.New("dedicated docker network required")
	}
	if !validName(name) {
		return errors.New("invalid docker network name")
	}
	var network struct {
		Name, Driver string
		Options      map[string]string
	}
	if err := e.request(ctx, http.MethodGet, apiPrefix+"/networks/"+name, nil, &network); err != nil {
		return err
	}
	if network.Name != name || network.Driver == "" || network.Driver == "host" || network.Driver == "null" || network.Options["com.docker.network.bridge.default_bridge"] == "true" {
		return errors.New("unexpected docker network")
	}
	return nil
}
