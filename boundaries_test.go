package main_test

import (
	"bytes"
	"encoding/json"
	"os/exec"
	"slices"
	"strings"
	"testing"
)

const internal = "github.com/USA-RedDragon/renovate-server/internal/"

type packageInfo struct {
	ImportPath string
	Imports    []string
	Deps       []string
}

func dependsOn(p packageInfo, path string) bool {
	return slices.ContainsFunc(p.Deps, func(dep string) bool { return dep == path || strings.HasPrefix(dep, path+"/") })
}

func TestPackageBoundaries(t *testing.T) {
	t.Parallel()
	out, err := exec.CommandContext(t.Context(), "go", "list", "-json=ImportPath,Imports,Deps", "./...").Output()
	if err != nil {
		t.Fatal(err)
	}
	dec := json.NewDecoder(bytes.NewReader(out))
	const provider = internal + "github"
	const module = "github.com/USA-RedDragon/renovate-server"
	var direct, transitive bool
	for dec.More() {
		var p packageInfo
		if err := dec.Decode(&p); err != nil {
			t.Fatal(err)
		}
		if p.ImportPath == internal+"queue" {
			for _, dep := range p.Imports {
				if !slices.Contains([]string{"slices", "time", "cmp", "sort"}, dep) {
					t.Errorf("queue must stay pure: unexpected import %s", dep)
				}
			}
		}
		switch p.ImportPath {
		case module + "/cmd":
			direct = slices.Contains(p.Imports, provider) && dependsOn(p, provider)
		case module:
			transitive = !slices.Contains(p.Imports, provider) && dependsOn(p, provider)
		case provider:
		default:
			if dependsOn(p, provider) {
				t.Errorf("%s depends on %s", p.ImportPath, provider)
			}
		}
	}
	if !direct || !transitive {
		t.Errorf("expected to detect direct dependency from cmd (%t) and indirect dependency from main (%t)", direct, transitive)
	}
}
