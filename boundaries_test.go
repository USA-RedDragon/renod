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
	ForTest    string
	Imports    []string
	Deps       []string
}

func dependsOn(p packageInfo, path string) bool {
	return slices.ContainsFunc(p.Deps, func(dep string) bool { return dep == path || strings.HasPrefix(dep, path+"/") })
}

func checkImports(t *testing.T, p packageInfo) {
	t.Helper()
	const provider = internal + "github"
	if p.ImportPath != provider && dependsOn(p, provider) {
		t.Errorf("%s depends on %s", p.ImportPath, provider)
	}
	if !strings.HasPrefix(p.ImportPath, internal+"kubernetes/") && dependsOn(p, "k8s.io") {
		t.Errorf("%s depends on Kubernetes", p.ImportPath)
	}
	if p.ImportPath != internal+"queue" {
		return
	}
	for _, dep := range []string{internal + "job", internal + "metrics", "log", "github.com/prometheus"} {
		if dependsOn(p, dep) && p.ForTest == "" {
			t.Errorf("queue depends on %s", dep)
		}
	}
	if p.ForTest == "" {
		for _, dep := range p.Imports {
			if !slices.Contains([]string{"slices", "time", "cmp", "sort"}, dep) {
				t.Errorf("queue must stay pure: unexpected import %s", dep)
			}
		}
	}
}

func TestPackageBoundaries(t *testing.T) {
	t.Parallel()
	out, err := exec.CommandContext(t.Context(), "go", "list", "-test", "-json=ImportPath,Imports,Deps,ForTest", "./...").Output()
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
		switch {
		case p.ForTest != "":
			if strings.HasPrefix(p.ForTest, internal) {
				p.ImportPath = p.ForTest
				checkImports(t, p)
			}
		case p.ImportPath == module+"/cmd":
			direct = slices.Contains(p.Imports, provider) && dependsOn(p, provider) && dependsOn(p, "k8s.io")
		case p.ImportPath == module:
			transitive = !slices.Contains(p.Imports, provider) && dependsOn(p, provider) && dependsOn(p, "k8s.io")
		case strings.HasPrefix(p.ImportPath, internal) && !strings.HasSuffix(p.ImportPath, ".test"):
			checkImports(t, p)
		}
	}
	if !direct || !transitive {
		t.Errorf("missed direct dependencies from cmd (%t) or indirect dependencies from main (%t)", direct, transitive)
	}
}
