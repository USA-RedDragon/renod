package main_test

import (
	"bytes"
	"encoding/json"
	"os/exec"
	"slices"
	"strings"
	"testing"
)

const (
	module   = "github.com/USA-RedDragon/renod"
	internal = module + "/internal/"
	vcs      = internal + "vcs"
	job      = internal + "job"
	kube     = job + "/kubernetes"
)

type packageInfo struct {
	ImportPath string
	ForTest    string
	Imports    []string
	Deps       []string
}

func dependsOn(p packageInfo, path string) bool {
	return slices.ContainsFunc(p.Deps, func(dep string) bool { return dep == path || strings.HasPrefix(dep, path+"/") })
}

func forbidden(p packageInfo, dep string) bool {
	path := p.ImportPath
	dep, _, _ = strings.Cut(dep, " [")
	const host = job + "/host"
	const local = job + "/local"
	const docker = job + "/docker"
	hostBackend := path == docker || path == local

	if dep == job+"/runnertest" && p.ForTest != "" && (hostBackend || path == kube) {
		return false
	}
	if hostBackend && slices.Contains([]string{host, host + "/runner", job + "/worker"}, dep) || dep == host && path == host+"/runner" {
		return false
	}
	if path == dep {
		return false
	}
	if strings.HasPrefix(dep, "k8s.io/") {
		return path != kube && !strings.HasPrefix(path, kube+"/")
	}
	if dep != module && !strings.HasPrefix(dep, module+"/") {
		return false
	}
	switch {
	case (path == vcs+"/gitea" || path == vcs+"/forgejo") && dep == vcs+"/forgeapi":
		return false
	case strings.HasPrefix(path, vcs+"/") && dep == vcs+"/vcstest":
		return p.ForTest == ""
	case strings.HasPrefix(dep, vcs+"/"), strings.HasPrefix(dep, job+"/"):
		return true
	case path == vcs:
		return true
	case path == job:
		return dep != internal+"queue" && dep != internal+"metrics" && dep != vcs
	case strings.HasPrefix(path, vcs+"/") && p.ForTest == "":
		return dep != vcs && dep != internal+"filter"
	}
	return false
}

func checkImports(t *testing.T, p packageInfo) {
	t.Helper()
	for _, dep := range p.Deps {
		if forbidden(p, dep) {
			t.Errorf("%s depends on %s", p.ImportPath, dep)
		}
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
	const provider = vcs + "/github"
	controls := []string{provider, kube, kube + "/leader", job + "/host", job + "/host/runner", job + "/local", job + "/docker"}
	var direct, transitive bool
	for dec.More() {
		var p packageInfo
		if err := dec.Decode(&p); err != nil {
			t.Fatal(err)
		}
		switch {
		case p.ForTest != "":
			if p.ForTest != module && p.ForTest != module+"/cmd" {
				p.ImportPath = p.ForTest
				checkImports(t, p)
			}
		case p.ImportPath == module+"/cmd":
			direct = dependsOn(p, "k8s.io")
			for _, dep := range controls {
				direct = direct && slices.Contains(p.Imports, dep) && forbidden(p, dep)
			}
		case p.ImportPath == module:
			transitive = dependsOn(p, "k8s.io")
			for _, dep := range controls {
				transitive = transitive && dependsOn(p, dep) && forbidden(p, dep)
			}
			for _, dep := range p.Imports {
				if forbidden(p, dep) {
					t.Errorf("main imports %s directly", dep)
				}
			}
		case !strings.HasSuffix(p.ImportPath, ".test"):
			checkImports(t, p)
		}
	}
	if !direct || !transitive {
		t.Errorf("missed direct dependencies from cmd (%t) or indirect dependencies from main (%t)", direct, transitive)
	}
}
