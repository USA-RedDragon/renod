package filter_test

import (
	"testing"

	"github.com/USA-RedDragon/renovate-server/internal/filter"
	"github.com/USA-RedDragon/renovate-server/internal/vcs"
)

const app = "example-org/app"

func TestMatch(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name  string
		repo  vcs.Repository
		forks bool
		want  bool
	}{
		{"owner glob", vcs.Repository{FullName: app}, true, true},
		{"other case", vcs.Repository{FullName: "Example-Org/App"}, true, true},
		{"exact", vcs.Repository{FullName: "alice/tool"}, true, true},
		{"other repository of the owner", vcs.Repository{FullName: "alice/other"}, true, false},
		{"owner with the same prefix", vcs.Repository{FullName: "example-org-2/app"}, true, false},
		{"archived", vcs.Repository{FullName: app, Archived: true}, true, false},
		{"disabled", vcs.Repository{FullName: app, Disabled: true}, true, false},
		{"fork", vcs.Repository{FullName: app, Fork: true}, true, true},
		{"fork when forks are off", vcs.Repository{FullName: app, Fork: true}, false, false},
		{"empty", vcs.Repository{}, true, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			f := filter.New([]string{"Example-org/*", "alice/tool"}, tt.forks)
			if got := f.Match(tt.repo); got != tt.want {
				t.Errorf("Match(%+v) = %v, want %v", tt.repo, got, tt.want)
			}
		})
	}
}
