package filter_test

import (
	"testing"

	"github.com/USA-RedDragon/renovate-server/internal/filter"
	"github.com/USA-RedDragon/renovate-server/internal/github"
)

const app = "example-org/app"

func TestMatch(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name  string
		repo  github.Repository
		forks bool
		want  bool
	}{
		{"owner glob", github.Repository{FullName: app}, true, true},
		{"other case", github.Repository{FullName: "Example-Org/App"}, true, true},
		{"exact", github.Repository{FullName: "alice/tool"}, true, true},
		{"other repository of the owner", github.Repository{FullName: "alice/other"}, true, false},
		{"owner with the same prefix", github.Repository{FullName: "example-org-2/app"}, true, false},
		{"archived", github.Repository{FullName: app, Archived: true}, true, false},
		{"disabled", github.Repository{FullName: app, Disabled: true}, true, false},
		{"fork", github.Repository{FullName: app, Fork: true}, true, true},
		{"fork when forks are off", github.Repository{FullName: app, Fork: true}, false, false},
		{"empty", github.Repository{}, true, false},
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
