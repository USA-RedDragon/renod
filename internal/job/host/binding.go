package host

import "errors"

var ErrForeign = errors.New("jobs.state-dir is unbound or belongs to another provider, endpoint or principal; start the matching server first or use a new state directory")
