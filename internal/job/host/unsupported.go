//go:build !linux && !darwin

package host

import (
	"context"
	"errors"
	"os"

	"github.com/USA-RedDragon/renovate-server/internal/metrics"
	"github.com/USA-RedDragon/renovate-server/internal/vcs"
)

var (
	ErrBusy       = errors.ErrUnsupported
	ErrUnsafe     = errors.ErrUnsupported
	ErrFilesystem = errors.ErrUnsupported
	ErrIdentity   = errors.ErrUnsupported
)

type Store struct{}

func (*Store) ID() string { return "" }

func OpenBound(context.Context, string, string, vcs.Binding, bool) (*Store, error) {
	return nil, errors.ErrUnsupported
}
func Open(context.Context, string, string) (*Store, error)                   { return nil, errors.ErrUnsupported }
func (*Store) WithLock(context.Context, func(*os.Root) error) error          { return errors.ErrUnsupported }
func Read(*os.Root, string) ([]byte, error)                                  { return nil, errors.ErrUnsupported }
func Write(*os.Root, string, []byte) error                                   { return errors.ErrUnsupported }
func Remove(*os.Root, string) error                                          { return errors.ErrUnsupported }
func Mkdir(*os.Root, string) error                                           { return errors.ErrUnsupported }
func TryLock(*os.Root, string) (*os.File, error)                             { return nil, errors.ErrUnsupported }
func (*Store) Lead(context.Context, *metrics.Metrics, func(context.Context)) {}
func (*Store) Watch(context.Context, func())                                 {}
func (*Store) Check(context.Context) error                                   { return errors.ErrUnsupported }
