// Package config holds the configuration of renovate-server.
package config

//go:generate go tool configulator -type Config

import (
	"errors"
	"fmt"
	"path"
	"time"
)

// LogLevel is the minimum level that is logged.
type LogLevel string

const (
	LogLevelDebug LogLevel = "debug"
	LogLevelInfo  LogLevel = "info"
	LogLevelWarn  LogLevel = "warn"
	LogLevelError LogLevel = "error"
)

// Config is the configuration of renovate-server.
type Config struct {
	LogLevel     LogLevel   `name:"log-level" description:"Logging level for the application. One of debug, info, warn, or error" default:"info"`
	HTTP         HTTP       `name:"http" description:"HTTP server configuration"`
	GitHub       GitHub     `name:"github" description:"GitHub App configuration"`
	Repositories []string   `name:"repositories" description:"Globs of the repositories to run on, such as example-org/*. Matching ignores case" required:"true"`
	Forks        bool       `name:"forks" description:"Run on repositories that are forks" default:"true"`
	Schedule     Schedule   `name:"schedule" description:"Periodic runs of every repository"`
	Jobs         Jobs       `name:"jobs" description:"Renovate Jobs"`
	Kubernetes   Kubernetes `name:"kubernetes" description:"Kubernetes API access"`
}

// HTTP is the listener configuration.
type HTTP struct {
	Bind string `name:"bind" description:"Address to listen on. The default, [::], listens on all interfaces" default:"[::]"`
	Port uint16 `name:"port" description:"Port to listen on" default:"8080"`
}

// GitHub is the GitHub App configuration.
type GitHub struct {
	Endpoint      string `name:"endpoint" description:"GitHub REST API URL" default:"https://api.github.com"`
	AppID         int64  `name:"app-id" description:"GitHub App ID" required:"true"`
	PrivateKey    string `name:"private-key" description:"GitHub App private key in PEM form" required:"true" secret:"true"`
	WebhookSecret string `name:"webhook-secret" description:"Secret that GitHub signs webhook deliveries with" required:"true" secret:"true"`
}

// Schedule is the configuration of the periodic sweep.
type Schedule struct {
	Enabled  bool          `name:"enabled" description:"Queue every repository at startup and then once per interval" default:"true"`
	Interval time.Duration `name:"interval" description:"Time between sweeps" default:"15m"`
}

// Jobs is the configuration of the Renovate Jobs.
type Jobs struct {
	Template     string        `name:"template" description:"Path of the Kubernetes Job manifest that each run is made from" default:"job.yaml"`
	Concurrency  int           `name:"concurrency" description:"Number of Renovate Jobs that run at the same time" default:"2"`
	PollInterval time.Duration `name:"poll-interval" description:"Time between checks for finished Jobs" default:"10s"`
}

// Kubernetes is the configuration of the Kubernetes client.
type Kubernetes struct {
	Namespace  string `name:"namespace" description:"Namespace of the Jobs. Defaults to the namespace of the pod"`
	Kubeconfig string `name:"kubeconfig" description:"Path of a kubeconfig file. Defaults to the service account of the pod"`
}

var (
	ErrInvalidLogLevel     = errors.New("invalid log level provided")
	ErrInvalidAppID        = errors.New("github.app-id must be positive")
	ErrInvalidRepositories = errors.New("repositories has an invalid glob")
	ErrInvalidInterval     = errors.New("schedule.interval must be at least one minute")
	ErrInvalidConcurrency  = errors.New("jobs.concurrency must be at least 1")
	ErrInvalidPollInterval = errors.New("jobs.poll-interval must be at least one second")
)

// Validate checks the values that struct tags cannot.
func (c Config) Validate() error {
	switch c.LogLevel {
	case LogLevelDebug, LogLevelInfo, LogLevelWarn, LogLevelError:
	default:
		return ErrInvalidLogLevel
	}
	if c.GitHub.AppID <= 0 {
		return ErrInvalidAppID
	}
	for _, glob := range c.Repositories {
		if _, err := path.Match(glob, ""); err != nil || glob == "" {
			return fmt.Errorf("%w: %q", ErrInvalidRepositories, glob)
		}
	}
	if c.Schedule.Interval < time.Minute {
		return ErrInvalidInterval
	}
	if c.Jobs.Concurrency < 1 {
		return ErrInvalidConcurrency
	}
	if c.Jobs.PollInterval < time.Second {
		return ErrInvalidPollInterval
	}
	return nil
}
