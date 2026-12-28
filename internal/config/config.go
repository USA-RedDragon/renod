// Package config holds the configuration of renod.
package config

//go:generate go tool configulator -type Config

import (
	"errors"
	"fmt"
	"net/url"
	"path"
	"strings"
	"time"

	"github.com/USA-RedDragon/configulator/v2"
)

// LogLevel is the minimum level that is logged.
type LogLevel string

const (
	ProviderForgejo          = "forgejo"
	ProviderGitea            = "gitea"
	ProviderGitHub           = "github"
	appIDPath                = "github.app-id"
	httpsScheme              = "https"
	LogLevelDebug   LogLevel = "debug"
	LogLevelInfo    LogLevel = "info"
	LogLevelWarn    LogLevel = "warn"
	LogLevelError   LogLevel = "error"
)

// Config is the configuration of renod.
type Config struct {
	LogLevel     LogLevel   `name:"log-level" description:"Logging level for the application. One of debug, info, warn, or error" default:"info"`
	HTTP         HTTP       `name:"http" description:"HTTP server configuration"`
	Provider     string     `name:"provider" default:"github" description:"Version control provider: github, gitea, forgejo or gitlab"`
	Forgejo      Forge      `name:"forgejo" description:"Forgejo bot account"`
	Gitea        Forge      `name:"gitea" description:"Gitea bot account"`
	GitHub       GitHub     `name:"github" description:"GitHub App configuration"`
	GitLab       GitLab     `name:"gitlab" description:"GitLab worker account and webhook settings"`
	Repositories []string   `name:"repositories" description:"At least one repository glob, such as example-org/*. Matching ignores case" required:"true"`
	Forks        bool       `name:"forks" description:"Run on repositories that are forks" default:"true"`
	Schedule     Schedule   `name:"schedule" description:"Periodic runs of every repository"`
	Jobs         Jobs       `name:"jobs" description:"Renovate Jobs"`
	Kubernetes   Kubernetes `name:"kubernetes" description:"Kubernetes API access"`
}

// HTTP is the listener configuration.
type HTTP struct {
	Bind string `name:"bind" description:"Address to listen on. The default, [::], listens on all interfaces" default:"[::]"`
	Port uint16 `name:"port" description:"Port to listen on (1-65535)" default:"8080"`
}

// GitHub is the GitHub App configuration.
type GitHub struct {
	Endpoint      string `name:"endpoint" description:"Absolute HTTP(S) GitHub REST API URL without credentials, query or fragment" default:"https://api.github.com"`
	AppID         int64  `name:"app-id" description:"GitHub App ID (required for github)"`
	PrivateKey    string `name:"private-key" description:"GitHub App private key in PEM form (required for github)" secret:"true"`
	WebhookSecret string `name:"webhook-secret" description:"Secret that GitHub signs webhook deliveries with (required for github)" secret:"true"`
	IgnoreBots    bool   `name:"ignore-bots" description:"Ignore issue and pull request webhook events sent by other bots" default:"false"`
}

// Schedule is the configuration of the periodic sweep.
type Schedule struct {
	Enabled  bool          `name:"enabled" description:"Queue every repository at startup and then once per interval" default:"true"`
	Interval time.Duration `name:"interval" description:"Time between sweeps" default:"1h"`
}

// Jobs is the configuration of the Renovate Jobs.
type Jobs struct {
	Runner           string            `name:"runner" description:"Execution backend: kubernetes, docker or local (trusted repositories only)" default:"kubernetes"`
	Docker           Docker            `name:"docker" description:"Docker worker settings"`
	StateDir         string            `name:"state-dir" description:"Local and Docker: absolute path to a private persistent queue directory on this host"`
	Deadline         *time.Duration    `name:"deadline" description:"Local and Docker: positive run deadline up to the platform token lifetime (default one hour)"`
	Retention        time.Duration     `name:"retention" description:"Local and Docker: keep settled runs and worker logs for this long after completion" default:"0s"`
	Command          []string          `name:"command" description:"Local and Docker: renovate or an absolute executable, followed by literal arguments" default:"renovate"`
	Env              map[string]string `name:"env" description:"Local and Docker, file only: nonsecret LOG_LEVEL, LOG_FORMAT, RENOVATE_DRY_RUN or RENOVATE_BINARY_SOURCE literals"`
	WorkerConfig     string            `name:"worker-config" description:"Local and Docker: absolute path to a trusted standalone Renovate configuration, not the server configuration"`
	RetryOnRateLimit bool              `name:"retry-on-rate-limit" description:"Local and Docker: retry runs when Renovate reports a rate limit. For Kubernetes, use the renod/retry-on-rate-limit Job template annotation" default:"false"`
	Template         string            `name:"template" description:"Path of the Kubernetes Job manifest that each run is made from" default:"job.yaml"`
	Concurrency      int               `name:"concurrency" description:"Number of Renovate Jobs that run at the same time" default:"2"`
}

// Kubernetes is the configuration of the Kubernetes client.
type Kubernetes struct {
	Namespace  string `name:"namespace" description:"Namespace of the Jobs. Defaults to the namespace of the pod"`
	Kubeconfig string `name:"kubeconfig" description:"Path of a kubeconfig file. Defaults to the service account of the pod"`
}

var (
	ErrInvalidLogLevel     = errors.New("invalid log level provided")
	ErrInvalidPort         = errors.New("http.port must be positive")
	ErrInvalidProvider     = errors.New("unknown provider")
	ErrInvalidAppID        = errors.New("github.app-id must be positive")
	ErrInvalidEndpoint     = errors.New("github.endpoint must be an absolute HTTP(S) URL without credentials, query or fragment")
	ErrEmptyRepositories   = errors.New("repositories must contain at least one glob")
	ErrInvalidRepositories = errors.New("repositories has an invalid glob")
	ErrInvalidInterval     = errors.New("schedule.interval must be at least one minute")
	ErrInvalidConcurrency  = errors.New("jobs.concurrency must be at least 1")
)

// Validate checks the values that struct tags cannot.
func (c Config) Validate() error {
	switch c.LogLevel {
	case LogLevelDebug, LogLevelInfo, LogLevelWarn, LogLevelError:
	default:
		return ErrInvalidLogLevel
	}
	if c.HTTP.Port == 0 {
		return ErrInvalidPort
	}
	if err := c.validateProvider(); err != nil {
		return err
	}
	if len(c.Repositories) == 0 {
		return ErrEmptyRepositories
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
	return c.Jobs.validate()
}

func (c Config) validateProvider() error {
	switch c.Provider {
	case ProviderForgejo:
		return c.Forgejo.validate(c.Provider)
	case ProviderGitea:
		return c.Gitea.validate(c.Provider)
	case ProviderGitHub:
		return c.GitHub.validate()
	case ProviderGitLab:
		return c.GitLab.validate()
	default:
		return ErrInvalidProvider
	}
}

func (g GitHub) validate() error {
	if g.AppID == 0 {
		return &configulator.RequiredError{Path: appIDPath}
	}
	if strings.TrimSpace(g.PrivateKey) == "" {
		return &configulator.RequiredError{Path: "github.private-key"}
	}
	if strings.TrimSpace(g.WebhookSecret) == "" {
		return &configulator.RequiredError{Path: "github.webhook-secret"}
	}
	if g.AppID < 0 {
		return ErrInvalidAppID
	}
	endpoint, err := url.Parse(g.Endpoint)
	if err != nil || (endpoint.Scheme != "http" && endpoint.Scheme != httpsScheme) || endpoint.Hostname() == "" ||
		endpoint.User != nil || endpoint.RawQuery != "" || endpoint.ForceQuery || strings.Contains(g.Endpoint, "#") {
		return ErrInvalidEndpoint
	}
	return nil
}

// Forge holds credentials and the instance root of a dedicated bot account.
type Forge struct {
	Endpoint      string `name:"endpoint" description:"HTTPS instance root, including any subpath, without /api/v1 (required when selected)"`
	Token         string `name:"token" secret:"true" description:"Dedicated bot access token (required when selected)"`
	WebhookSecret string `name:"webhook-secret" secret:"true" description:"Native JSON webhook signing secret (required when selected)"`
	CAFile        string `name:"ca-file" description:"Optional path to a PEM CA bundle for the server's API requests"`
}

func (f Forge) validate(provider string) error {
	if strings.TrimSpace(f.Token) == "" {
		return &configulator.RequiredError{Path: provider + ".token"}
	}
	if strings.TrimSpace(f.WebhookSecret) == "" {
		return &configulator.RequiredError{Path: provider + ".webhook-secret"}
	}
	u, err := url.Parse(f.Endpoint)
	if err != nil || u.Scheme != httpsScheme || u.Hostname() == "" || u.User != nil || strings.ContainsAny(f.Endpoint, "?#%\\") || !cleanRoot(u.Path) {
		return fmt.Errorf("%s.endpoint must be an HTTPS instance root without credentials, query, fragment or API suffix", provider)
	}
	return nil
}

func cleanRoot(root string) bool {
	if root == "" || root == "/" {
		return true
	}
	root = strings.TrimSuffix(root, "/")
	return root == path.Clean(root) && !strings.HasSuffix(root, "/api/v1")
}
