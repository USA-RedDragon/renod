// Package config holds the configuration of renovate-server.
package config

//go:generate go tool configulator -type Config

import (
	"errors"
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
	LogLevel LogLevel `name:"log-level" description:"Logging level for the application. One of debug, info, warn, or error" default:"info"`
	HTTP     HTTP     `name:"http" description:"HTTP server configuration"`
}

// HTTP is the listener configuration.
type HTTP struct {
	Bind string `name:"bind" description:"Address to listen on. The default, [::], listens on all interfaces" default:"[::]"`
	Port uint16 `name:"port" description:"Port to listen on" default:"8080"`
}

var ErrInvalidLogLevel = errors.New("invalid log level provided")

// Validate checks the values that struct tags cannot.
func (c Config) Validate() error {
	switch c.LogLevel {
	case LogLevelDebug, LogLevelInfo, LogLevelWarn, LogLevelError:
		return nil
	}
	return ErrInvalidLogLevel
}
