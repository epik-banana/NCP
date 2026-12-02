// Package config reads settings from environment variables with defaults.
package config

import "os"

// Get returns the environment variable key, or def when it is unset/empty.
func Get(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}
