package main

import (
	"fmt"
	"os"
	"strings"

	"github.com/boringsql/dryrun/internal/config"
)

// offlineMode disables built-in outbound calls: update check and remote stores.
func offlineMode() (bool, error) {
	if offlineEnv() {
		return true, nil
	}
	cfg, err := loadOptionalConfig()
	if err != nil {
		return false, err
	}
	return offlineConfigured(cfg), nil
}

func offlineConfigured(cfg *config.ProjectConfig) bool {
	return cfg != nil && cfg.Offline != nil && *cfg.Offline
}

func offlineEnv() bool {
	switch strings.ToLower(strings.TrimSpace(os.Getenv("DRYRUN_OFFLINE"))) {
	case "1", "true":
		return true
	default:
		return false
	}
}

// loadOptionalConfig returns nil, nil when there is no dryrun.toml.
func loadOptionalConfig() (*config.ProjectConfig, error) {
	if flagConfig != "" {
		return config.Load(flagConfig)
	}
	cwd, _ := os.Getwd()
	_, cfg, err := config.Discover(cwd)
	if err != nil {
		return nil, err
	}
	return cfg, nil
}

func offlineRefusal(what string) error {
	return fmt.Errorf("%s requires network access, but offline mode is on (DRYRUN_OFFLINE=1 or offline = true in dryrun.toml)", what)
}
