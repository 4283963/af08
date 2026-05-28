package config

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
	"sync"
	"time"

	"github.com/fsnotify/fsnotify"
)

type LockerConfig struct {
	ID                 int    `json:"id"`
	Name               string `json:"name"`
	Size               string `json:"size"`
	LockGpioPin        int    `json:"lockGpioPin"`
	IrSensorPin        int    `json:"irSensorPin"`
	IrSensorFrequency  int    `json:"irSensorFrequency"`
	NormalVoltage      int    `json:"normalVoltage"`
	BoostVoltage       int    `json:"boostVoltage"`
	IsStubborn         bool   `json:"isStubborn"`
	StubbornThreshold  int    `json:"stubbornThreshold"`
}

type SystemConfig struct {
	Lockers []LockerConfig `json:"lockers"`
}

type ConfigManager struct {
	configPath string
	config     *SystemConfig
	mu         sync.RWMutex
	watcher    *fsnotify.Watcher
	onChange   func(*SystemConfig)
}

func NewConfigManager(configPath string) *ConfigManager {
	return &ConfigManager{
		configPath: configPath,
	}
}

func (cm *ConfigManager) Load() (*SystemConfig, error) {
	file, err := os.Open(cm.configPath)
	if err != nil {
		return nil, fmt.Errorf("failed to open config file: %w", err)
	}
	defer file.Close()

	bytes, err := io.ReadAll(file)
	if err != nil {
		return nil, fmt.Errorf("failed to read config file: %w", err)
	}

	var config SystemConfig
	if err := json.Unmarshal(bytes, &config); err != nil {
		return nil, fmt.Errorf("failed to parse config file: %w", err)
	}

	cm.mu.Lock()
	cm.config = &config
	cm.mu.Unlock()

	return &config, nil
}

func (cm *ConfigManager) Get() *SystemConfig {
	cm.mu.RLock()
	defer cm.mu.RUnlock()
	return cm.config
}

func (cm *ConfigManager) Watch(onChange func(*SystemConfig)) error {
	cm.onChange = onChange

	watcher, err := fsnotify.NewWatcher()
	if err != nil {
		return fmt.Errorf("failed to create watcher: %w", err)
	}

	cm.watcher = watcher

	if err := watcher.Add(cm.configPath); err != nil {
		return fmt.Errorf("failed to watch config file: %w", err)
	}

	go cm.watchLoop()

	return nil
}

func (cm *ConfigManager) watchLoop() {
	var debounceTimer *time.Timer
	debounceDuration := 500 * time.Millisecond

	for {
		select {
		case event, ok := <-cm.watcher.Events:
			if !ok {
				return
			}

			if event.Op&(fsnotify.Write|fsnotify.Create) != 0 {
				if debounceTimer != nil {
					debounceTimer.Stop()
				}

				debounceTimer = time.AfterFunc(debounceDuration, func() {
					newConfig, err := cm.Load()
					if err != nil {
						fmt.Printf("Failed to reload config: %v\n", err)
						return
					}

					if cm.onChange != nil {
						cm.onChange(newConfig)
					}
				})
			}

		case err, ok := <-cm.watcher.Errors:
			if !ok {
				return
			}
			fmt.Printf("Config watcher error: %v\n", err)
		}
	}
}

func (cm *ConfigManager) Stop() {
	if cm.watcher != nil {
		cm.watcher.Close()
	}
}
