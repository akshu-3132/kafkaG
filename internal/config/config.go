package config

import (
	"fmt"
	"os"

	"go.yaml.in/yaml/v3"
)

// Config for the system
type Config struct {
	StorageConfig  BrokerStorageConfig `yaml:"storage"`
	ProducerConfig ProducerConfig      `yaml:"proudcer"`
}

type BufferConfig struct {
	MaxBytesAllowed int64 `yaml:"max_bytes_allowed"`
	MinBufferSize   int64 `yaml:"min_buffer_size"`
}

type BrokerStorageConfig struct {
	DirPath        string       `yaml:"dir_path"`
	IndexInterval  int64        `yaml:"index_interval"`
	MaxSegmentSize int64        `yaml:"max_segment_size"`
	MaxMessageSize int64        `yaml:"max_message_size"`
	BufferConfig   BufferConfig `yaml:"buffer"`
}
type ProducerConfig struct {
	ProducerStorageCOnfig ProducerStorageConfig `yaml:"storage"`
}

type ProducerStorageConfig struct {
	MaxBytesAllowed int64 `yaml:"max_bytes_allowed"`
	BufferSize      int64 `yaml:"buffer_size"`
}

func DefaultConfig() *Config {
	return &Config{
		StorageConfig: BrokerStorageConfig{
			DirPath:        "./data",
			IndexInterval:  1000,    // in bytes
			MaxSegmentSize: 100,     // in bytes
			MaxMessageSize: 1000000, // in bytes
			BufferConfig: BufferConfig{
				MaxBytesAllowed: 32 * 1024 * 1024, //32 MB
				MinBufferSize:   1024,             //1KB
			},
		},
		ProducerConfig: ProducerConfig{
			ProducerStorageCOnfig: ProducerStorageConfig{
				MaxBytesAllowed: 8 * 1024 * 1024, // 8MB
				BufferSize:      4 * 1024 * 1024, // 4KB
			},
		},
	}
}

func LoadConfig(yamlFilePath string) (*Config, error) {
	config := DefaultConfig()
	data, err := os.ReadFile(yamlFilePath)
	if err != nil {
		return nil, fmt.Errorf("Failed to read the file: %w", err)
	}
	if err := yaml.Unmarshal(data, config); err != nil {
		return nil, fmt.Errorf("Failed to unmarshal YAML: %w", err)
	}
	return config, nil
}
