package config

import (
	"fmt"
	"os"

	"gopkg.in/yaml.v3"
)

type CosmosEndpoint struct {
	Endpoint     string `yaml:"endpoint"`
	Key          string `yaml:"key"`
	Database     string `yaml:"database"`
	Collection   string `yaml:"collection"`
	ThroughputRU int    `yaml:"throughput_ru,omitempty"`
}

type Options struct {
	CopyDocuments       bool `yaml:"copy_documents"`
	CopyStoredProcedures bool `yaml:"copy_stored_procedures"`
	CopyUDFs            bool `yaml:"copy_udfs"`
	CopyTriggers        bool `yaml:"copy_triggers"`
	CopyIndexingPolicy  bool `yaml:"copy_indexing_policy"`
	CopyPartitionKey    bool `yaml:"copy_partition_key"`
	ScrubbingRequired   bool `yaml:"scrubbing_required"`
}

type Performance struct {
	ReadBatchSize        int `yaml:"read_batch_size"`
	WriteBatchSize       int `yaml:"write_batch_size"`
	WriteConcurrency     int `yaml:"write_concurrency"`
	MigrationThroughputRU int `yaml:"migration_throughput_ru"`
	RestThroughputRU     int `yaml:"rest_throughput_ru"`
}

type Config struct {
	Source      CosmosEndpoint `yaml:"source"`
	Target      CosmosEndpoint `yaml:"target"`
	Options     Options        `yaml:"options"`
	Performance Performance    `yaml:"performance"`
}

func DefaultConfig() *Config {
	return &Config{
		Options: Options{
			CopyDocuments:        true,
			CopyStoredProcedures: true,
			CopyUDFs:             true,
			CopyTriggers:         true,
			CopyIndexingPolicy:   true,
			CopyPartitionKey:     true,
		},
		Performance: Performance{
			ReadBatchSize:         3500,
			WriteBatchSize:        9000,
			WriteConcurrency:      10,
			MigrationThroughputRU: 10000,
			RestThroughputRU:      1100,
		},
	}
}

func Load(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("reading config file: %w", err)
	}

	cfg := DefaultConfig()
	if err := yaml.Unmarshal(data, cfg); err != nil {
		return nil, fmt.Errorf("parsing config file: %w", err)
	}

	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("validating config: %w", err)
	}

	return cfg, nil
}

func (c *Config) Validate() error {
	if c.Source.Endpoint == "" {
		return fmt.Errorf("source endpoint is required")
	}
	if c.Source.Key == "" {
		return fmt.Errorf("source key is required")
	}
	if c.Source.Database == "" {
		return fmt.Errorf("source database is required")
	}
	if c.Source.Collection == "" {
		return fmt.Errorf("source collection is required")
	}
	if c.Target.Endpoint == "" {
		return fmt.Errorf("target endpoint is required")
	}
	if c.Target.Key == "" {
		return fmt.Errorf("target key is required")
	}
	if c.Target.Database == "" {
		return fmt.Errorf("target database is required")
	}
	if c.Target.Collection == "" {
		return fmt.Errorf("target collection is required")
	}
	if c.Performance.WriteConcurrency < 1 {
		c.Performance.WriteConcurrency = 10
	}
	if c.Performance.ReadBatchSize < 1 {
		c.Performance.ReadBatchSize = 3500
	}
	if c.Performance.WriteBatchSize < 1 {
		c.Performance.WriteBatchSize = 9000
	}
	return nil
}
