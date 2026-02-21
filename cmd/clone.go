package cmd

import (
	"context"
	"fmt"
	"os/signal"
	"syscall"

	"github.com/GosmicClone/gosmicclone/internal/config"
	"github.com/GosmicClone/gosmicclone/internal/logger"
	"github.com/GosmicClone/gosmicclone/internal/migrator"
	"github.com/GosmicClone/gosmicclone/internal/scrubber"
	"github.com/spf13/cobra"
)

var cloneCmd = &cobra.Command{
	Use:   "clone",
	Short: "Clone a Cosmos DB collection to a target",
	Long: `Clone copies documents, stored procedures, UDFs, and triggers from a
source Cosmos DB collection to a target collection. Optionally applies
data scrubbing/anonymization rules during the migration.`,
	RunE: runClone,
}

func init() {
	cloneCmd.Flags().String("source-endpoint", "", "override source endpoint")
	cloneCmd.Flags().String("source-key", "", "override source key")
	cloneCmd.Flags().String("source-database", "", "override source database")
	cloneCmd.Flags().String("source-collection", "", "override source collection")
	cloneCmd.Flags().String("target-endpoint", "", "override target endpoint")
	cloneCmd.Flags().String("target-key", "", "override target key")
	cloneCmd.Flags().String("target-database", "", "override target database")
	cloneCmd.Flags().String("target-collection", "", "override target collection")
	cloneCmd.Flags().Int("write-concurrency", 0, "override write concurrency")
	cloneCmd.Flags().Int("read-batch-size", 0, "override read batch size")
	cloneCmd.Flags().Int("write-batch-size", 0, "override write batch size")

	rootCmd.AddCommand(cloneCmd)
}

func runClone(cmd *cobra.Command, args []string) error {
	cfg, err := config.Load(cfgFile)
	if err != nil {
		return fmt.Errorf("loading config: %w", err)
	}

	applyFlagOverrides(cmd, cfg)

	var scrubRules []scrubber.ScrubRule
	if scrubFile != "" {
		rules, err := scrubber.LoadRules(scrubFile)
		if err != nil {
			return fmt.Errorf("loading scrub rules: %w", err)
		}
		scrubRules = rules
		cfg.Options.ScrubbingRequired = true
		logger.Info().Int("rules", len(scrubRules)).Str("file", scrubFile).Msg("loaded scrub rules")
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	return migrator.Run(ctx, cfg, scrubRules)
}

func applyFlagOverrides(cmd *cobra.Command, cfg *config.Config) {
	if v, _ := cmd.Flags().GetString("source-endpoint"); v != "" {
		cfg.Source.Endpoint = v
	}
	if v, _ := cmd.Flags().GetString("source-key"); v != "" {
		cfg.Source.Key = v
	}
	if v, _ := cmd.Flags().GetString("source-database"); v != "" {
		cfg.Source.Database = v
	}
	if v, _ := cmd.Flags().GetString("source-collection"); v != "" {
		cfg.Source.Collection = v
	}
	if v, _ := cmd.Flags().GetString("target-endpoint"); v != "" {
		cfg.Target.Endpoint = v
	}
	if v, _ := cmd.Flags().GetString("target-key"); v != "" {
		cfg.Target.Key = v
	}
	if v, _ := cmd.Flags().GetString("target-database"); v != "" {
		cfg.Target.Database = v
	}
	if v, _ := cmd.Flags().GetString("target-collection"); v != "" {
		cfg.Target.Collection = v
	}
	if v, _ := cmd.Flags().GetInt("write-concurrency"); v > 0 {
		cfg.Performance.WriteConcurrency = v
	}
	if v, _ := cmd.Flags().GetInt("read-batch-size"); v > 0 {
		cfg.Performance.ReadBatchSize = v
	}
	if v, _ := cmd.Flags().GetInt("write-batch-size"); v > 0 {
		cfg.Performance.WriteBatchSize = v
	}
}
