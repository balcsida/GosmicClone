package cmd

import (
	"context"
	"fmt"
	"os/signal"
	"syscall"

	"github.com/GosmicClone/gosmicclone/internal/config"
	"github.com/GosmicClone/gosmicclone/internal/cosmos"
	"github.com/GosmicClone/gosmicclone/internal/logger"
	"github.com/spf13/cobra"
)

var validateCmd = &cobra.Command{
	Use:   "validate",
	Short: "Validate connections to source and target Cosmos DB",
	Long: `Validate tests connectivity to both the source and target Cosmos DB
accounts by reading collection properties and document counts.`,
	RunE: runValidate,
}

func init() {
	rootCmd.AddCommand(validateCmd)
}

func runValidate(cmd *cobra.Command, args []string) error {
	cfg, err := config.Load(cfgFile)
	if err != nil {
		return fmt.Errorf("loading config: %w", err)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	// Validate source
	logger.Info().
		Str("endpoint", cfg.Source.Endpoint).
		Str("database", cfg.Source.Database).
		Str("collection", cfg.Source.Collection).
		Msg("validating source connection")

	sourceClient, err := cosmos.NewClient(cfg.Source)
	if err != nil {
		return fmt.Errorf("source connection failed: %w", err)
	}

	sourceContainer, err := cosmos.GetContainerClient(sourceClient, cfg.Source.Database, cfg.Source.Collection)
	if err != nil {
		return fmt.Errorf("source container access failed: %w", err)
	}

	sourceProps, err := cosmos.ReadCollectionProperties(ctx, sourceContainer)
	if err != nil {
		return fmt.Errorf("reading source properties failed: %w", err)
	}

	logger.Info().
		Str("id", sourceProps.ID).
		Strs("partitionKeys", sourceProps.PartitionKeyDefinition.Paths).
		Msg("source collection validated")

	sourceCount, err := cosmos.GetRecordCount(ctx, sourceContainer)
	if err != nil {
		return fmt.Errorf("source record count failed: %w", err)
	}
	logger.Info().Int64("documents", sourceCount).Msg("source document count")

	// Validate target
	logger.Info().
		Str("endpoint", cfg.Target.Endpoint).
		Str("database", cfg.Target.Database).
		Str("collection", cfg.Target.Collection).
		Msg("validating target connection")

	targetClient, err := cosmos.NewClient(cfg.Target)
	if err != nil {
		return fmt.Errorf("target connection failed: %w", err)
	}

	targetContainer, err := cosmos.GetContainerClient(targetClient, cfg.Target.Database, cfg.Target.Collection)
	if err != nil {
		return fmt.Errorf("target container access failed: %w", err)
	}

	targetProps, err := cosmos.ReadCollectionProperties(ctx, targetContainer)
	if err != nil {
		logger.Warn().Err(err).Msg("target collection does not exist yet (will be created during clone)")
	} else {
		logger.Info().
			Str("id", targetProps.ID).
			Strs("partitionKeys", targetProps.PartitionKeyDefinition.Paths).
			Msg("target collection validated")

		targetCount, err := cosmos.GetRecordCount(ctx, targetContainer)
		if err != nil {
			logger.Warn().Err(err).Msg("could not get target record count")
		} else {
			logger.Info().Int64("documents", targetCount).Msg("target document count")
		}
	}

	logger.Info().Msg("validation complete")
	return nil
}
