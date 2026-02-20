package migrator

import (
	"context"
	"fmt"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/data/azcosmos"
	"github.com/GosmicClone/gosmicclone/internal/config"
	"github.com/GosmicClone/gosmicclone/internal/cosmos"
	"github.com/GosmicClone/gosmicclone/internal/logger"
	"github.com/GosmicClone/gosmicclone/internal/scrubber"
)

// Run executes the full migration workflow:
//  1. Create source + target clients
//  2. Read source collection properties
//  3. Create target database + collection
//  4. Copy documents (with inline no-filter scrubbing)
//  5. Run filtered scrub pass if required
//  6. Copy stored procedures, UDFs, triggers
//  7. Scale down target throughput
func Run(ctx context.Context, cfg *config.Config, scrubRules []scrubber.ScrubRule) error {
	start := time.Now()

	// Create source client and container
	sourceClient, err := cosmos.NewClient(cfg.Source)
	if err != nil {
		return fmt.Errorf("creating source client: %w", err)
	}

	sourceContainer, err := cosmos.GetContainerClient(sourceClient, cfg.Source.Database, cfg.Source.Collection)
	if err != nil {
		return fmt.Errorf("getting source container: %w", err)
	}

	// Create target client
	targetClient, err := cosmos.NewClient(cfg.Target)
	if err != nil {
		return fmt.Errorf("creating target client: %w", err)
	}

	// Read source collection properties
	sourceProps, err := cosmos.ReadCollectionProperties(ctx, sourceContainer)
	if err != nil {
		return fmt.Errorf("reading source collection properties: %w", err)
	}

	// Determine partition key paths
	var partitionKeyPaths []string
	if cfg.Options.CopyPartitionKey && len(sourceProps.PartitionKeyDefinition.Paths) > 0 {
		partitionKeyPaths = sourceProps.PartitionKeyDefinition.Paths
		logger.Info().
			Strs("paths", partitionKeyPaths).
			Msg("copying partition key from source")
	} else {
		partitionKeyPaths = []string{"/id"}
		logger.Info().Msg("using default partition key /id")
	}

	pkPath := partitionKeyPaths[0]

	// Determine indexing policy
	var indexingPolicy = sourceProps.IndexingPolicy
	if !cfg.Options.CopyIndexingPolicy {
		indexingPolicy = nil
	}

	// Create target database + collection
	if err := cosmos.CreateDatabaseIfNotExists(ctx, targetClient, cfg.Target.Database); err != nil {
		return fmt.Errorf("creating target database: %w", err)
	}

	throughput := cfg.Performance.MigrationThroughputRU
	if cfg.Target.ThroughputRU > 0 {
		throughput = cfg.Target.ThroughputRU
	}

	if err := cosmos.CreateCollectionIfNotExists(ctx, targetClient, cfg.Target.Database, cfg.Target.Collection, partitionKeyPaths, indexingPolicy, throughput); err != nil {
		return fmt.Errorf("creating target collection: %w", err)
	}

	targetContainer, err := cosmos.GetContainerClient(targetClient, cfg.Target.Database, cfg.Target.Collection)
	if err != nil {
		return fmt.Errorf("getting target container: %w", err)
	}

	// Split scrub rules
	var noFilterRules, filteredRules []scrubber.ScrubRule
	if len(scrubRules) > 0 {
		noFilterRules, filteredRules = scrubber.SplitRules(scrubRules)
		logger.Info().
			Int("noFilter", len(noFilterRules)).
			Int("filtered", len(filteredRules)).
			Msg("scrub rules loaded")
	}

	// Copy documents
	if cfg.Options.CopyDocuments {
		if err := copyDocuments(ctx, sourceContainer, targetContainer, pkPath, cfg.Performance, noFilterRules); err != nil {
			return fmt.Errorf("copying documents: %w", err)
		}
	}

	// Run filtered scrub pass
	if cfg.Options.ScrubbingRequired && len(filteredRules) > 0 {
		logger.Info().Int("rules", len(filteredRules)).Msg("starting filtered scrub pass")
		if err := scrubber.RunFilteredScrub(ctx, targetContainer, filteredRules, pkPath, cfg.Performance.WriteConcurrency); err != nil {
			return fmt.Errorf("filtered scrub: %w", err)
		}
	}

	// Copy stored procedures
	if cfg.Options.CopyStoredProcedures {
		if err := cosmos.CopyStoredProcedures(ctx, cfg.Source, cfg.Target); err != nil {
			return fmt.Errorf("copying stored procedures: %w", err)
		}
	}

	// Copy UDFs
	if cfg.Options.CopyUDFs {
		if err := cosmos.CopyUDFs(ctx, cfg.Source, cfg.Target); err != nil {
			return fmt.Errorf("copying UDFs: %w", err)
		}
	}

	// Copy triggers
	if cfg.Options.CopyTriggers {
		if err := cosmos.CopyTriggers(ctx, cfg.Source, cfg.Target); err != nil {
			return fmt.Errorf("copying triggers: %w", err)
		}
	}

	// Scale down target throughput
	if cfg.Performance.RestThroughputRU > 0 {
		logger.Info().
			Int("ru", cfg.Performance.RestThroughputRU).
			Msg("scaling down target throughput")
		if err := cosmos.SetThroughput(ctx, targetContainer, cfg.Performance.RestThroughputRU); err != nil {
			logger.Warn().Err(err).Msg("failed to scale down target throughput")
		}
	}

	logger.Info().
		Dur("duration", time.Since(start)).
		Msg("migration complete")

	return nil
}

// copyDocuments reads documents from source in batches, applies no-filter scrub
// rules inline, and bulk-upserts to the target.
func copyDocuments(ctx context.Context, source, target *azcosmos.ContainerClient, pkPath string, perf config.Performance, noFilterRules []scrubber.ScrubRule) error {
	totalCount, err := cosmos.GetRecordCount(ctx, source)
	if err != nil {
		logger.Warn().Err(err).Msg("could not get source record count")
	} else {
		logger.Info().Int64("totalDocuments", totalCount).Msg("source document count")
	}

	docsCh, errCh := cosmos.ReadDocumentBatches(ctx, source, perf.ReadBatchSize)

	var totalRead, totalWritten int64

	for batch := range docsCh {
		totalRead += int64(len(batch))

		// Apply no-filter scrub rules inline
		if len(noFilterRules) > 0 {
			strDocs := make([]string, len(batch))
			for i, d := range batch {
				strDocs[i] = string(d)
			}
			for _, rule := range noFilterRules {
				strDocs, err = scrubber.ScrubDocuments(strDocs, rule)
				if err != nil {
					return fmt.Errorf("applying inline scrub rule %d: %w", rule.ID, err)
				}
			}
			for i, d := range strDocs {
				batch[i] = []byte(d)
			}
		}

		// Bulk upsert to target
		count, upsertErr := cosmos.BulkUpsert(ctx, target, batch, pkPath, perf.WriteConcurrency)
		totalWritten += count
		if upsertErr != nil {
			logger.Warn().
				Err(upsertErr).
				Int64("written", totalWritten).
				Msg("some documents failed during upsert")
		}

		logger.Info().
			Int64("read", totalRead).
			Int64("written", totalWritten).
			Msg("migration progress")
	}

	// Check for read errors
	if readErr := <-errCh; readErr != nil {
		return fmt.Errorf("reading documents: %w", readErr)
	}

	logger.Info().
		Int64("totalRead", totalRead).
		Int64("totalWritten", totalWritten).
		Msg("document copy complete")

	return nil
}
