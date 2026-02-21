package scrubber

import (
	"context"
	"fmt"
	"strings"

	"github.com/Azure/azure-sdk-for-go/sdk/data/azcosmos"
	"github.com/GosmicClone/gosmicclone/internal/cosmos"
	"github.com/GosmicClone/gosmicclone/internal/logger"
)

// RunFilteredScrub applies filtered scrub rules to documents already present
// in the target collection.  Rules are grouped by their Filter predicate so
// that a single query can fetch all documents that match a given filter.  For
// each group the matching documents are read, every rule in the group is
// applied in sequence, and the modified documents are bulk-upserted back.
func RunFilteredScrub(ctx context.Context, container *azcosmos.ContainerClient, rules []ScrubRule, pkPath string, concurrency int) error {
	grouped := groupByFilter(rules)

	for filter, filterRules := range grouped {
		query := "SELECT * FROM c WHERE " + filter

		logger.Info().
			Str("filter", filter).
			Int("rules", len(filterRules)).
			Msg("applying filtered scrub rules")

		docs, err := cosmos.ReadDocuments(ctx, container, query, pkPath)
		if err != nil {
			return fmt.Errorf("querying documents for filter %q: %w", filter, err)
		}

		if len(docs) == 0 {
			logger.Info().
				Str("filter", filter).
				Msg("no documents matched filter, skipping")
			continue
		}

		// Convert raw bytes to strings for the scrubbing engine.
		strDocs := make([]string, len(docs))
		for i, d := range docs {
			strDocs[i] = string(d)
		}

		// Apply each rule in the group sequentially.
		for _, rule := range filterRules {
			strDocs, err = ScrubDocuments(strDocs, rule)
			if err != nil {
				return fmt.Errorf("applying rule %d to filter %q: %w", rule.ID, filter, err)
			}
		}

		// Convert back to byte slices for bulk upsert.
		byteDocs := make([][]byte, len(strDocs))
		for i, d := range strDocs {
			byteDocs[i] = []byte(d)
		}

		// Upsert modified documents back to the target collection.
		count, err := cosmos.BulkUpsert(ctx, container, byteDocs, pkPath, concurrency)
		if err != nil {
			logger.Warn().
				Err(err).
				Str("filter", filter).
				Msg("some documents failed during filtered scrub upsert")
		}

		logger.Info().
			Int64("updated", count).
			Str("filter", filter).
			Msg("filtered scrub complete")
	}

	return nil
}

// groupByFilter collects scrub rules into groups keyed by their (trimmed)
// filter predicate so that all rules sharing the same WHERE clause are
// evaluated against the same set of documents.
func groupByFilter(rules []ScrubRule) map[string][]ScrubRule {
	grouped := make(map[string][]ScrubRule)
	for _, r := range rules {
		filter := strings.TrimSpace(r.Filter)
		grouped[filter] = append(grouped[filter], r)
	}
	return grouped
}
