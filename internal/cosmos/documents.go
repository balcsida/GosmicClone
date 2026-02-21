package cosmos

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/data/azcosmos"
	"github.com/GosmicClone/gosmicclone/internal/logger"
	"github.com/tidwall/gjson"
)

const maxRetryAttempts = 5

// ReadDocumentBatches reads all documents from a container and sends them as batches
// through the returned channel. Each batch is a slice of raw JSON documents.
// The channel is closed when all documents have been read or an error occurs.
// Errors are sent to the returned error channel.
func ReadDocumentBatches(ctx context.Context, container *azcosmos.ContainerClient, batchSize int) (<-chan [][]byte, <-chan error) {
	docsCh := make(chan [][]byte, 2)
	errCh := make(chan error, 1)

	go func() {
		defer close(docsCh)
		defer close(errCh)

		query := "SELECT * FROM c"
		pk := azcosmos.NewPartitionKeyBool(true)

		queryOpts := &azcosmos.QueryOptions{
			QueryParameters: []azcosmos.QueryParameter{},
		}

		pager := container.NewQueryItemsPager(query, pk, queryOpts)

		var totalRead int64
		for pager.More() {
			page, err := pager.NextPage(ctx)
			if err != nil {
				errCh <- fmt.Errorf("reading document page: %w", err)
				return
			}

			if len(page.Items) == 0 {
				continue
			}

			// Chunk the page items into batches of the requested size
			for i := 0; i < len(page.Items); i += batchSize {
				end := i + batchSize
				if end > len(page.Items) {
					end = len(page.Items)
				}

				batch := make([][]byte, end-i)
				copy(batch, page.Items[i:end])

				totalRead += int64(len(batch))

				select {
				case docsCh <- batch:
				case <-ctx.Done():
					errCh <- ctx.Err()
					return
				}
			}

			logger.Debug().
				Int64("totalRead", totalRead).
				Msg("read document batch from source")
		}

		logger.Info().
			Int64("totalDocuments", totalRead).
			Msg("finished reading all documents from source")
	}()

	return docsCh, errCh
}

// BulkUpsert concurrently upserts a batch of documents into the target container
// using a worker pool. It extracts the partition key from each document using the
// provided partition key path, and retries on HTTP 429 (Too Many Requests) with
// exponential backoff. Returns the count of successfully upserted documents and
// the first error encountered (if any).
func BulkUpsert(ctx context.Context, container *azcosmos.ContainerClient, docs [][]byte, pkPath string, concurrency int) (int64, error) {
	var successCount int64
	var firstErr error
	var errOnce sync.Once

	sem := make(chan struct{}, concurrency)
	var wg sync.WaitGroup

	for _, doc := range docs {
		wg.Add(1)
		sem <- struct{}{}

		go func(d []byte) {
			defer wg.Done()
			defer func() { <-sem }()

			pk, err := extractPartitionKey(d, pkPath)
			if err != nil {
				logger.Error().Err(err).Msg("failed to extract partition key from document")
				errOnce.Do(func() { firstErr = err })
				return
			}

			var lastErr error
			for attempt := 0; attempt < maxRetryAttempts; attempt++ {
				_, lastErr = container.UpsertItem(ctx, pk, d, nil)
				if lastErr == nil {
					atomic.AddInt64(&successCount, 1)
					return
				}

				var respErr *azcore.ResponseError
				if errors.As(lastErr, &respErr) && respErr.StatusCode == http.StatusTooManyRequests {
					backoff := time.Duration(attempt+1) * time.Second
					logger.Warn().
						Int("attempt", attempt+1).
						Dur("backoff", backoff).
						Msg("received 429, backing off before retry")

					select {
					case <-time.After(backoff):
						continue
					case <-ctx.Done():
						errOnce.Do(func() { firstErr = ctx.Err() })
						return
					}
				}

				// Non-retryable error, stop retrying
				break
			}

			if lastErr != nil {
				logger.Error().Err(lastErr).Msg("failed to upsert document after retries")
				errOnce.Do(func() { firstErr = lastErr })
			}
		}(doc)
	}

	wg.Wait()
	return successCount, firstErr
}

// ReadDocuments reads all documents from a container matching the given query.
// It collects all pages into a single slice and returns them. Used for filtered
// scrub queries where the full set is needed in memory.
func ReadDocuments(ctx context.Context, container *azcosmos.ContainerClient, query string, pkPath string) ([][]byte, error) {
	pk := azcosmos.NewPartitionKeyBool(true)
	queryOpts := &azcosmos.QueryOptions{
		QueryParameters: []azcosmos.QueryParameter{},
	}

	pager := container.NewQueryItemsPager(query, pk, queryOpts)

	var allDocs [][]byte
	for pager.More() {
		page, err := pager.NextPage(ctx)
		if err != nil {
			return nil, fmt.Errorf("reading documents page: %w", err)
		}
		allDocs = append(allDocs, page.Items...)
	}

	logger.Info().
		Int("count", len(allDocs)).
		Str("query", query).
		Msg("read documents")

	return allDocs, nil
}

// extractPartitionKey extracts the partition key value from a JSON document
// using the given partition key path (e.g., "/partitionKey" or "/address/zipCode").
// It returns the appropriate azcosmos.PartitionKey based on the JSON value type.
func extractPartitionKey(doc []byte, pkPath string) (azcosmos.PartitionKey, error) {
	// Convert Cosmos DB partition key path to gjson path format:
	// "/partitionKey" -> "partitionKey"
	// "/address/zipCode" -> "address.zipCode"
	path := strings.TrimPrefix(pkPath, "/")
	path = strings.ReplaceAll(path, "/", ".")

	result := gjson.GetBytes(doc, path)
	if !result.Exists() {
		return azcosmos.PartitionKey{}, fmt.Errorf("partition key path %q not found in document", pkPath)
	}

	switch result.Type {
	case gjson.String:
		return azcosmos.NewPartitionKeyString(result.Str), nil
	case gjson.Number:
		return azcosmos.NewPartitionKeyNumber(result.Num), nil
	case gjson.True, gjson.False:
		return azcosmos.NewPartitionKeyBool(result.Bool()), nil
	default:
		return azcosmos.NewPartitionKeyString(result.String()), nil
	}
}
