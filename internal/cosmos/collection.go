package cosmos

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/data/azcosmos"
	"github.com/GosmicClone/gosmicclone/internal/logger"
)

// ReadCollectionProperties reads the container properties including partition key
// definition and indexing policy from the given container client.
func ReadCollectionProperties(ctx context.Context, containerClient *azcosmos.ContainerClient) (*azcosmos.ContainerProperties, error) {
	resp, err := containerClient.Read(ctx, nil)
	if err != nil {
		return nil, fmt.Errorf("reading collection properties: %w", err)
	}

	logger.Info().
		Str("collection", resp.ContainerProperties.ID).
		Msg("read collection properties successfully")

	return resp.ContainerProperties, nil
}

// CreateDatabaseIfNotExists creates a database on the target Cosmos DB account.
// If the database already exists (HTTP 409 Conflict), the error is silently ignored.
func CreateDatabaseIfNotExists(ctx context.Context, client *azcosmos.Client, dbName string) error {
	dbProps := azcosmos.DatabaseProperties{
		ID: dbName,
	}

	_, err := client.CreateDatabase(ctx, dbProps, nil)
	if err != nil {
		var respErr *azcore.ResponseError
		if errors.As(err, &respErr) && respErr.StatusCode == http.StatusConflict {
			logger.Info().
				Str("database", dbName).
				Msg("database already exists, skipping creation")
			return nil
		}
		return fmt.Errorf("creating database %s: %w", dbName, err)
	}

	logger.Info().
		Str("database", dbName).
		Msg("database created successfully")

	return nil
}

// CreateCollectionIfNotExists creates a collection on the target Cosmos DB account
// with the specified partition key paths, indexing policy, and optional throughput.
// If the collection already exists (HTTP 409 Conflict), the error is silently ignored.
func CreateCollectionIfNotExists(
	ctx context.Context,
	client *azcosmos.Client,
	database string,
	collection string,
	partitionKeyPaths []string,
	indexingPolicy *azcosmos.IndexingPolicy,
	throughputRU int,
) error {
	containerProps := azcosmos.ContainerProperties{
		ID: collection,
		PartitionKeyDefinition: azcosmos.PartitionKeyDefinition{
			Paths: partitionKeyPaths,
			Kind:  azcosmos.PartitionKeyKindHash,
		},
	}

	if indexingPolicy != nil {
		containerProps.IndexingPolicy = indexingPolicy
	}

	db, err := client.NewDatabase(database)
	if err != nil {
		return fmt.Errorf("getting database client for %s: %w", database, err)
	}

	var createOpts *azcosmos.CreateContainerOptions
	if throughputRU > 0 {
		tp := azcosmos.NewManualThroughputProperties(int32(throughputRU))
		createOpts = &azcosmos.CreateContainerOptions{
			ThroughputProperties: &tp,
		}
	}

	_, err = db.CreateContainer(ctx, containerProps, createOpts)
	if err != nil {
		var respErr *azcore.ResponseError
		if errors.As(err, &respErr) && respErr.StatusCode == http.StatusConflict {
			logger.Info().
				Str("database", database).
				Str("collection", collection).
				Msg("collection already exists, skipping creation")
			return nil
		}
		return fmt.Errorf("creating collection %s/%s: %w", database, collection, err)
	}

	logger.Info().
		Str("database", database).
		Str("collection", collection).
		Int("throughputRU", throughputRU).
		Msg("collection created successfully")

	return nil
}

// GetRecordCount executes a COUNT query against the collection and returns
// the total number of documents.
func GetRecordCount(ctx context.Context, container *azcosmos.ContainerClient) (int64, error) {
	query := "SELECT VALUE COUNT(1) FROM c"
	pk := azcosmos.NewPartitionKeyBool(true)

	queryOpts := &azcosmos.QueryOptions{
		QueryParameters: []azcosmos.QueryParameter{},
	}

	pager := container.NewQueryItemsPager(query, pk, queryOpts)

	var totalCount int64

	for pager.More() {
		page, err := pager.NextPage(ctx)
		if err != nil {
			return 0, fmt.Errorf("querying record count: %w", err)
		}

		for _, item := range page.Items {
			var count int64
			if err := json.Unmarshal(item, &count); err != nil {
				return 0, fmt.Errorf("unmarshalling count result: %w", err)
			}
			totalCount += count
		}
	}

	logger.Info().
		Int64("count", totalCount).
		Msg("retrieved record count")

	return totalCount, nil
}

// SetThroughput adjusts the manual throughput (RU/s) for the given container.
func SetThroughput(ctx context.Context, container *azcosmos.ContainerClient, throughputRU int) error {
	tp := azcosmos.NewManualThroughputProperties(int32(throughputRU))

	_, err := container.ReplaceThroughput(ctx, tp, nil)
	if err != nil {
		return fmt.Errorf("setting throughput to %d RU/s: %w", throughputRU, err)
	}

	logger.Info().
		Int("throughputRU", throughputRU).
		Msg("throughput updated successfully")

	return nil
}
