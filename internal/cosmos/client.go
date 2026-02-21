package cosmos

import (
	"fmt"

	"github.com/Azure/azure-sdk-for-go/sdk/data/azcosmos"
	"github.com/GosmicClone/gosmicclone/internal/config"
)

// NewClient creates a new Cosmos DB client from the given endpoint configuration.
func NewClient(endpoint config.CosmosEndpoint) (*azcosmos.Client, error) {
	cred, err := azcosmos.NewKeyCredential(endpoint.Key)
	if err != nil {
		return nil, fmt.Errorf("creating key credential: %w", err)
	}

	client, err := azcosmos.NewClientWithKey(endpoint.Endpoint, cred, nil)
	if err != nil {
		return nil, fmt.Errorf("creating cosmos client: %w", err)
	}

	return client, nil
}

// GetContainerClient returns a container client for the specified database and collection.
func GetContainerClient(client *azcosmos.Client, database, collection string) (*azcosmos.ContainerClient, error) {
	container, err := client.NewContainer(database, collection)
	if err != nil {
		return nil, fmt.Errorf("creating container client for %s/%s: %w", database, collection, err)
	}

	return container, nil
}

// GetDatabaseClient returns a database client for the specified database.
func GetDatabaseClient(client *azcosmos.Client, database string) (*azcosmos.DatabaseClient, error) {
	db, err := client.NewDatabase(database)
	if err != nil {
		return nil, fmt.Errorf("creating database client for %s: %w", database, err)
	}

	return db, nil
}
