package cosmos

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"

	"github.com/GosmicClone/gosmicclone/internal/config"
	"github.com/GosmicClone/gosmicclone/internal/logger"
)

// StoredProcedure represents a Cosmos DB stored procedure.
type StoredProcedure struct {
	ID   string `json:"id"`
	Body string `json:"body"`
}

// UDF represents a Cosmos DB user-defined function.
type UDF struct {
	ID   string `json:"id"`
	Body string `json:"body"`
}

// Trigger represents a Cosmos DB trigger.
type Trigger struct {
	ID               string `json:"id"`
	Body             string `json:"body"`
	TriggerType      int    `json:"triggerType"`
	TriggerOperation int    `json:"triggerOperation"`
}

type sprocListResponse struct {
	StoredProcedures []StoredProcedure `json:"StoredProcedures"`
}

type udfListResponse struct {
	UserDefinedFunctions []UDF `json:"UserDefinedFunctions"`
}

type triggerListResponse struct {
	Triggers []Trigger `json:"Triggers"`
}

// cosmosRESTRequest performs an authenticated HTTP request against the Cosmos DB REST API.
// It handles auth token generation, request construction, and response parsing.
// HTTP 409 Conflict responses are treated as success (resource already exists).
func cosmosRESTRequest(ctx context.Context, method, endpoint, key, resourceType, resourceLink string, body interface{}) ([]byte, error) {
	requestURL := fmt.Sprintf("%s/%s", strings.TrimRight(endpoint, "/"), resourceLink)

	date := FormatDate()

	authToken, err := GenerateAuthToken(method, resourceType, strings.ToLower(resourceLink), date, key)
	if err != nil {
		return nil, fmt.Errorf("generating auth token: %w", err)
	}

	var reqBody io.Reader
	if body != nil {
		jsonBody, err := json.Marshal(body)
		if err != nil {
			return nil, fmt.Errorf("marshalling request body: %w", err)
		}
		reqBody = bytes.NewReader(jsonBody)
	}

	req, err := http.NewRequestWithContext(ctx, method, requestURL, reqBody)
	if err != nil {
		return nil, fmt.Errorf("creating HTTP request: %w", err)
	}

	req.Header.Set("Authorization", authToken)
	req.Header.Set("x-ms-date", date)
	req.Header.Set("x-ms-version", "2018-12-31")
	req.Header.Set("Content-Type", "application/json")

	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("executing HTTP request: %w", err)
	}
	defer resp.Body.Close()

	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("reading response body: %w", err)
	}

	if resp.StatusCode == http.StatusConflict {
		return respBody, nil
	}

	if resp.StatusCode >= 400 {
		return nil, fmt.Errorf("REST API error %d: %s", resp.StatusCode, string(respBody))
	}

	return respBody, nil
}

// CopyStoredProcedures copies all stored procedures from the source collection
// to the target collection. Existing stored procedures on the target are skipped.
func CopyStoredProcedures(ctx context.Context, source, target config.CosmosEndpoint) error {
	sourceLink := fmt.Sprintf("dbs/%s/colls/%s/sprocs", source.Database, source.Collection)
	targetLink := fmt.Sprintf("dbs/%s/colls/%s/sprocs", target.Database, target.Collection)

	logger.Info().
		Str("source", fmt.Sprintf("%s/%s", source.Database, source.Collection)).
		Str("target", fmt.Sprintf("%s/%s", target.Database, target.Collection)).
		Msg("copying stored procedures")

	sourceData, err := cosmosRESTRequest(ctx, "GET", source.Endpoint, source.Key, "sprocs", sourceLink, nil)
	if err != nil {
		return fmt.Errorf("listing source stored procedures: %w", err)
	}

	var sourceList sprocListResponse
	if err := json.Unmarshal(sourceData, &sourceList); err != nil {
		return fmt.Errorf("unmarshalling source stored procedures: %w", err)
	}

	targetData, err := cosmosRESTRequest(ctx, "GET", target.Endpoint, target.Key, "sprocs", targetLink, nil)
	if err != nil {
		return fmt.Errorf("listing target stored procedures: %w", err)
	}

	var targetList sprocListResponse
	if err := json.Unmarshal(targetData, &targetList); err != nil {
		return fmt.Errorf("unmarshalling target stored procedures: %w", err)
	}

	targetIDs := make(map[string]struct{}, len(targetList.StoredProcedures))
	for _, sp := range targetList.StoredProcedures {
		targetIDs[sp.ID] = struct{}{}
	}

	copiedCount := 0
	for _, sp := range sourceList.StoredProcedures {
		if _, exists := targetIDs[sp.ID]; exists {
			logger.Debug().
				Str("id", sp.ID).
				Msg("stored procedure already exists on target, skipping")
			continue
		}

		_, err := cosmosRESTRequest(ctx, "POST", target.Endpoint, target.Key, "sprocs", targetLink, sp)
		if err != nil {
			return fmt.Errorf("creating stored procedure %s on target: %w", sp.ID, err)
		}

		copiedCount++
		logger.Info().
			Str("id", sp.ID).
			Msg("copied stored procedure")
	}

	logger.Info().
		Int("total", len(sourceList.StoredProcedures)).
		Int("copied", copiedCount).
		Int("skipped", len(sourceList.StoredProcedures)-copiedCount).
		Msg("finished copying stored procedures")

	return nil
}

// CopyUDFs copies all user-defined functions from the source collection
// to the target collection. Existing UDFs on the target are skipped.
func CopyUDFs(ctx context.Context, source, target config.CosmosEndpoint) error {
	sourceLink := fmt.Sprintf("dbs/%s/colls/%s/udfs", source.Database, source.Collection)
	targetLink := fmt.Sprintf("dbs/%s/colls/%s/udfs", target.Database, target.Collection)

	logger.Info().
		Str("source", fmt.Sprintf("%s/%s", source.Database, source.Collection)).
		Str("target", fmt.Sprintf("%s/%s", target.Database, target.Collection)).
		Msg("copying user-defined functions")

	sourceData, err := cosmosRESTRequest(ctx, "GET", source.Endpoint, source.Key, "udfs", sourceLink, nil)
	if err != nil {
		return fmt.Errorf("listing source UDFs: %w", err)
	}

	var sourceList udfListResponse
	if err := json.Unmarshal(sourceData, &sourceList); err != nil {
		return fmt.Errorf("unmarshalling source UDFs: %w", err)
	}

	targetData, err := cosmosRESTRequest(ctx, "GET", target.Endpoint, target.Key, "udfs", targetLink, nil)
	if err != nil {
		return fmt.Errorf("listing target UDFs: %w", err)
	}

	var targetList udfListResponse
	if err := json.Unmarshal(targetData, &targetList); err != nil {
		return fmt.Errorf("unmarshalling target UDFs: %w", err)
	}

	targetIDs := make(map[string]struct{}, len(targetList.UserDefinedFunctions))
	for _, udf := range targetList.UserDefinedFunctions {
		targetIDs[udf.ID] = struct{}{}
	}

	copiedCount := 0
	for _, udf := range sourceList.UserDefinedFunctions {
		if _, exists := targetIDs[udf.ID]; exists {
			logger.Debug().
				Str("id", udf.ID).
				Msg("UDF already exists on target, skipping")
			continue
		}

		_, err := cosmosRESTRequest(ctx, "POST", target.Endpoint, target.Key, "udfs", targetLink, udf)
		if err != nil {
			return fmt.Errorf("creating UDF %s on target: %w", udf.ID, err)
		}

		copiedCount++
		logger.Info().
			Str("id", udf.ID).
			Msg("copied UDF")
	}

	logger.Info().
		Int("total", len(sourceList.UserDefinedFunctions)).
		Int("copied", copiedCount).
		Int("skipped", len(sourceList.UserDefinedFunctions)-copiedCount).
		Msg("finished copying UDFs")

	return nil
}

// CopyTriggers copies all triggers from the source collection
// to the target collection. Existing triggers on the target are skipped.
func CopyTriggers(ctx context.Context, source, target config.CosmosEndpoint) error {
	sourceLink := fmt.Sprintf("dbs/%s/colls/%s/triggers", source.Database, source.Collection)
	targetLink := fmt.Sprintf("dbs/%s/colls/%s/triggers", target.Database, target.Collection)

	logger.Info().
		Str("source", fmt.Sprintf("%s/%s", source.Database, source.Collection)).
		Str("target", fmt.Sprintf("%s/%s", target.Database, target.Collection)).
		Msg("copying triggers")

	sourceData, err := cosmosRESTRequest(ctx, "GET", source.Endpoint, source.Key, "triggers", sourceLink, nil)
	if err != nil {
		return fmt.Errorf("listing source triggers: %w", err)
	}

	var sourceList triggerListResponse
	if err := json.Unmarshal(sourceData, &sourceList); err != nil {
		return fmt.Errorf("unmarshalling source triggers: %w", err)
	}

	targetData, err := cosmosRESTRequest(ctx, "GET", target.Endpoint, target.Key, "triggers", targetLink, nil)
	if err != nil {
		return fmt.Errorf("listing target triggers: %w", err)
	}

	var targetList triggerListResponse
	if err := json.Unmarshal(targetData, &targetList); err != nil {
		return fmt.Errorf("unmarshalling target triggers: %w", err)
	}

	targetIDs := make(map[string]struct{}, len(targetList.Triggers))
	for _, t := range targetList.Triggers {
		targetIDs[t.ID] = struct{}{}
	}

	copiedCount := 0
	for _, t := range sourceList.Triggers {
		if _, exists := targetIDs[t.ID]; exists {
			logger.Debug().
				Str("id", t.ID).
				Msg("trigger already exists on target, skipping")
			continue
		}

		_, err := cosmosRESTRequest(ctx, "POST", target.Endpoint, target.Key, "triggers", targetLink, t)
		if err != nil {
			return fmt.Errorf("creating trigger %s on target: %w", t.ID, err)
		}

		copiedCount++
		logger.Info().
			Str("id", t.ID).
			Int("triggerType", t.TriggerType).
			Int("triggerOperation", t.TriggerOperation).
			Msg("copied trigger")
	}

	logger.Info().
		Int("total", len(sourceList.Triggers)).
		Int("copied", copiedCount).
		Int("skipped", len(sourceList.Triggers)-copiedCount).
		Msg("finished copying triggers")

	return nil
}
