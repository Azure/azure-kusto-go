// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

// Package e2ehelpers provides REST utilities for E2E tests, not SDK applications.
package e2ehelpers

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
)

type TokenProvider = func(context.Context) (string, error)

type Client struct {
	endpoint string
	database string
	http     *http.Client
	token    TokenProvider
}

type Table struct {
	Columns []struct{ ColumnName string }
	Rows    [][]json.RawMessage
}

func NewClient(endpoint, database string, httpClient *http.Client, token TokenProvider) (*Client, error) {
	endpoint, err := validateEndpoint(endpoint)
	if err != nil {
		return nil, err
	}
	if strings.TrimSpace(database) == "" || token == nil {
		return nil, fmt.Errorf("E2E REST client requires a database and token provider")
	}
	if httpClient == nil {
		httpClient = &http.Client{Timeout: 30 * time.Second}
	}
	return &Client{endpoint: endpoint, database: database, http: httpClient, token: token}, nil
}

func validateEndpoint(endpoint string) (string, error) {
	u, err := url.Parse(endpoint)
	if err != nil {
		return "", fmt.Errorf("invalid E2E engine URL: %w", err)
	}
	loopback := u.Hostname() == "localhost" || net.ParseIP(u.Hostname()).IsLoopback()
	if u.Host == "" || (u.Scheme != "https" && !(u.Scheme == "http" && loopback)) ||
		u.User != nil || u.RawQuery != "" || u.Fragment != "" || (u.Path != "" && u.Path != "/") {
		return "", fmt.Errorf("E2E engine URL must be an HTTPS origin (HTTP is allowed on loopback)")
	}
	return strings.TrimRight(endpoint, "/"), nil
}

func (c *Client) Management(ctx context.Context, command string) ([]Table, error) {
	return c.execute(ctx, "/v1/rest/mgmt", command)
}

func (c *Client) Query(ctx context.Context, query string) ([]Table, error) {
	return c.execute(ctx, "/v1/rest/query", query)
}

func (c *Client) execute(ctx context.Context, path, statement string) ([]Table, error) {
	body, err := json.Marshal(struct {
		Database   string                       `json:"db"`
		Statement  string                       `json:"csl"`
		Properties map[string]map[string]string `json:"properties"`
	}{
		Database: c.database, Statement: statement,
		Properties: map[string]map[string]string{"Options": {"query_results_cache_max_age": "00:00:00"}},
	})
	if err != nil {
		return nil, fmt.Errorf("encoding E2E REST request: %w", err)
	}
	token, err := c.token(ctx)
	if err != nil {
		return nil, fmt.Errorf("acquiring E2E token: %w", err)
	}
	if token == "" {
		return nil, fmt.Errorf("E2E token provider returned an empty token")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.endpoint+path, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	req.Header.Set("x-ms-client-request-id", "GoSDK.E2E;"+uuid.NewString())
	response, err := c.http.Do(req)
	if err != nil {
		return nil, fmt.Errorf("E2E REST %s: %w", path, err)
	}
	data, err := readResponse(response)
	if err != nil {
		return nil, err
	}
	return decodeResponse(data)
}

const maxResponseBytes = 8 * 1024 * 1024

func readResponse(response *http.Response) ([]byte, error) {
	defer response.Body.Close()
	data, err := io.ReadAll(io.LimitReader(response.Body, maxResponseBytes+1))
	if err != nil {
		return nil, fmt.Errorf("reading E2E REST response: %w", err)
	}
	if len(data) > maxResponseBytes {
		return nil, fmt.Errorf("E2E REST response exceeds %d bytes", maxResponseBytes)
	}
	if response.StatusCode < 200 || response.StatusCode >= 300 {
		return nil, fmt.Errorf("E2E REST HTTP %d: %s", response.StatusCode, data)
	}
	return data, nil
}

func decodeResponse(data []byte) ([]Table, error) {
	var response struct {
		Tables     []Table
		Error      json.RawMessage
		Exceptions []json.RawMessage
	}
	if err := json.Unmarshal(data, &response); err != nil {
		return nil, fmt.Errorf("decoding E2E REST response: %w", err)
	}
	if (len(response.Error) > 0 && string(response.Error) != "null") || len(response.Exceptions) > 0 {
		return nil, fmt.Errorf("E2E REST service error: %s %s", response.Error, response.Exceptions)
	}
	if len(response.Tables) == 0 {
		return nil, fmt.Errorf("E2E REST response contains no tables")
	}
	for _, table := range response.Tables {
		if len(table.Columns) == 0 {
			return nil, fmt.Errorf("E2E REST result table has no columns")
		}
		for _, row := range table.Rows {
			if len(row) != len(table.Columns) {
				return nil, fmt.Errorf("E2E REST row has %d values for %d columns", len(row), len(table.Columns))
			}
		}
	}
	if len(response.Tables) == 1 {
		return response.Tables, nil
	}
	// V1 responses end with a table of contents describing results and status.
	last := response.Tables[len(response.Tables)-1]
	if columnIndex(last, "Ordinal") < 0 || columnIndex(last, "Kind") < 0 {
		return nil, fmt.Errorf("E2E REST response is missing its table of contents")
	}
	index, err := decodeRows[struct {
		Ordinal *int
		Kind    string
	}](last)
	if err != nil {
		return nil, err
	}
	var results []Table
	seen := make(map[int]bool)
	for _, entry := range index {
		if entry.Ordinal == nil || *entry.Ordinal < 0 || *entry.Ordinal >= len(response.Tables)-1 || seen[*entry.Ordinal] {
			return nil, fmt.Errorf("E2E REST response has an invalid table ordinal")
		}
		seen[*entry.Ordinal] = true
		table := response.Tables[*entry.Ordinal]
		switch entry.Kind {
		case "QueryResult":
			results = append(results, table)
		case "QueryStatus":
			column := columnIndex(table, "StatusCode")
			if column < 0 {
				return nil, fmt.Errorf("E2E REST query status has no StatusCode")
			}
			for _, row := range table.Rows {
				var status *int64
				if err := json.Unmarshal(row[column], &status); err != nil {
					return nil, fmt.Errorf("decoding E2E REST query status: %w", err)
				}
				if status == nil || *status != 0 {
					return nil, fmt.Errorf("E2E REST query reported failure: %s", row)
				}
			}
		}
	}
	if len(seen) != len(response.Tables)-1 || len(results) == 0 {
		return nil, fmt.Errorf("E2E REST table of contents is incomplete or contains no results")
	}
	return results, nil
}

func columnIndex(table Table, name string) int {
	for i, column := range table.Columns {
		if column.ColumnName == name {
			return i
		}
	}
	return -1
}

// Rows decodes a single result table into structs with matching JSON field names.
func Rows[T any](tables []Table) ([]T, error) {
	if len(tables) != 1 {
		return nil, fmt.Errorf("expected one E2E result table, got %d", len(tables))
	}
	return decodeRows[T](tables[0])
}

func decodeRows[T any](table Table) ([]T, error) {
	var results []T
	for _, row := range table.Rows {
		if len(row) != len(table.Columns) {
			return nil, fmt.Errorf("E2E REST row/column length mismatch")
		}
		fields := make(map[string]json.RawMessage, len(row))
		for i, column := range table.Columns {
			if _, duplicate := fields[column.ColumnName]; duplicate {
				return nil, fmt.Errorf("duplicate E2E result column %q", column.ColumnName)
			}
			fields[column.ColumnName] = row[i]
		}
		data, err := json.Marshal(fields)
		if err != nil {
			return nil, err
		}
		var value T
		if err := json.Unmarshal(data, &value); err != nil {
			return nil, fmt.Errorf("decoding E2E result row: %w", err)
		}
		results = append(results, value)
	}
	return results, nil
}

func QuoteIdentifier(name string) string {
	return "[" + strconv.Quote(name) + "]"
}

func (c *Client) CreateTable(ctx context.Context, name, schema string, streaming bool) error {
	if strings.TrimSpace(name) == "" || strings.TrimSpace(schema) == "" {
		return fmt.Errorf("E2E table name and schema must be nonempty")
	}
	table := QuoteIdentifier(name)
	commands := []string{".create table " + table + " " + schema}
	if streaming {
		commands = append(commands,
			".alter table "+table+" policy streamingingestion enable",
			".clear database cache streamingingestion schema",
		)
	}
	for _, command := range commands {
		if _, err := c.Management(ctx, command); err != nil {
			return fmt.Errorf("creating E2E table %q: %w", name, err)
		}
	}
	return nil
}

// DropTable also checks the table catalog so cleanup cannot silently succeed.
func (c *Client) DropTable(ctx context.Context, name string) error {
	if strings.TrimSpace(name) == "" {
		return fmt.Errorf("E2E table name must be nonempty")
	}
	if _, err := c.Management(ctx, ".drop table "+QuoteIdentifier(name)+" ifexists"); err != nil {
		return err
	}
	result, err := c.Management(ctx, ".show tables | where TableName == "+strconv.Quote(name)+" | count")
	if err != nil {
		return fmt.Errorf("verifying E2E table cleanup: %w", err)
	}
	counts, err := Rows[struct{ Count *int64 }](result)
	if err != nil {
		return err
	}
	if len(counts) != 1 || counts[0].Count == nil || *counts[0].Count != 0 {
		return fmt.Errorf("E2E table %q deletion was not confirmed", name)
	}
	return nil
}
