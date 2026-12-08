// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package etoe

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"os"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"

	"github.com/Azure/azure-kusto-go/azkustodata"
	"github.com/Azure/azure-kusto-go/azkustodata/kql"
	"github.com/Azure/azure-kusto-go/azkustoingestv2"
	"github.com/Azure/azure-kusto-go/azkustoingestv2/ingestoptions"
)

func TestQueuedIngestion(t *testing.T) {
	env := newEnvironment(t, false)
	client, err := azkustoingestv2.NewQueuedClient(env.dmURL, env.options...)
				if err != nil {
		t.Fatal(err)
	}
	env.ingestAndVerify(t, client, ingestoptions.IngestKindQueued)
			}

func TestStreamingIngestion(t *testing.T) {
	env := newEnvironment(t, true)
	client, err := azkustoingestv2.NewStreamingClient(env.engineURL, env.options...)
			if err != nil {
		t.Fatal(err)
			}
	env.ingestAndVerify(t, client, ingestoptions.IngestKindStreaming)
			}

func TestManagedStreamingIngestion(t *testing.T) {
	for _, fallback := range []bool{false, true} {
		name := "Streaming"
		if fallback {
			name = "QueuedFallback"
		}
		t.Run(name, func(t *testing.T) {
			env := newEnvironment(t, true)
			wantKind := ingestoptions.IngestKindStreaming
			transport := &streamingFailureTransport{base: http.DefaultTransport}
			if fallback {
				wantKind = ingestoptions.IngestKindQueued
				env.options = append(env.options, azkustoingestv2.WithHTTPClient(&http.Client{
					Transport: transport,
					Timeout:   30 * time.Second,
				}))
			}
			client, err := azkustoingestv2.NewManagedStreamingClient(env.dmURL, env.engineURL, env.options...)
	if err != nil {
				t.Fatal(err)
	}
			env.ingestAndVerify(t, client, wantKind)
			if fallback {
				wantAttempts := int32(len(ingestoptions.ManagedStreamingRetryDelays))
				if got := transport.attempts.Load(); got != wantAttempts {
					t.Fatalf("streaming attempts = %d, want %d before queued fallback", got, wantAttempts)
			}
			}
		})
	}
}

type environment struct {
	ctx         context.Context
	engineURL   string
	dmURL       string
	database    string
	table       string
	queryClient *azkustodata.Client
	options     []azkustoingestv2.ClientOption
	}

func newEnvironment(t *testing.T, streaming bool) *environment {
	t.Helper()
	if testing.Short() {
		t.Skip("E2E tests disabled in short mode")
	}
	engineURL, database := os.Getenv("ENGINE_CONNECTION_STRING"), os.Getenv("TEST_DATABASE")
	if engineURL == "" && database == "" {
		t.Skip("set ENGINE_CONNECTION_STRING and TEST_DATABASE to run E2E tests")
	}
	if engineURL == "" || database == "" {
		t.Fatal("ENGINE_CONNECTION_STRING and TEST_DATABASE must both be set")
	}
	dmURL := os.Getenv("DM_CONNECTION_STRING")
	if dmURL == "" {
		// The client corrects the engine URL to its ingestion endpoint.
		dmURL = engineURL
	}
	kcsb := azkustodata.NewConnectionStringBuilder(engineURL)
	clientID, secret, tenantID := os.Getenv("AZURE_CLIENT_ID"), os.Getenv("AZURE_CLIENT_SECRET"), os.Getenv("AZURE_TENANT_ID")
	switch {
	case os.Getenv("KUSTO_ACCESS_TOKEN") != "":
		kcsb = kcsb.WithApplicationToken("", os.Getenv("KUSTO_ACCESS_TOKEN"))
	case clientID != "" && secret != "" && tenantID != "":
		kcsb = kcsb.WithAadAppKey(clientID, secret, tenantID)
	default:
		kcsb = kcsb.WithAzCli()
	}
	queryClient, err := azkustodata.New(kcsb)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := queryClient.Close(); err != nil {
			t.Errorf("closing query client: %v", err)
				}
	})
	provider := queryClient.Auth().TokenProvider
	provider.SetHttp(queryClient.HttpClient())
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	t.Cleanup(cancel)
	env := &environment{
		ctx:         ctx,
		engineURL:   engineURL,
		dmURL:       dmURL,
		database:    database,
		table:       "goe2e_v2_" + strings.ReplaceAll(uuid.NewString(), "-", ""),
		queryClient: queryClient,
		options: []azkustoingestv2.ClientOption{
			azkustoingestv2.WithTokenProvider(func(ctx context.Context) (string, error) {
				token, _, err := provider.AcquireToken(ctx)
				return token, err
			}),
			azkustoingestv2.WithDefaultDatabase(database),
		},
	}
	env.options = append(env.options, azkustoingestv2.WithDefaultTable(env.table))
	t.Cleanup(func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
			defer cancel()
		drop := kql.New(".drop table ").AddTable(env.table).AddLiteral(" ifexists")
		if _, err := queryClient.Mgmt(cleanupCtx, database, drop); err != nil {
			t.Errorf("dropping E2E table %s: %v", env.table, err)
			return
			}
		check := kql.New(".show tables | where TableName == ").AddString(env.table).AddLiteral(" | count")
		result, err := queryClient.Mgmt(cleanupCtx, database, check)
				if err != nil {
			t.Errorf("verifying E2E table cleanup: %v", err)
					return
				}
		var counts []int64
		for _, table := range result.Tables() {
			if !table.IsPrimaryResult() {
				continue
				}
			for _, row := range table.Rows() {
				var value struct{ Count int64 }
				if err := row.ToStruct(&value); err != nil {
					t.Errorf("decoding E2E table cleanup result: %v", err)
				return
			}
				counts = append(counts, value.Count)
	}
}
		if len(counts) != 1 || counts[0] != 0 {
			t.Errorf("E2E table %s still exists after cleanup", env.table)
	}
	})
	commands := []*kql.Builder{
		kql.New(".create table ").AddTable(env.table).AddLiteral(" (ID:int, Value:string)"),
	}
	if streaming {
		commands = append(commands,
			kql.New(".alter table ").AddTable(env.table).AddLiteral(" policy streamingingestion enable"),
			kql.New(".clear database cache streamingingestion schema"),
	)
	}
	for _, command := range commands {
		if _, err := queryClient.Mgmt(ctx, database, command); err != nil {
			t.Fatalf("setting up E2E table %s: %v", env.table, err)
	}
	}
	return env
	}

func (e *environment) ingestAndVerify(t *testing.T, client azkustoingestv2.IngestClient, wantKind ingestoptions.IngestKind) {
	t.Helper()
	t.Cleanup(func() {
		if err := client.Close(); err != nil {
			t.Errorf("closing ingestion client: %v", err)
	}
	})
	options := []azkustoingestv2.FileOption{azkustoingestv2.FileFormat(azkustoingestv2.CSV)}
	if wantKind == ingestoptions.IngestKindQueued {
		options = append(options, azkustoingestv2.FlushImmediately())
	}
	resp, err := client.FromReader(e.ctx, strings.NewReader("1,first\n2,second\n3,third\n"), options...)
		if err != nil {
		t.Fatalf("ingesting CSV: %v", err)
		}
	if resp == nil || resp.Kind != wantKind {
		t.Fatalf("ingestion response = %+v, want route %v", resp, wantKind)
		}
	e.verifyRows(t, []ingestedRecord{{1, "first"}, {2, "second"}, {3, "third"}})
}

type ingestedRecord struct {
	ID    int32
	Value string
	}

func (e *environment) verifyRows(t *testing.T, want []ingestedRecord) {
	t.Helper()
	statement := kql.New("").AddTable(e.table).AddLiteral(" | order by ID asc")
	ticker := time.NewTicker(5 * time.Second)
	defer ticker.Stop()
	for {
		results, err := e.queryClient.Query(e.ctx, e.database, statement, azkustodata.QueryResultsCacheMaxAge(0))
	if err != nil {
			t.Fatalf("querying ingested rows: %v", err)
		}
		var got []ingestedRecord
		for _, table := range results.Tables() {
			if !table.IsPrimaryResult() {
				continue
}
			for _, row := range table.Rows() {
				var value ingestedRecord
				if err := row.ToStruct(&value); err != nil {
					t.Fatalf("decoding ingested row: %v", err)
}
				got = append(got, value)
	}
}
		if len(got) >= len(want) {
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("ingested rows = %+v, want %+v", got, want)
		}
				return
			}
		select {
		case <-e.ctx.Done():
			t.Fatalf("waiting for ingested rows: %v; got %+v, want %+v", e.ctx.Err(), got, want)
		case <-ticker.C:
		}
	}
}

// Only streaming POSTs fail locally; configuration, upload and queued submission
// still use the real service, so fallback must replay and ingest the entire CSV.
type streamingFailureTransport struct {
	base     http.RoundTripper
	attempts atomic.Int32
}

func (t *streamingFailureTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	if req.Method != http.MethodPost || !strings.HasPrefix(req.URL.Path, "/v1/rest/ingest/") {
		return t.base.RoundTrip(req)
		}
	if req.Body != nil {
		_, readErr := io.Copy(io.Discard, req.Body)
		closeErr := req.Body.Close()
		if readErr != nil {
			return nil, fmt.Errorf("reading streaming payload before injected failure: %w", readErr)
		}
		if closeErr != nil {
			return nil, fmt.Errorf("closing streaming payload before injected failure: %w", closeErr)
		}
	}
	t.attempts.Add(1)
	return &http.Response{
		StatusCode: http.StatusServiceUnavailable,
		Status:     "503 Service Unavailable",
		Header:     http.Header{"Content-Type": {"application/json"}},
		Body:       io.NopCloser(strings.NewReader(`{"error":{"code":"ServiceUnavailable","message":"E2E injected streaming failure","@permanent":false}}`)),
		Request:    req,
	}, nil
}
