// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package e2ehelpers

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
)

func testClient(t *testing.T, handler http.HandlerFunc) *Client {
	t.Helper()
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	client, err := NewClient(server.URL, "test-db", server.Client(),
		func(context.Context) (string, error) { return "test-token", nil })
	if err != nil {
		t.Fatal(err)
	}
	return client
}

func TestTableLifecycleAndQuery(t *testing.T) {
	name := `table"\name`
	var commands []string
	client := testClient(t, func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.Header.Get("Authorization") != "Bearer test-token" {
			t.Errorf("unexpected method or authorization: %s", r.Method)
		}
		if r.Header.Get("x-ms-client-request-id") == "" {
			t.Error("missing client request ID")
		}
		var payload struct {
			Database   string                              `json:"db"`
			Statement  string                              `json:"csl"`
			Properties struct{ Options map[string]string } `json:"properties"`
		}
		if err := json.NewDecoder(r.Body).Decode(&payload); err != nil {
			t.Error(err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if payload.Database != "test-db" || payload.Properties.Options["query_results_cache_max_age"] != "00:00:00" {
			t.Errorf("unexpected request properties: %+v", payload)
		}
		commands = append(commands, payload.Statement)
		switch r.URL.Path {
		case "/v1/rest/mgmt":
			if timeout := payload.Properties.Options["servertimeout"]; timeout != "01:00:00" {
				t.Errorf("management server timeout = %q, want 01:00:00", timeout)
			}
			fmt.Fprint(w, `{"Tables":[{"Columns":[{"ColumnName":"Count"}],"Rows":[[0]]}]}`)
		case "/v1/rest/query":
			if timeout := payload.Properties.Options["servertimeout"]; timeout != "" {
				t.Errorf("query unexpectedly inherited management timeout %q", timeout)
			}
			fmt.Fprint(w, `{"Tables":[{"Columns":[{"ColumnName":"Value"},{"ColumnName":"ID"}],"Rows":[["first",9007199254740993]]}]}`)
		default:
			t.Errorf("unexpected REST path %s", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
		}
	})
	ctx := context.Background()
	if err := client.CreateTable(ctx, name, "(ID:long, Value:string)", true); err != nil {
		t.Fatal(err)
	}
	result, err := client.Query(ctx, QuoteIdentifier(name)+" | order by ID asc")
	if err != nil {
		t.Fatal(err)
	}
	rows, err := Rows[struct {
		ID    int64
		Value string
	}](result)
	if err != nil || len(rows) != 1 || rows[0].ID != 9007199254740993 || rows[0].Value != "first" {
		t.Fatalf("decoded rows = %+v, error = %v", rows, err)
	}
	if err := client.DropTable(ctx, name); err != nil {
		t.Fatal(err)
	}
	want := []string{
		`.create table ["table\"\\name"] (ID:long, Value:string)`,
		`.alter table ["table\"\\name"] policy streamingingestion enable`,
		".clear database cache streamingingestion schema",
		`["table\"\\name"] | order by ID asc`,
		`.drop table ["table\"\\name"] ifexists`,
	}
	if !reflect.DeepEqual(commands, want) {
		t.Fatalf("commands = %q, want %q", commands, want)
	}
}

func TestRESTFailures(t *testing.T) {
	for _, test := range []struct {
		name   string
		status int
		body   string
		want   string
	}{
		{"http", 503, "service unavailable", "HTTP 503"},
		{"service", 200, `{"error":{"code":"BadRequest","message":"bad query"}}`, "service error"},
		{"exceptions", 200, `{"Tables":[],"Exceptions":["query failed"]}`, "service error"},
		{"inline exception", 200, `{"Tables":[{"Columns":[{"ColumnName":"ID"}],"Rows":[{"Exceptions":["partial failure"]}]}]}`, "decoding"},
		{"invalid JSON", 200, `{`, "decoding"},
		{"missing tables", 200, `{}`, "no tables"},
		{"missing columns", 200, `{"Tables":[{}]}`, "no columns"},
		{"mismatched row", 200, `{"Tables":[{"Columns":[{"ColumnName":"ID"}],"Rows":[[1,2]]}]}`, "values for"},
		{"partial status", 200, indexedResponse("42"), "reported failure"},
		{"null status", 200, indexedResponse("null"), "reported failure"},
		{"oversized", 200, strings.Repeat("x", maxResponseBytes+1), "exceeds"},
	} {
		t.Run(test.name, func(t *testing.T) {
			client := testClient(t, func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(test.status)
				fmt.Fprint(w, test.body)
			})
			if _, err := client.Query(context.Background(), "print ID=1"); err == nil || !strings.Contains(err.Error(), test.want) {
				t.Fatalf("error = %v, want %q", err, test.want)
			}
		})
	}
}

func indexedResponse(status string) string {
	return `{"Tables":[
		{"Columns":[{"ColumnName":"StatusCode"}],"Rows":[[123]]},
		{"Columns":[{"ColumnName":"StatusCode"}],"Rows":[[` + status + `]]},
		{"Columns":[{"ColumnName":"Ordinal"},{"ColumnName":"Kind"}],"Rows":[[0,"QueryResult"],[1,"QueryStatus"]]}
	]}`
}

func TestQuerySeparatesDataFromCompletionStatus(t *testing.T) {
	client := testClient(t, func(w http.ResponseWriter, r *http.Request) {
		fmt.Fprint(w, indexedResponse("0"))
	})
	result, err := client.Query(context.Background(), "print StatusCode=123")
	if err != nil {
		t.Fatal(err)
	}
	rows, err := Rows[struct{ StatusCode int }](result)
	if err != nil || len(rows) != 1 || rows[0].StatusCode != 123 {
		t.Fatalf("query rows = %+v, error = %v", rows, err)
	}
}

func TestDropTableReturnsManagementError(t *testing.T) {
	client := testClient(t, func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
		fmt.Fprint(w, "service unavailable")
	})
	if err := client.DropTable(context.Background(), "remaining_table"); err == nil || !strings.Contains(err.Error(), "HTTP 503") {
		t.Fatalf("drop error = %v, want HTTP 503", err)
	}
}

func TestTokenFailureAndCancellation(t *testing.T) {
	called := false
	client := testClient(t, func(w http.ResponseWriter, r *http.Request) {
		called = true
		w.WriteHeader(http.StatusInternalServerError)
	})
	wantErr := errors.New("token unavailable")
	client.token = func(context.Context) (string, error) { return "", wantErr }
	if _, err := client.Query(context.Background(), "print ID=1"); !errors.Is(err, wantErr) {
		t.Fatalf("token error = %v, want %v", err, wantErr)
	}
	client.token = func(ctx context.Context) (string, error) { return "test-token", ctx.Err() }
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := client.Query(ctx, "print ID=1"); !errors.Is(err, context.Canceled) {
		t.Fatalf("cancellation error = %v", err)
	}
	if called {
		t.Fatal("sent a request despite token failure/cancellation")
	}
}

func TestStaticTokenBypassesMetadata(t *testing.T) {
	t.Setenv("KUSTO_ACCESS_TOKEN", "static-test-token")
	provider, err := TokenProviderFromEnvironment(context.Background(), "", nil)
	if err != nil {
		t.Fatal(err)
	}
	token, err := provider(context.Background())
	if err != nil || token != "static-test-token" {
		t.Fatalf("token = %q, error = %v", token, err)
	}
}

func TestMetadataFailure(t *testing.T) {
	t.Setenv("KUSTO_ACCESS_TOKEN", "")
	for _, test := range []struct {
		name string
		body string
	}{
		{"invalid JSON", "not-json"},
		{"missing authority", `{"AzureAD":{"KustoServiceResourceId":"https://kusto.kusto.windows.net"}}`},
	} {
		t.Run(test.name, func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/v1/rest/auth/metadata" || r.Header.Get("Authorization") != "" {
					t.Error("metadata request must be unauthenticated and use its dedicated path")
				}
				fmt.Fprint(w, test.body)
			}))
			defer server.Close()
			if _, err := TokenProviderFromEnvironment(context.Background(), server.URL, server.Client()); err == nil {
				t.Fatal("invalid authentication metadata accepted")
			}
		})
	}
}
