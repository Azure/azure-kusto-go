// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package azkustoingestv2

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/Azure/azure-kusto-go/azkustoingestv2/ingestoptions"
	"github.com/Azure/azure-kusto-go/azkustoingestv2/internal/policy"
)

type endpointCorrectionTransport func(*http.Request) (*http.Response, error)

func (f endpointCorrectionTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	if r.URL.Path == "/v1/rest/auth/metadata" {
		if r.Method != http.MethodGet || r.Header.Get("Authorization") != "" {
			return nil, errors.New("metadata must be requested with an unauthenticated GET")
		}
		return &http.Response{StatusCode: http.StatusNotFound, Header: make(http.Header), Body: http.NoBody, Request: r}, nil
	}
	return f(r)
}

type cloudMetadataTransport struct {
	login string
	next  http.RoundTripper
}

func (c cloudMetadataTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	if r.URL.Path != "/v1/rest/auth/metadata" {
		return c.next.RoundTrip(r)
	}
	if r.Method != http.MethodGet || r.Header.Get("Authorization") != "" {
		return nil, errors.New("metadata must be requested with an unauthenticated GET")
	}
	body, err := json.Marshal(map[string]any{"AzureAD": map[string]string{"LoginEndpoint": c.login}})
	if err != nil {
		return nil, err
	}
	return &http.Response{StatusCode: http.StatusOK, Header: make(http.Header),
		Body: io.NopCloser(strings.NewReader(string(body))), Request: r}, nil
}

func TestConfigurationFactoryCorrectEndpointRequests(t *testing.T) {
	for _, tc := range []struct {
		name     string
		endpoint string
		opts     []ClientOption
		wantHost string
		login    string
	}{
		{"engine", "https://cluster.kusto.windows.net", nil, "ingest-cluster.kusto.windows.net", ""},
		{"dm", "https://ingest-cluster.kusto.windows.net", nil, "ingest-cluster.kusto.windows.net", ""},
		{"fabric-engine", "https://cluster.z7.kusto.fabric.microsoft.com", nil, "ingest-cluster.z7.kusto.fabric.microsoft.com", ""},
		{"fabric-dm", "https://ingest-cluster.z7.kusto.fabric.microsoft.com", nil, "ingest-cluster.z7.kusto.fabric.microsoft.com", ""},
		{"opt-out", "https://cluster.kusto.windows.net", []ClientOption{WithoutEndpointCorrection()}, "cluster.kusto.windows.net", ""},
		{"override", "https://cluster.kusto.windows.net", []ClientOption{WithDMURL("https://override.kusto.windows.net")}, "ingest-override.kusto.windows.net", ""},
		{"government-cloud", "https://cluster.kusto.usgovcloudapi.net",
			nil, "ingest-cluster.kusto.usgovcloudapi.net", "https://login.microsoftonline.us"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var requests atomic.Int32
			transport := endpointCorrectionTransport(func(r *http.Request) (*http.Response, error) {
				requests.Add(1)
				if r.Method != http.MethodGet || r.URL.Host != tc.wantHost ||
					r.URL.Path != "/v1/rest/ingestion/configuration" {
					t.Errorf("unexpected configuration request: %s %s", r.Method, r.URL)
				}
				return &http.Response{
					StatusCode: http.StatusOK,
					Header:     make(http.Header),
					Body:       io.NopCloser(strings.NewReader(`{}`)),
					Request:    r,
				}, nil
			})
			var roundTripper http.RoundTripper = transport
			if tc.login != "" {
				roundTripper = cloudMetadataTransport{login: tc.login, next: transport}
			}
			opts := append([]ClientOption{
				WithHTTPClient(&http.Client{Transport: roundTripper}),
				WithTokenProvider(func(context.Context) (string, error) { return "token", nil }),
			}, tc.opts...)
			client, err := NewConfigurationClient(tc.endpoint, opts...)
			if err != nil {
				t.Fatal(err)
			}
			if response, err := client.GetConfigurationDetails(t.Context()); err != nil || response == nil {
				t.Fatalf("configuration read failed: response=%v err=%v", response, err)
			}
			if requests.Load() != 1 {
				t.Fatalf("custom HTTP client received %d requests, want 1", requests.Load())
			}
		})
	}
}

func TestFactoriesCorrectEndpointRequests(t *testing.T) {
	const (
		engine = "https://cluster.kusto.windows.net"
		dm     = "https://ingest-cluster.kusto.windows.net"
	)
	for _, factory := range []struct {
		name string
		new  func(string, string, ...ClientOption) (sourceIngestClient, error)
	}{
		{"queued", func(dm, _ string, opts ...ClientOption) (sourceIngestClient, error) {
			return NewQueuedClient(dm, opts...)
		}},
		{"streaming", func(_, engine string, opts ...ClientOption) (sourceIngestClient, error) {
			return NewStreamingClient(engine, opts...)
		}},
		{"managed", func(dm, engine string, opts ...ClientOption) (sourceIngestClient, error) {
			return NewManagedStreamingClient(dm, engine, opts...)
		}},
	} {
		for _, tc := range []struct {
			name       string
			dm, engine string
			opts       []ClientOption
			wantDM     string
			wantEngine string
			login      string
		}{
			{"correct-roles", engine, dm, nil, dm, engine, ""},
			{"fabric", "https://cluster.z7.kusto.fabric.microsoft.com", "https://ingest-cluster.z7.kusto.fabric.microsoft.com",
				nil, "https://ingest-cluster.z7.kusto.fabric.microsoft.com", "https://cluster.z7.kusto.fabric.microsoft.com", ""},
			{"already-correct", dm, engine, nil, dm, engine, ""},
			{"government-cloud", "https://ingest-cluster.kusto.usgovcloudapi.net", "https://cluster.kusto.usgovcloudapi.net",
				nil, "https://ingest-cluster.kusto.usgovcloudapi.net", "https://cluster.kusto.usgovcloudapi.net", "https://login.microsoftonline.us"},
			{"shared-cluster-url", engine, engine, nil, dm, engine, ""},
			{"option-overrides", dm, engine, []ClientOption{
				WithDMURL("https://override.kusto.windows.net"),
				WithEngineURL("https://ingest-override.kusto.windows.net"),
			}, "https://ingest-override.kusto.windows.net", "https://override.kusto.windows.net", ""},
			{"opt-out", engine, dm, []ClientOption{WithoutEndpointCorrection()}, engine, dm, ""},
			{"trust-bypass-keeps-correction", "https://custom.example", "https://ingest-custom.example",
				[]ClientOption{WithSkipSecurityChecks(true)}, "https://ingest-custom.example", "https://custom.example", ""},
			{"opt-out-overrides", dm, engine, []ClientOption{
				WithoutEndpointCorrection(),
				WithDMURL("https://override.kusto.windows.net"),
				WithEngineURL("https://ingest-override.kusto.windows.net"),
			}, "https://override.kusto.windows.net", "https://ingest-override.kusto.windows.net", ""},
		} {
			t.Run(factory.name+"/"+tc.name, func(t *testing.T) {
				var queued, streamed atomic.Bool
				transport := endpointCorrectionTransport(func(r *http.Request) (*http.Response, error) {
					if r.Header.Get("Authorization") != "Bearer token" {
						t.Error("service request lost authentication")
					}
					if r.Body != nil {
						defer r.Body.Close()
					}
					status, body, wantURL := http.StatusOK, "", ""
					switch r.URL.Path {
					case "/v1/rest/ingestion/configuration":
						wantURL = tc.wantDM
						body = `{"ingestionSettings":{"maxBlobsPerBatch":70}}`
					case "/v1/rest/ingestion/queued/db/table":
						queued.Store(true)
						wantURL = tc.wantDM
						body = `{"ingestionOperationId":"operation"}`
					case "/v1/rest/ingest/db/table":
						streamed.Store(true)
						wantURL = tc.wantEngine
						if factory.name == "managed" {
							status = http.StatusServiceUnavailable
							body = `{"error":{"code":"ServiceUnavailable","message":"Try later"}}`
						}
					default:
						t.Errorf("unexpected request: %s", r.URL)
						status = http.StatusBadRequest
					}
					if got := r.URL.Scheme + "://" + r.URL.Host; got != wantURL {
						t.Errorf("request endpoint = %q, want %q", got, wantURL)
					}
					return &http.Response{
						StatusCode: status,
						Header:     make(http.Header),
						Body:       io.NopCloser(strings.NewReader(body)),
						Request:    r,
					}, nil
				})
				var roundTripper http.RoundTripper = transport
				if tc.login != "" {
					roundTripper = cloudMetadataTransport{login: tc.login, next: transport}
				}
				opts := append([]ClientOption{
					WithHTTPClient(&http.Client{Transport: roundTripper}),
					WithTokenProvider(func(context.Context) (string, error) { return "token", nil }),
					withManagedStreamingPolicy(policy.NewDefaultManagedStreamingPolicy(
						policy.WithPolicyRetryPolicy(ingestoptions.NewSimpleRetryPolicy(0, 1)),
					)),
				}, tc.opts...)
				client, err := factory.new(tc.dm, tc.engine, opts...)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = client.Close() })
				source, err := ingestoptions.NewBlobSource("https://storage.example/container/data.csv", ingestoptions.FormatCSV)
				if err != nil {
					t.Fatal(err)
				}
				if _, err := client.ingestSource(context.Background(), "db", "table", source, nil); err != nil {
					t.Fatal(err)
				}
				if queued.Load() != (factory.name != "streaming") || streamed.Load() != (factory.name != "queued") {
					t.Fatalf("unexpected routes: queued=%v, streaming=%v", queued.Load(), streamed.Load())
				}
			})
		}
	}
}

func TestEndpointCorrectionOptOutStillValidatesTrust(t *testing.T) {
	var tokens, requests atomic.Int32
	client, err := NewQueuedClient("https://opt-out-untrusted.example", WithoutEndpointCorrection(),
		WithTokenProvider(func(context.Context) (string, error) {
			tokens.Add(1)
			return "token", nil
		}),
		WithHTTPClient(&http.Client{Transport: endpointCorrectionTransport(func(r *http.Request) (*http.Response, error) {
			requests.Add(1)
			return nil, errors.New("untrusted endpoint received service traffic")
		})}))
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	if _, err := client.FromFile(t.Context(), "https://storage.example/data.csv", Database("db"), Table("table")); err == nil {
		t.Fatal("expected an untrusted endpoint to be rejected at request time")
	}
	if tokens.Load() != 0 || requests.Load() != 0 {
		t.Fatal("untrusted endpoint acquired a token or received service traffic")
	}
}

func TestFactoriesValidateEndpoints(t *testing.T) {
	for _, factory := range []struct {
		name string
		new  func(string, ...ClientOption) (sourceIngestClient, error)
	}{
		{"queued", func(endpoint string, opts ...ClientOption) (sourceIngestClient, error) {
			return NewQueuedClient(endpoint, opts...)
		}},
		{"streaming", func(endpoint string, opts ...ClientOption) (sourceIngestClient, error) {
			return NewStreamingClient(endpoint, opts...)
		}},
		{"managed", func(endpoint string, opts ...ClientOption) (sourceIngestClient, error) {
			return NewManagedStreamingClient(endpoint, endpoint, opts...)
		}},
	} {
		for _, tc := range []struct {
			name     string
			endpoint string
			skip     bool
			wantErr  bool
			login    string
			auth     bool
			invalid  bool
		}{
			{"trusted", "https://cluster.kusto.windows.net", false, false, "", true, false},
			{"local-no-auth", "http://127.0.0.1:8080", false, false, "", false, false},
			{"trusted-http-no-auth", "http://cluster.kusto.windows.net", false, false, "", false, false},
			{"local-http-auth", "http://localhost", false, true, "", true, true},
			{"local-http-auth-bypass", "http://localhost", true, true, "", true, true},
			{"loopback-http-auth", "http://127.0.0.1:8080", false, true, "", true, true},
			{"trusted-http", "http://cluster.kusto.windows.net", false, true, "", true, true},
			{"trusted-http-bypass", "http://cluster.kusto.windows.net", true, true, "", true, true},
			{"non-loopback-ip", "https://192.0.2.1", false, true, "", true, false},
			{"untrusted", "https://custom.example", false, true, "", true, false},
			{"explicit-bypass", "https://custom.example", true, false, "", true, false},
			{"government-in-public-cloud", "https://cluster.kusto.usgovcloudapi.net", false, true, "", true, false},
			{"government-cloud", "https://cluster.kusto.usgovcloudapi.net", false, false, "https://login.microsoftonline.us", true, false},
			{"public-in-government-cloud", "https://cluster.kusto.windows.net", false, true, "https://login.microsoftonline.us", true, false},
			{"unknown-cloud", "https://cluster.kusto.windows.net", false, true, "https://unknown.example", true, false},
			{"malformed", "not-a-url", false, true, "", true, true},
			{"malformed-bypass", "not-a-url", true, true, "", true, true},
			{"userinfo", "https://user@cluster.kusto.windows.net", false, true, "", true, true},
			{"unsupported-scheme", "ftp://cluster.kusto.windows.net", false, true, "", true, true},
		} {
			t.Run(factory.name+"/"+tc.name, func(t *testing.T) {
				var tokens, requests atomic.Int32
				transport := endpointCorrectionTransport(func(r *http.Request) (*http.Response, error) {
					requests.Add(1)
					if tc.auth && r.Header.Get("Authorization") != "Bearer token" {
						t.Error("service request lost authentication")
					}
					return &http.Response{StatusCode: http.StatusOK, Header: make(http.Header), Request: r,
						Body: io.NopCloser(strings.NewReader(`{"ingestionSettings":{"maxBlobsPerBatch":70},"ingestionOperationId":"operation"}`))}, nil
				})
				var roundTripper http.RoundTripper = transport
				if tc.login != "" {
					roundTripper = cloudMetadataTransport{login: tc.login, next: transport}
				}
				opts := []ClientOption{WithSkipSecurityChecks(tc.skip), WithHTTPClient(&http.Client{Transport: roundTripper})}
				if tc.auth {
					opts = append(opts, WithTokenProvider(func(context.Context) (string, error) {
						tokens.Add(1)
						return "token", nil
					}))
				}
				// Metadata is cached by origin, so each cloud scenario uses its own host.
				endpoint := strings.ReplaceAll(tc.endpoint, "cluster.", factory.name+"-"+tc.name+".")
				endpoint = strings.ReplaceAll(endpoint, "custom.example", factory.name+"-"+tc.name+".example")
				client, err := factory.new(endpoint, opts...)
				if (err != nil) != tc.invalid {
					t.Fatalf("unexpected constructor error: %v", err)
				}
				if err == nil {
					t.Cleanup(func() { _ = client.Close() })
					if tokens.Load() != 0 || requests.Load() != 0 {
						t.Fatal("constructor performed authentication or service traffic")
					}
					_, err = client.FromFile(t.Context(), "https://storage.example/data.csv", Database("db"), Table("table"))
				}
				if (err != nil) != tc.wantErr {
					t.Fatalf("unexpected validation error: %v", err)
				}
				if tc.wantErr {
					var clientErr *ingestoptions.IngestClientError
					if !errors.As(err, &clientErr) || !clientErr.IsPermanent {
						t.Fatalf("expected permanent client error, got %v", err)
					}
					if tokens.Load() != 0 || requests.Load() != 0 {
						t.Fatal("validation failure acquired a token or sent service traffic")
					}
				} else if requests.Load() == 0 || tc.auth && tokens.Load() == 0 {
					t.Fatal("valid endpoint did not receive an authenticated service request")
				}
			})
		}
	}
}

func TestManagedFactoryValidatesBothEndpoints(t *testing.T) {
	for _, tc := range []struct {
		name   string
		dm     string
		engine string
		opts   []ClientOption
	}{
		{"dm", "http://localhost", "https://cluster.kusto.windows.net", nil},
		{"engine", "https://ingest-cluster.kusto.windows.net", "http://127.0.0.1:8080", nil},
		{"override", "https://ingest-cluster.kusto.windows.net", "https://cluster.kusto.windows.net",
			[]ClientOption{WithEngineURL("http://localhost")}},
		{"dm-bypass", "http://localhost", "https://cluster.kusto.windows.net",
			[]ClientOption{WithSkipSecurityChecks(true)}},
		{"engine-bypass", "https://ingest-cluster.kusto.windows.net", "http://localhost",
			[]ClientOption{WithSkipSecurityChecks(true)}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			opts := append([]ClientOption{WithTokenProvider(func(context.Context) (string, error) {
				t.Fatal("constructor must not acquire tokens")
				return "", nil
			})}, tc.opts...)
			client, err := NewManagedStreamingClient(tc.dm, tc.engine, opts...)
			if err == nil {
				_ = client.Close()
				t.Fatal("expected authenticated HTTP endpoint to be rejected")
			}
		})
	}
}
