// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package azkustoingestv2

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/Azure/azure-kusto-go/azkustoingestv2/ingestoptions"
	"github.com/Azure/azure-kusto-go/azkustoingestv2/internal/policy"
)

type endpointCorrectionTransport func(*http.Request) (*http.Response, error)

type endpointValidationTransport func(*http.Request) (*http.Response, error)

func (f endpointValidationTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	return f(r)
}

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
		new  func(string, ...ClientOption) (sourceIngestClient, error)
	}{
		{"queued", func(endpoint string, opts ...ClientOption) (sourceIngestClient, error) {
			return NewQueuedClient(endpoint, opts...)
		}},
		{"streaming", func(endpoint string, opts ...ClientOption) (sourceIngestClient, error) {
			return NewStreamingClient(endpoint, opts...)
		}},
		{"managed", func(endpoint string, opts ...ClientOption) (sourceIngestClient, error) {
			return NewManagedStreamingClient(endpoint, opts...)
		}},
	} {
		for _, tc := range []struct {
			name       string
			endpoint   string
			opts       []ClientOption
			wantDM     string
			wantEngine string
			login      string
		}{
			{"engine", engine, nil, dm, engine, ""},
			{"dm", dm, nil, dm, engine, ""},
			{"engine-port", engine + ":8443", nil, dm + ":8443", engine + ":8443", ""},
			{"dm-port", dm + ":8443", nil, dm + ":8443", engine + ":8443", ""},
			{"engine-empty-port", engine + ":", nil, dm, engine, ""},
			{"dm-empty-port", dm + ":", nil, dm, engine, ""},
			{"uppercase-engine", "https://CLUSTER.KUSTO.WINDOWS.NET",
				nil, "https://ingest-CLUSTER.KUSTO.WINDOWS.NET", "https://CLUSTER.KUSTO.WINDOWS.NET", ""},
			{"uppercase-dm", "https://INGEST-CLUSTER.KUSTO.WINDOWS.NET",
				nil, "https://INGEST-CLUSTER.KUSTO.WINDOWS.NET", "https://CLUSTER.KUSTO.WINDOWS.NET", ""},
			{"localhost", "https://localhost:8443", nil, "https://localhost:8443", "https://localhost:8443", ""},
			{"ipv6-loopback", "https://[::1]:8443", nil, "https://[::1]:8443", "https://[::1]:8443", ""},
			{"onebox", "https://onebox.dev.kusto.windows.net",
				nil, "https://onebox.dev.kusto.windows.net", "https://onebox.dev.kusto.windows.net", ""},
			{"fabric-engine", "https://cluster.z7.kusto.fabric.microsoft.com",
				nil, "https://ingest-cluster.z7.kusto.fabric.microsoft.com", "https://cluster.z7.kusto.fabric.microsoft.com", ""},
			{"fabric-dm", "https://ingest-cluster.z7.kusto.fabric.microsoft.com",
				nil, "https://ingest-cluster.z7.kusto.fabric.microsoft.com", "https://cluster.z7.kusto.fabric.microsoft.com", ""},
			{"government-cloud", "https://ingest-cluster.kusto.usgovcloudapi.net",
				nil, "https://ingest-cluster.kusto.usgovcloudapi.net", "https://cluster.kusto.usgovcloudapi.net", "https://login.microsoftonline.us"},
			{"option-overrides", engine, []ClientOption{
				WithDMURL("https://override.kusto.windows.net"),
				WithEngineURL("https://ingest-override.kusto.windows.net"),
			}, "https://ingest-override.kusto.windows.net", "https://override.kusto.windows.net", ""},
			{"options-supply-endpoints", "", []ClientOption{WithDMURL(dm), WithEngineURL(engine)}, dm, engine, ""},
			{"last-option-wins", engine, []ClientOption{
				WithDMURL(""), WithDMURL(dm), WithEngineURL(""), WithEngineURL(engine),
			}, dm, engine, ""},
			{"opt-out-engine", engine, []ClientOption{WithoutEndpointCorrection()}, engine, engine, ""},
			{"opt-out-dm", dm, []ClientOption{WithoutEndpointCorrection()}, dm, dm, ""},
			{"trust-bypass-keeps-correction", "https://custom.example",
				[]ClientOption{WithSkipSecurityChecks(true)}, "https://ingest-custom.example", "https://custom.example", ""},
			{"opt-out-overrides", engine, []ClientOption{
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
				client, err := factory.new(tc.endpoint, opts...)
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
			return NewManagedStreamingClient(endpoint, opts...)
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
			{"empty", "", false, true, "", true, true},
			{"empty-no-auth", "", false, true, "", false, true},
			{"empty-bypass", "", true, true, "", true, true},
			{"blank", " \t ", false, true, "", false, true},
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
		name        string
		endpoint    string
		requireAuth bool
	}{
		{"empty", "", false},
		{"blank", " \t\r\n ", false},
		{"no-scheme", "cluster.kusto.windows.net", false},
		{"protocol-relative", "//cluster.kusto.windows.net", false},
		{"relative-path", "/cluster.kusto.windows.net", false},
		{"opaque", "https:cluster.kusto.windows.net", false},
		{"missing-host", "https://", false},
		{"hostless-port", "https://:443", false},
		{"hostless-path", "https:///cluster.kusto.windows.net", false},
		{"missing-scheme", "://cluster.kusto.windows.net", false},
		{"unsupported-scheme", "ftp://cluster.kusto.windows.net", false},
		{"userinfo", "https://user@cluster.kusto.windows.net", false},
		{"empty-userinfo", "https://@cluster.kusto.windows.net", false},
		{"host-escape", "https://cl%75ster.kusto.windows.net", false},
		{"path-escape", "https://cluster.kusto.windows.net/%zz", false},
		{"invalid-port", "https://cluster.kusto.windows.net:invalid", false},
		{"unbracketed-colons", "https://cluster.kusto.usgovclouda::::A:", false},
		{"unbracketed-ipv6", "https://2001:db8::1", false},
		{"prefixed-ipv6", "https://ingest-[::]:", false},
		{"broken-ipv6", "https://[::1", false},
		{"control-character", "https://cluster.kusto.windows.net/\r\n", false},
		{"http", "http://cluster.kusto.windows.net", true},
		{"http-localhost", "http://localhost", true},
		{"http-loopback", "http://127.0.0.1:8080", true},
	} {
		for _, role := range []string{"cluster", "dm-override", "engine-override"} {
			for _, auth := range []bool{false, true} {
				if tc.requireAuth && !auth {
					continue
				}
				for _, mode := range []struct {
					name string
					opts []ClientOption
				}{
					{"default", nil},
					{"trust-bypass", []ClientOption{WithSkipSecurityChecks(true)}},
					{"correction-disabled", []ClientOption{WithoutEndpointCorrection()}},
					{"both", []ClientOption{WithSkipSecurityChecks(true), WithoutEndpointCorrection()}},
				} {
					t.Run(fmt.Sprintf("%s/%s/auth=%t/%s", tc.name, role, auth, mode.name), func(t *testing.T) {
						var tokens, requests atomic.Int32
						opts := append([]ClientOption{
							WithHTTPClient(&http.Client{Transport: endpointValidationTransport(func(*http.Request) (*http.Response, error) {
								requests.Add(1)
								return nil, errors.New("constructor must not send requests")
							})}),
						}, mode.opts...)
						if auth {
							opts = append(opts, WithTokenProvider(func(context.Context) (string, error) {
								tokens.Add(1)
								return "token", nil
							}))
						}
						endpoint := "https://cluster.kusto.windows.net"
						switch role {
						case "cluster":
							endpoint = tc.endpoint
						case "dm-override":
							opts = append(opts, WithDMURL(tc.endpoint))
						case "engine-override":
							opts = append(opts, WithEngineURL(tc.endpoint))
						}
						client, err := NewManagedStreamingClient(endpoint, opts...)
						if client != nil {
							t.Cleanup(func() { _ = client.Close() })
						}
						var clientErr *ingestoptions.IngestClientError
						if !errors.As(err, &clientErr) || !clientErr.IsPermanent {
							t.Fatalf("expected a permanent endpoint configuration error, got %v", err)
						}
						if tokens.Load() != 0 || requests.Load() != 0 {
							t.Fatal("invalid endpoint acquired a token or sent a request")
						}
					})
				}
			}
		}
	}
}

func TestManagedSingleEndpointRoutes(t *testing.T) {
	const engineHost = "single-url.kusto.windows.net"
	const dmHost = "ingest-" + engineHost
	for _, host := range []string{engineHost, dmHost} {
		for _, method := range []ingestoptions.UploadMethod{ingestoptions.UploadMethodStorage, ingestoptions.UploadMethodLake} {
			for _, route := range []string{"streaming", "size-queued", "fallback"} {
				t.Run(fmt.Sprintf("%s/%s/%s", host, method, route), func(t *testing.T) {
					services := newMockIngestServices(t, method)
					services.streamingStatus = http.StatusOK
					if route == "fallback" {
						services.streamingStatus = http.StatusServiceUnavailable
					}
					var engineRequests, dmRequests atomic.Int32
					transport := endpointCorrectionTransport(func(r *http.Request) (*http.Response, error) {
						if r.Body == nil {
							r.Body = http.NoBody
						}
						defer r.Body.Close()
						w := httptest.NewRecorder()
						switch r.URL.Host {
						case engineHost:
							engineRequests.Add(1)
							services.serveEngine(w, r)
						case dmHost:
							dmRequests.Add(1)
							services.serveDM(w, r)
						case strings.TrimPrefix(services.storage.URL, "http://"):
							services.serveStorage(w, r)
						default:
							return nil, fmt.Errorf("unexpected request endpoint: %s", r.URL.Host)
						}
						response := w.Result()
						response.Request = r
						return response, nil
					})
					client, err := NewManagedStreamingClient("https://"+host,
						WithHTTPClient(&http.Client{Transport: transport}),
						WithTokenProvider(func(context.Context) (string, error) { return "mock-kusto-token", nil }),
						WithUploadMethod(method),
						withManagedStreamingPolicy(policy.NewDefaultManagedStreamingPolicy(
							policy.WithPolicyRetryPolicy(ingestoptions.NewSimpleRetryPolicy(0, 1)),
						)),
					)
					if err != nil {
						t.Fatal(err)
					}
					t.Cleanup(func() { _ = client.Close() })
					payload := "name\nAlice\n"
					options := []FileOption{Database("db"), Table("table"), IngestionMappingRef("CSVMapping", CSV)}
					if route == "size-queued" {
						payload = strings.Repeat("x", 5*1024*1024)
						options = append(options, DontCompress())
					}
					response, err := client.FromReader(t.Context(), strings.NewReader(payload), options...)
					if err != nil {
						t.Fatal(err)
					}
					wantKind := ingestoptions.IngestKindQueued
					wantEngine, wantDM := int32(1), int32(2)
					if route == "streaming" {
						wantKind, wantDM = ingestoptions.IngestKindStreaming, 0
					} else if route == "size-queued" {
						wantEngine = 0
					}
					if response.Kind != wantKind || engineRequests.Load() != wantEngine || dmRequests.Load() != wantDM {
						t.Fatalf("kind=%v engine=%d DM=%d; want %v %d %d",
							response.Kind, engineRequests.Load(), dmRequests.Load(), wantKind, wantEngine, wantDM)
					}
					services.mu.Lock()
					defer services.mu.Unlock()
					if route == "streaming" {
						if len(services.submissions) != 0 || len(services.streamed) != 1 || string(services.streamed[0]) != payload {
							t.Fatal("single-endpoint streaming changed the payload or used queued ingestion")
						}
						return
					}
					if len(services.submissions) != 1 {
						t.Fatalf("queued submissions = %d, want 1", len(services.submissions))
					}
					u, err := url.Parse(services.submissions[0].Blobs[0].URL)
					if err != nil {
						t.Fatal(err)
					}
					data := services.blobs[u.Path].data
					if route == "fallback" {
						reader, err := gzip.NewReader(bytes.NewReader(data))
						if err != nil {
							t.Fatal(err)
						}
						data, err = io.ReadAll(reader)
						_ = reader.Close()
						if err != nil {
							t.Fatal(err)
						}
					}
					if string(data) != payload {
						t.Fatal("single-endpoint queued ingestion changed the uploaded payload")
					}
				})
			}
		}
	}
}
