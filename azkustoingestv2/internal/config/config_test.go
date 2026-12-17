// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package config

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/Azure/azure-kusto-go/azkustoingestv2/internal/httpclient"
	"github.com/Azure/azure-kusto-go/azkustoingestv2/internal/testutil"
)

type configurationTestTransport func(*http.Request) (*http.Response, error)

func (f configurationTestTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	return f(r)
}

var configurationTestSequence atomic.Uint64

func newTestConfigurationCache(t *testing.T, transport configurationTestTransport, tokenProvider httpclient.TokenProvider) *DefaultConfigurationCache {
	t.Helper()
	client := &http.Client{Transport: configurationTestTransport(func(r *http.Request) (*http.Response, error) {
		if r.URL.Path == "/v1/rest/auth/metadata" {
			return &http.Response{StatusCode: http.StatusNotFound, Body: http.NoBody, Request: r}, nil
		}
		return transport(r)
	})}
	base := httpclient.NewBaseClient(tokenProvider, nil, httpclient.WithHTTPClient(client))
	origin := fmt.Sprintf("https://configuration-cache-%d.kusto.windows.net", configurationTestSequence.Add(1))
	cache := NewDefaultConfigurationCache(NewConfigurationClient(origin, base))
	t.Cleanup(cache.Close)
	return cache
}

func seedTestConfigurationCache(cache *DefaultConfigurationCache, expired bool) *CachedConfigurationData {
	configuration := NewCachedConfigurationData(&ConfigurationResponse{
		IngestionSettings: &IngestionSettings{MaxBlobsPerBatch: 7},
	})
	fetchedAt := time.Now()
	if expired {
		fetchedAt = fetchedAt.Add(-2 * time.Hour)
	}
	cache.mu.Lock()
	cache.cache = &cachedData{configuration: configuration, fetchedAt: fetchedAt, refreshAfter: time.Hour}
	cache.mu.Unlock()
	return configuration
}

type configurationTestResult struct {
	configuration *CachedConfigurationData
	err           error
}

func getTestConfiguration(cache *DefaultConfigurationCache, ctx context.Context) <-chan configurationTestResult {
	done := make(chan configurationTestResult, 1)
	go func() {
		configuration, err := cache.GetConfiguration(ctx)
		done <- configurationTestResult{configuration, err}
	}()
	return done
}

func awaitTestConfiguration(t *testing.T, done <-chan configurationTestResult) configurationTestResult {
	t.Helper()
	select {
	case result := <-done:
		return result
	case <-time.After(2 * time.Second):
		t.Fatal("configuration request did not finish")
		return configurationTestResult{}
	}
}

type blockedConfigurationBody struct {
	io.Reader
	started chan struct{}
	release <-chan struct{}
	once    sync.Once
}

func (b *blockedConfigurationBody) Read(p []byte) (int, error) {
	b.once.Do(func() { close(b.started) })
	<-b.release
	return b.Reader.Read(p)
}

func TestConfigurationCacheWaitCancellation(t *testing.T) {
	for _, state := range []string{"empty", "stale"} {
		for _, stage := range []string{"token", "request", "body"} {
			for _, cancellation := range []string{"cancel", "deadline"} {
				t.Run(state+"/"+stage+"/"+cancellation, func(t *testing.T) {
					started, release := make(chan struct{}), make(chan struct{})
					var unblockOnce sync.Once
					unblock := func() { unblockOnce.Do(func() { close(release) }) }
					defer unblock()
					var tokenCalls, requests atomic.Int32
					cache := newTestConfigurationCache(t, func(r *http.Request) (*http.Response, error) {
						if requests.Add(1) == 1 && stage == "request" {
							close(started)
							<-release
						}
						var body io.Reader = strings.NewReader(`{"ingestionSettings":{"maxBlobsPerBatch":42}}`)
						if stage == "body" {
							body = &blockedConfigurationBody{Reader: body, started: started, release: release}
						}
						return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(body), Request: r}, nil
					}, func(context.Context) (string, error) {
						if tokenCalls.Add(1) == 1 && stage == "token" {
							close(started)
							<-release
						}
						return "test-token", nil
					})
					if state == "stale" {
						seedTestConfigurationCache(cache, true)
					}
					owner := getTestConfiguration(cache, t.Context())
					select {
					case <-started:
					case <-time.After(2 * time.Second):
						t.Fatal("owner did not begin its configuration refresh")
					}

					ctx, cancel := context.WithCancel(t.Context())
					wantErr := context.Canceled
					if cancellation == "deadline" {
						cancel()
						ctx, cancel = context.WithTimeout(t.Context(), 50*time.Millisecond)
						wantErr = context.DeadlineExceeded
					}
					defer cancel()
					waiter := getTestConfiguration(cache, ctx)
					if cancellation == "cancel" {
						cancel()
					}
					returned := false
					select {
					case result := <-waiter:
						returned = true
						if result.configuration != nil || !errors.Is(result.err, wantErr) {
							t.Errorf("waiter did not return its context error: configuration=%v err=%v", result.configuration, result.err)
						}
					case <-time.After(time.Second):
						t.Error("waiter remained blocked after cancellation")
					}
					if tokenCalls.Load() != 1 {
						t.Errorf("waiter started another configuration refresh: token calls=%d", tokenCalls.Load())
					}
					select {
					case result := <-owner:
						t.Fatalf("waiter interrupted the owner's refresh: %v", result.err)
					default:
					}
					unblock()
					result := awaitTestConfiguration(t, owner)
					if result.err != nil || result.configuration == nil || result.configuration.IngestionSettings().MaxBlobsPerBatch != 42 {
						t.Fatalf("owner did not complete successfully: configuration=%v err=%v", result.configuration, result.err)
					}
					if !returned {
						awaitTestConfiguration(t, waiter)
					}
					reused, err := cache.GetConfiguration(t.Context())
					if err != nil || reused != result.configuration || tokenCalls.Load() != 1 || requests.Load() != 1 {
						t.Fatalf("successful refresh was not reused: configuration=%v err=%v tokens=%d requests=%d",
							reused, err, tokenCalls.Load(), requests.Load())
					}
				})
			}
		}
	}
}

func TestConfigurationCacheCanceledOwnerReleasesWaiters(t *testing.T) {
	for _, stale := range []bool{false, true} {
		for _, cancellation := range []string{"cancel", "deadline"} {
			t.Run(fmt.Sprintf("stale=%t/%s", stale, cancellation), func(t *testing.T) {
				started, retryStarted, release := make(chan struct{}), make(chan struct{}), make(chan struct{})
				var unblockOnce sync.Once
				unblock := func() { unblockOnce.Do(func() { close(release) }) }
				defer unblock()
				var requests atomic.Int32
				cache := newTestConfigurationCache(t, func(r *http.Request) (*http.Response, error) {
					switch requests.Add(1) {
					case 1:
						close(started)
						<-r.Context().Done()
						return nil, r.Context().Err()
					case 2:
						close(retryStarted)
						<-release
					default:
						t.Error("concurrent callers started redundant refreshes")
					}
					return &http.Response{StatusCode: http.StatusOK, Request: r,
						Body: io.NopCloser(strings.NewReader(`{"ingestionSettings":{"maxBlobsPerBatch":42}}`))}, nil
				}, nil)
				if stale {
					seedTestConfigurationCache(cache, true)
				}
				ctx, cancel := context.WithCancel(t.Context())
				wantErr := context.Canceled
				if cancellation == "deadline" {
					cancel()
					ctx, cancel = context.WithTimeout(t.Context(), 50*time.Millisecond)
					wantErr = context.DeadlineExceeded
				}
				defer cancel()
				owner := getTestConfiguration(cache, ctx)
				select {
				case <-started:
				case <-time.After(2 * time.Second):
					t.Fatal("owner did not start its refresh")
				}
				waiters := make([]<-chan configurationTestResult, 16)
				for i := range waiters {
					waiters[i] = getTestConfiguration(cache, t.Context())
				}
				if cancellation == "cancel" {
					cancel()
				}
				result := awaitTestConfiguration(t, owner)
				if result.configuration != nil || !errors.Is(result.err, wantErr) {
					t.Fatalf("canceled owner did not return its context error: configuration=%v err=%v", result.configuration, result.err)
				}
				select {
				case <-retryStarted:
				case <-time.After(2 * time.Second):
					t.Fatal("remaining callers did not retry after owner cancellation")
				}
				unblock()
				var shared *CachedConfigurationData
				for _, waiter := range waiters {
					result := awaitTestConfiguration(t, waiter)
					if result.err != nil || result.configuration == nil || result.configuration.IngestionSettings().MaxBlobsPerBatch != 42 {
						t.Fatalf("remaining caller failed: configuration=%v err=%v", result.configuration, result.err)
					}
					if shared == nil {
						shared = result.configuration
					}
					if result.configuration != shared {
						t.Fatal("concurrent callers did not share the refreshed configuration")
					}
				}
				if requests.Load() != 2 {
					t.Fatalf("expected one canceled fetch and one shared retry, got %d", requests.Load())
				}
			})
		}
	}
}

func TestConfigurationCacheRefreshFailureAndRecovery(t *testing.T) {
	for _, stale := range []bool{false, true} {
		t.Run(fmt.Sprintf("stale=%t", stale), func(t *testing.T) {
			var requests atomic.Int32
			cache := newTestConfigurationCache(t, func(r *http.Request) (*http.Response, error) {
				if requests.Add(1) == 1 {
					return &http.Response{StatusCode: http.StatusServiceUnavailable, Body: http.NoBody, Request: r}, nil
				}
				return &http.Response{StatusCode: http.StatusOK, Request: r,
					Body: io.NopCloser(strings.NewReader(`{"ingestionSettings":{"maxBlobsPerBatch":42}}`))}, nil
			}, nil)
			var previous *CachedConfigurationData
			if stale {
				previous = seedTestConfigurationCache(cache, true)
			}
			result, err := cache.GetConfiguration(t.Context())
			if stale {
				if err != nil || result != previous {
					t.Fatalf("refresh failure did not preserve stale configuration: configuration=%v err=%v", result, err)
				}
			} else if err == nil || result != nil {
				t.Fatalf("initial fetch failure returned success: configuration=%v err=%v", result, err)
			}
			refreshed, err := cache.GetConfiguration(t.Context())
			if err != nil || refreshed == nil || refreshed == previous || refreshed.IngestionSettings().MaxBlobsPerBatch != 42 {
				t.Fatalf("cache did not recover from refresh failure: configuration=%v err=%v", refreshed, err)
			}
			reused, err := cache.GetConfiguration(t.Context())
			if err != nil || reused != refreshed || requests.Load() != 2 {
				t.Fatalf("recovered cache was not reused: configuration=%v err=%v requests=%d", reused, err, requests.Load())
			}
		})
	}
}

func TestConfigurationCacheAlreadyCanceled(t *testing.T) {
	for _, state := range []string{"empty", "stale", "fresh"} {
		t.Run(state, func(t *testing.T) {
			var requests atomic.Int32
			cache := newTestConfigurationCache(t, func(r *http.Request) (*http.Response, error) {
				requests.Add(1)
				return nil, errors.New("canceled caller must not fetch configuration")
			}, nil)
			if state != "empty" {
				seedTestConfigurationCache(cache, state == "stale")
			}
			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			result, err := cache.GetConfiguration(ctx)
			if result != nil || !errors.Is(err, context.Canceled) || requests.Load() != 0 {
				t.Fatalf("canceled caller returned configuration or fetched data: configuration=%v err=%v requests=%d",
					result, err, requests.Load())
			}
		})
	}
}

func TestParseTimeSpan_HHmmss(t *testing.T) {
	d, err := parseTimeSpan("01:00:00")
	if err != nil {
		t.Fatal(err)
	}
	if d != 1*time.Hour {
		t.Errorf("expected 1h, got %v", d)
	}
}

func TestParseTimeSpan_DayHHmmss(t *testing.T) {
	d, err := parseTimeSpan("1.02:30:45")
	if err != nil {
		t.Fatal(err)
	}
	expected := 24*time.Hour + 2*time.Hour + 30*time.Minute + 45*time.Second
	if d != expected {
		t.Errorf("expected %v, got %v", expected, d)
	}
}

func TestParseTimeSpan_Fractional(t *testing.T) {
	d, err := parseTimeSpan("01:00:00.5000000")
	if err != nil {
		t.Fatal(err)
	}
	expected := 1*time.Hour + 500*time.Millisecond
	if d != expected {
		t.Errorf("expected %v, got %v", expected, d)
	}
}

func TestParseTimeSpan_Invalid(t *testing.T) {
	_, err := parseTimeSpan("invalid")
	if err == nil {
		t.Error("expected error for invalid format")
	}
}

func TestConfigurationClient_FetchConfiguration(t *testing.T) {
	resp := &ConfigurationResponse{
		ContainerSettings: &ContainerSettings{
			Containers: []ContainerInfo{
				{Path: "https://storage.blob.core.windows.net/container1?sas=token"},
			},
			LakeFolders: []ContainerInfo{
				{Path: "https://onelake.dfs.core.windows.net/folder1?sas=token"},
			},
			RefreshInterval:       "01:00:00",
			PreferredUploadMethod: "Storage",
		},
		IngestionSettings: &IngestionSettings{
			MaxBlobsPerBatch: 50,
			MaxDataSize:      1024 * 1024 * 1024,
		},
	}

	server := testutil.NewServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/rest/ingestion/configuration" {
			t.Errorf("unexpected path: %s", r.URL.Path)
			w.WriteHeader(http.StatusNotFound)
			return
		}
		if r.Method != http.MethodGet {
			t.Errorf("unexpected method: %s", r.Method)
		}

		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(resp)
	}))
	defer server.Close()

	baseClient := httpclient.NewBaseClient(nil, nil, httpclient.WithHTTPClient(server.Client()))
	configClient := NewConfigurationClient(server.URL, baseClient)

	result, err := configClient.FetchConfiguration(context.Background())
	if err != nil {
		t.Fatal(err)
	}

	if result.ContainerSettings == nil {
		t.Fatal("expected container settings")
	}
	if len(result.ContainerSettings.Containers) != 1 {
		t.Errorf("expected 1 container, got %d", len(result.ContainerSettings.Containers))
	}
	if result.IngestionSettings.MaxBlobsPerBatch != 50 {
		t.Errorf("expected maxBlobsPerBatch=50, got %d", result.IngestionSettings.MaxBlobsPerBatch)
	}
}

func TestConfigurationClient_404(t *testing.T) {
	server := testutil.NewServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusNotFound)
	}))
	defer server.Close()

	baseClient := httpclient.NewBaseClient(nil, nil, httpclient.WithHTTPClient(server.Client()))
	configClient := NewConfigurationClient(server.URL, baseClient)

	_, err := configClient.FetchConfiguration(context.Background())
	if err == nil {
		t.Error("expected error for 404")
	}
}

func TestDefaultConfigurationCache_RefreshUsesMin(t *testing.T) {
	// Server returns 30-minute refresh interval; default is 1h.
	// Cache should use min(30m, 1h) = 30m
	resp := &ConfigurationResponse{
		ContainerSettings: &ContainerSettings{
			RefreshInterval: "00:30:00",
		},
	}

	server := testutil.NewServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(resp)
	}))
	defer server.Close()

	baseClient := httpclient.NewBaseClient(nil, nil, httpclient.WithHTTPClient(server.Client()))
	configClient := NewConfigurationClient(server.URL, baseClient)
	cache := NewDefaultConfigurationCache(configClient)
	defer cache.Close()

	_, err := cache.GetConfiguration(context.Background())
	if err != nil {
		t.Fatal(err)
	}

	// Access internal cache to verify refresh interval
	cache.mu.RLock()
	refreshAfter := cache.cache.refreshAfter
	cache.mu.RUnlock()

	if refreshAfter != 30*time.Minute {
		t.Errorf("expected refresh interval 30m, got %v", refreshAfter)
	}
}

func TestConfigurationRefreshPreservesSeparateDestinationHealth(t *testing.T) {
	generation := 0
	server := testutil.NewServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		generation++
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(&ConfigurationResponse{
			ContainerSettings: &ContainerSettings{
				Containers: []ContainerInfo{
					{Path: "https://first.blob.core.windows.net/container?sig=" + strconv.Itoa(generation)},
					{Path: "https://second.blob.core.windows.net/container?sig=test"},
				},
				LakeFolders: []ContainerInfo{
					{Path: "https://onelake.dfs.fabric.microsoft.com/workspace/first?sig=" + strconv.Itoa(generation)},
					{Path: "https://onelake.dfs.fabric.microsoft.com/workspace/second?sig=test"},
				},
			},
		})
	}))
	defer server.Close()
	base := httpclient.NewBaseClient(nil, nil, httpclient.WithHTTPClient(server.Client()))
	cache := NewDefaultConfigurationCache(NewConfigurationClient(server.URL, base))
	defer cache.Close()
	first, err := cache.GetConfiguration(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	first.StorageContainerList().ReportResult(first.StorageContainerList().Get(0), false)
	first.LakeContainerList().ReportResult(first.LakeContainerList().Get(0), false)
	cache.mu.Lock()
	cache.cache.fetchedAt = time.Now().Add(-2 * time.Hour)
	cache.mu.Unlock()
	second, err := cache.GetConfiguration(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	if first == second {
		t.Fatal("test did not refresh configuration")
	}
	if second.storageHealth == second.lakeHealth {
		t.Fatal("Blob and OneLake share health history")
	}
	if got := second.StorageContainerList().Ranked()[0]; got != second.StorageContainerList().Get(1) {
		t.Fatal("Blob health was lost during refresh")
	}
	if got := second.LakeContainerList().Ranked()[0]; got != second.LakeContainerList().Get(1) {
		t.Fatal("OneLake folder health was lost during refresh")
	}
}
