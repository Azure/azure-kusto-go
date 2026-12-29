// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package upload

import (
	"bytes"
	"compress/gzip"
	"context"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/iotest"
	"testing/synctest"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/policy"

	"github.com/Azure/azure-kusto-go/azkustoingestv2/ingestoptions"
	"github.com/Azure/azure-kusto-go/azkustoingestv2/internal/config"
)

type cachedUploadConfig struct {
	data *config.CachedConfigurationData
}

func (c cachedUploadConfig) GetConfiguration(context.Context) (*config.CachedConfigurationData, error) {
	return c.data, nil
}
func (cachedUploadConfig) RefreshInterval() time.Duration { return time.Hour }
func (cachedUploadConfig) Close()                         {}

type seekableUploadReader struct{ *bytes.Reader }

func (seekableUploadReader) Close() error { return nil }

type uploadRequest struct {
	method  string
	path    string
	query   url.Values
	headers http.Header
	body    []byte
}

func recordUpload(t *testing.T, requests chan<- uploadRequest, w http.ResponseWriter, r *http.Request) {
	t.Helper()
	body, err := io.ReadAll(r.Body)
	if err != nil {
		t.Errorf("read upload body: %v", err)
	}
	requests <- uploadRequest{r.Method, r.URL.Path, r.URL.Query(), r.Header.Clone(), body}
	w.Header().Set("ETag", `"uploaded"`)
	w.Header().Set("Last-Modified", time.Now().UTC().Format(http.TimeFormat))
	switch r.URL.Query().Get("action") {
	case "append":
		w.WriteHeader(http.StatusAccepted)
	case "flush":
		w.WriteHeader(http.StatusOK)
	default:
		w.WriteHeader(http.StatusCreated)
	}
}

func newTestUploader(t *testing.T, method ingestoptions.UploadMethod, paths []string, options ...ManagedUploaderOption) *ManagedUploader {
	t.Helper()
	settings := &config.ContainerSettings{}
	for _, path := range paths {
		if method == ingestoptions.UploadMethodLake {
			settings.LakeFolders = append(settings.LakeFolders, config.ContainerInfo{Path: path})
		} else {
			settings.Containers = append(settings.Containers, config.ContainerInfo{Path: path})
		}
	}
	cache := cachedUploadConfig{config.NewCachedConfigurationData(&config.ConfigurationResponse{
		ContainerSettings: settings,
	})}
	opts := []ManagedUploaderOption{
		WithUploaderConfigCache(cache),
	}
	u, err := NewManagedUploader(append(opts, options...)...)
	if err != nil {
		t.Fatal(err)
	}
	u.clientOptions.Retry.MaxRetries = -1
	return u
}

func TestUploadManyCounts(t *testing.T) {
	for _, tc := range []struct {
		name      string
		failures  []bool
		successes int
		failed    int
	}{
		{"empty", nil, 0, 0},
		{"all-success", []bool{false, false}, 2, 0},
		{"mixed", []bool{false, true, false}, 2, 1},
		{"all-failure", []bool{true, true}, 0, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			requests := make(chan uploadRequest, 16)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				recordUpload(t, requests, w, r)
			}))
			defer server.Close()
			uploader := newTestUploader(t, ingestoptions.UploadMethodStorage, []string{server.URL + "/container"},
				WithUploaderMaxConcurrency(2))
			wantErr := errors.New("source read failed")
			sources := make([]ingestoptions.LocalSource, len(tc.failures))
			for i, fail := range tc.failures {
				var reader io.Reader = strings.NewReader("data")
				if fail {
					reader = iotest.ErrReader(wantErr)
				}
				source := ingestoptions.NewStreamSource(io.NopCloser(reader), ingestoptions.FormatParquet)
				t.Cleanup(func() { _ = source.Close() })
				sources[i] = source
			}
			results, err := uploader.UploadMany(context.Background(), sources)
			if err != nil {
				t.Fatal(err)
			}
			if results.SuccessCount != tc.successes || results.FailureCount != tc.failed {
				t.Fatalf("got counts success=%d failure=%d, want success=%d failure=%d",
					results.SuccessCount, results.FailureCount, tc.successes, tc.failed)
			}
			if len(results.Results) != len(sources) {
				t.Fatalf("got %d results for %d sources", len(results.Results), len(sources))
			}
			for i, result := range results.Results {
				if tc.failures[i] {
					if result.BlobSource != nil || !errors.Is(result.Error, wantErr) {
						t.Errorf("failure at index %d was not preserved: %+v", i, result)
					}
				} else if result.Error != nil || result.BlobSource == nil || result.BlobSource.SourceID() != sources[i].SourceID() {
					t.Errorf("success at index %d was not preserved: %+v", i, result)
				}
			}
		})
	}
}

func TestUploadMethodServerPreferenceCaseInsensitive(t *testing.T) {
	for _, tc := range []struct {
		preference string
		method     ingestoptions.UploadMethod
		want       ingestoptions.UploadMethod
	}{
		{"Lake", ingestoptions.UploadMethodDefault, ingestoptions.UploadMethodLake},
		{"lake", ingestoptions.UploadMethodDefault, ingestoptions.UploadMethodLake},
		{"LAKE", ingestoptions.UploadMethodDefault, ingestoptions.UploadMethodLake},
		{"lAkE", ingestoptions.UploadMethodDefault, ingestoptions.UploadMethodLake},
		{"Storage", ingestoptions.UploadMethodDefault, ingestoptions.UploadMethodStorage},
		{"", ingestoptions.UploadMethodDefault, ingestoptions.UploadMethodStorage},
		{"lake", ingestoptions.UploadMethodStorage, ingestoptions.UploadMethodStorage},
		{"Storage", ingestoptions.UploadMethodLake, ingestoptions.UploadMethodLake},
	} {
		t.Run(fmt.Sprintf("%s/%s", tc.preference, tc.method), func(t *testing.T) {
			cache := cachedUploadConfig{config.NewCachedConfigurationData(&config.ConfigurationResponse{
				ContainerSettings: &config.ContainerSettings{
					Containers:            []config.ContainerInfo{{Path: "https://storage.example/container"}},
					LakeFolders:           []config.ContainerInfo{{Path: "https://lake.example/workspace/folder"}},
					PreferredUploadMethod: tc.preference,
				},
			})}
			uploader, err := NewManagedUploader(WithUploaderConfigCache(cache))
			if err != nil {
				t.Fatal(err)
			}
			containers, err := uploader.doSelectContainers(context.Background(), tc.method)
			if err != nil {
				t.Fatal(err)
			}
			selected := containers.Next()
			if selected == nil || selected.UploadMethod != tc.want {
				t.Fatalf("selected %+v, want upload method %s", selected, tc.want)
			}
		})
	}
}

func TestUploadDispatchAndCompression(t *testing.T) {
	for _, method := range []ingestoptions.UploadMethod{ingestoptions.UploadMethodStorage, ingestoptions.UploadMethodLake} {
		for _, format := range []ingestoptions.DataFormat{ingestoptions.FormatCSV, ingestoptions.FormatParquet} {
			t.Run(fmt.Sprintf("%s/%s", method, format), func(t *testing.T) {
				requests := make(chan uploadRequest, 16)
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					recordUpload(t, requests, w, r)
				}))
				defer server.Close()
				payload := []byte("name,age\nAlice,30\n")
				source := ingestoptions.NewStreamSource(seekableUploadReader{bytes.NewReader(payload)}, format)
				u := newTestUploader(t, method, []string{server.URL + "/workspace/folder?sig=upload-sas"})
				blob, err := u.Upload(context.Background(), source)
				if err != nil {
					t.Fatal(err)
				}
				if blob.SourceID() != source.SourceID() || blob.Format() != format {
					t.Fatalf("source metadata was not preserved: %+v", blob)
				}
				wantCompression := ingestoptions.CompressionNone
				if source.ShouldCompress() {
					wantCompression = ingestoptions.CompressionGZip
				}
				if blob.CompressionType() != wantCompression || blob.Size() != 0 {
					t.Fatalf("unexpected compression or raw size: %+v", blob)
				}
				var uploaded []byte
				var created, flushed bool
				for len(requests) > 0 {
					req := <-requests
					if req.query.Get("sig") != "upload-sas" {
						t.Errorf("SAS was not preserved: %v", req.query)
					}
					if !strings.HasPrefix(req.path, "/workspace/folder/") {
						t.Errorf("unexpected upload path: %s", req.path)
					}
					switch method {
					case ingestoptions.UploadMethodStorage:
						if req.method != http.MethodPut || req.query.Get("action") != "" {
							t.Errorf("not a Blob API request: %+v", req)
						}
						if req.query.Get("comp") == "block" || req.query.Get("comp") == "" {
							uploaded = append(uploaded, req.body...)
						}
					case ingestoptions.UploadMethodLake:
						created = created || req.method == http.MethodPut && req.query.Get("resource") == "file"
						flushed = flushed || req.method == http.MethodPatch && req.query.Get("action") == "flush"
						if req.query.Get("action") == "append" {
							uploaded = append(uploaded, req.body...)
						}
					}
				}
				if method == ingestoptions.UploadMethodLake && (!created || !flushed) {
					t.Fatalf("Data Lake file was not created and flushed: create=%t flush=%t", created, flushed)
				}
				if source.ShouldCompress() {
					reader, err := gzip.NewReader(bytes.NewReader(uploaded))
					if err != nil {
						t.Fatal(err)
					}
					uploaded, err = io.ReadAll(reader)
					_ = reader.Close()
					if err != nil {
						t.Fatal(err)
					}
				}
				if !bytes.Equal(uploaded, payload) {
					t.Errorf("uploaded %q, want %q", uploaded, payload)
				}
			})
		}
	}
}

func TestBlobUploadPreservesDefaultConcurrency(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	allBlocks := make(chan struct{})
	var blocks atomic.Int32
	var committed bool
	u := newTestUploader(t, ingestoptions.UploadMethodStorage, []string{"https://example.test/container"})
	u.clientOptions.Transport = uploadTransportFunc(func(req *http.Request) (*http.Response, error) {
		if req.Body != nil {
			defer req.Body.Close()
			if _, err := io.Copy(io.Discard, req.Body); err != nil {
				return nil, err
			}
		}
		switch req.URL.Query().Get("comp") {
		case "block":
			if blocks.Add(1) == 4 {
				close(allBlocks)
			}
			select {
			case <-allBlocks:
			case <-req.Context().Done():
				return nil, req.Context().Err()
			}
		case "blocklist":
			committed = true
		default:
			t.Errorf("unexpected Blob upload request: %s", req.URL.Path)
		}
		return &http.Response{StatusCode: http.StatusCreated, Header: make(http.Header),
			Body: io.NopCloser(strings.NewReader("")), Request: req}, nil
	})
	payload := bytes.NewReader(make([]byte, int(4*ingestoptions.UploadBlockSizeBytes)))
	if err := u.uploadUsingBlobAPI(ctx, "https://example.test/container/data.csv", payload, u.clientOptions); err != nil {
		t.Fatal(err)
	}
	if blocks.Load() != 4 || !committed {
		t.Fatalf("blocks=%d committed=%t, want four overlapping blocks followed by a commit", blocks.Load(), committed)
	}
}

func TestDataLakeUploadHonorsConcurrencyOption(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	firstAppend := make(chan struct{})
	bothAppends := make(chan struct{})
	var appends atomic.Int32
	var flushed bool
	u := newTestUploader(t, ingestoptions.UploadMethodLake, []string{"https://example.test/workspace/folder"},
		WithUploaderMaxConcurrency(2))
	u.clientOptions.Transport = uploadTransportFunc(func(req *http.Request) (*http.Response, error) {
		if req.Body != nil {
			defer req.Body.Close()
			if _, err := io.Copy(io.Discard, req.Body); err != nil {
				return nil, err
			}
		}
		status := http.StatusCreated
		switch req.URL.Query().Get("action") {
		case "append":
			switch appends.Add(1) {
			case 1:
				close(firstAppend)
			case 2:
				close(bothAppends)
			}
			select {
			case <-bothAppends:
			case <-req.Context().Done():
				return nil, req.Context().Err()
			}
			status = http.StatusAccepted
		case "flush":
			flushed = true
			if position := req.URL.Query().Get("position"); position != fmt.Sprint(ingestoptions.UploadBlockSizeBytes+1) {
				t.Errorf("unexpected flush position %s", position)
			}
			status = http.StatusOK
		}
		return &http.Response{StatusCode: status, Header: make(http.Header),
			Body: io.NopCloser(strings.NewReader("")), Request: req}, nil
	})
	reader, writer := io.Pipe()
	defer reader.Close()
	writeDone := make(chan error, 1)
	go func() {
		_, err := writer.Write(make([]byte, int(ingestoptions.UploadBlockSizeBytes)))
		if err == nil {
			// Order counter updates to avoid the upstream race while testing overlapping appends.
			select {
			case <-firstAppend:
			case <-ctx.Done():
				err = ctx.Err()
			}
		}
		if err == nil {
			_, err = writer.Write([]byte("x"))
		}
		writer.CloseWithError(err)
		writeDone <- err
	}()
	err := u.uploadUsingDataLakeAPI(ctx, "https://example.test/workspace/folder/data.csv", reader, u.clientOptions)
	if err != nil {
		cancel()
	}
	reader.CloseWithError(err)
	writeErr := <-writeDone
	if err != nil || writeErr != nil {
		t.Fatalf("configured parallel upload failed: upload=%v source=%v", err, writeErr)
	}
	if appends.Load() != 2 || !flushed {
		t.Fatalf("appends=%d flushed=%t, want two overlapping appends followed by a flush", appends.Load(), flushed)
	}
}

type uploadCredential struct {
	scopes chan []string
}

func (c uploadCredential) GetToken(_ context.Context, options policy.TokenRequestOptions) (azcore.AccessToken, error) {
	c.scopes <- options.Scopes
	return azcore.AccessToken{Token: "storage-token", ExpiresOn: time.Now().Add(time.Hour)}, nil
}

func TestOneLakeAuthentication(t *testing.T) {
	for _, mode := range []string{"credential", "sas", "anonymous"} {
		t.Run(mode, func(t *testing.T) {
			requests := make(chan uploadRequest, 16)
			server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				recordUpload(t, requests, w, r)
			}))
			defer server.Close()
			scopes := make(chan []string, 16)
			opts := []ManagedUploaderOption{
				WithUploaderHTTPClient(server.Client()),
			}
			target := server.URL + "/workspace/lakehouse/Files/Ingestions"
			if mode != "anonymous" {
				target += "?sig=upload-sas"
			}
			if mode == "credential" {
				opts = append(opts, WithUploaderTokenCredential(uploadCredential{scopes}))
			}
			u := newTestUploader(t, ingestoptions.UploadMethodLake, []string{target}, opts...)
			source := ingestoptions.NewStreamSource(io.NopCloser(strings.NewReader("data")), ingestoptions.FormatParquet)
			if _, err := u.Upload(context.Background(), source); err != nil {
				t.Fatal(err)
			}
			count := len(requests)
			if count < 3 {
				t.Fatalf("expected OneLake create, append and flush requests, got %d", count)
			}
			for len(requests) > 0 {
				req := <-requests
				if mode == "credential" {
					if req.headers.Get("Authorization") != "Bearer storage-token" || req.query.Has("sig") {
						t.Error("TokenCredential did not take precedence over SAS")
					}
				} else if req.headers.Get("Authorization") != "" {
					t.Error("unexpected bearer authentication")
				}
				if mode == "sas" && req.query.Get("sig") != "upload-sas" {
					t.Error("SAS missing from OneLake request")
				}
			}
			if mode == "credential" {
				if len(scopes) == 0 || strings.Join(<-scopes, ",") != "https://storage.azure.com/.default" {
					t.Error("unexpected storage token scope")
				}
			}
		})
	}
}

func TestUploadRetryRewindsToZeroAndRecompresses(t *testing.T) {
	payload := "name\nAlice\n"
	const skipped = "skip"
	requests := make(chan uploadRequest, 16)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/first/") {
			reader, err := gzip.NewReader(r.Body)
			if err != nil {
				t.Error(err)
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			body, err := io.ReadAll(reader)
			_ = reader.Close()
			if err != nil || string(body) != payload {
				t.Errorf("first attempt ignored the initial position: %q, %v", body, err)
			}
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		recordUpload(t, requests, w, r)
	}))
	defer server.Close()
	u := newTestUploader(t, ingestoptions.UploadMethodStorage, []string{server.URL + "/first", server.URL + "/second"})
	reader, err := os.CreateTemp(t.TempDir(), "retry-*.csv")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = reader.Close() })
	if _, err := reader.WriteString(skipped + payload); err != nil {
		t.Fatal(err)
	}
	if _, err := reader.Seek(int64(len(skipped)), io.SeekStart); err != nil {
		t.Fatal(err)
	}
	source := ingestoptions.NewStreamSource(reader, ingestoptions.FormatCSV)
	blob, err := u.Upload(context.Background(), source)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(blob.BlobPath(), "/second/") {
		t.Fatalf("did not cycle upload container: %s", blob.BlobPath())
	}
	for len(requests) > 0 {
		req := <-requests
		if req.query.Get("comp") == "block" || req.query.Get("comp") == "" {
			reader, err := gzip.NewReader(bytes.NewReader(req.body))
			if err != nil {
				t.Fatal(err)
			}
			body, err := io.ReadAll(reader)
			_ = reader.Close()
			if err != nil || string(body) != skipped+payload {
				t.Fatalf("retry did not upload from offset zero: %q, %v", body, err)
			}
			return
		}
	}
	t.Fatal("retry did not transfer data")
}

type uploadReadNotifier struct {
	io.Reader
	started chan struct{}
	once    sync.Once
}

func (r *uploadReadNotifier) Read(p []byte) (int, error) {
	r.once.Do(func() { close(r.started) })
	return r.Reader.Read(p)
}

func TestUploadHTTPRetryPreservesSource(t *testing.T) {
	payload := make([]byte, int(ingestoptions.UploadBlockSizeBytes)+128*1024)
	rand.NewChaCha8([32]byte{}).Read(payload)
	for _, tc := range []struct {
		method   ingestoptions.UploadMethod
		compress bool
	}{
		{ingestoptions.UploadMethodStorage, false},
		{ingestoptions.UploadMethodStorage, true},
		{ingestoptions.UploadMethodLake, false},
		{ingestoptions.UploadMethodLake, true},
	} {
		method := tc.method
		t.Run(fmt.Sprintf("%s/gzip=%t", method, tc.compress), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				pipe, writer := io.Pipe()
				defer pipe.Close()
				defer writer.Close()
				input := &uploadReadNotifier{Reader: pipe, started: make(chan struct{})}
				var aborts atomic.Int32
				var sourceOptions []ingestoptions.StreamSourceOption
				if !tc.compress {
					sourceOptions = append(sourceOptions, ingestoptions.DontCompress())
				}
				source := struct {
					ingestoptions.LocalSource
					ReadAborter
				}{
					ingestoptions.NewStreamSource(io.NopCloser(io.MultiReader(bytes.NewReader(payload), input)), ingestoptions.FormatCSV, sourceOptions...),
					func() { aborts.Add(1); pipe.Close() },
				}
				u := newTestUploader(t, method, []string{"https://example.test/workspace/folder"}, WithUploaderMaxConcurrency(2))
				u.clientOptions.Retry.MaxRetries = 1
				u.clientOptions.Retry.RetryDelay = time.Nanosecond
				u.clientOptions.Retry.MaxRetryDelay = time.Nanosecond
				var failed atomic.Bool
				retrying := make(chan struct{})
				var mu sync.Mutex
				blocks := make(map[string][]byte)
				appends := make(map[int64][]byte)
				var uploaded []byte
				var uploadPath string
				u.clientOptions.Transport = uploadTransportFunc(func(req *http.Request) (*http.Response, error) {
					mu.Lock()
					if uploadPath == "" {
						uploadPath = req.URL.Path
					} else if req.URL.Path != uploadPath {
						t.Errorf("HTTP retry changed the upload path: got %q, want %q", req.URL.Path, uploadPath)
					}
					mu.Unlock()
					if req.Body != nil {
						defer req.Body.Close()
					}
					query := req.URL.Query()
					status := http.StatusCreated
					switch {
					case query.Get("resource") == "file":
					case query.Get("comp") == "block" || query.Get("action") == "append":
						if failed.CompareAndSwap(false, true) {
							<-input.started
							close(retrying)
							return &http.Response{StatusCode: http.StatusServiceUnavailable, Header: make(http.Header), Body: http.NoBody, Request: req}, nil
						}
						data, err := io.ReadAll(req.Body)
						if err != nil {
							return nil, err
						}
						mu.Lock()
						if method == ingestoptions.UploadMethodStorage {
							blocks[query.Get("blockid")] = data
						} else {
							position, err := strconv.ParseInt(query.Get("position"), 10, 64)
							if err != nil {
								mu.Unlock()
								return nil, err
							}
							appends[position] = data
							status = http.StatusAccepted
						}
						mu.Unlock()
					case query.Get("comp") == "blocklist":
						var list struct {
							Latest []string `xml:"Latest"`
						}
						if err := xml.NewDecoder(req.Body).Decode(&list); err != nil {
							return nil, err
						}
						mu.Lock()
						for _, id := range list.Latest {
							uploaded = append(uploaded, blocks[id]...)
						}
						mu.Unlock()
					case query.Get("action") == "flush":
						mu.Lock()
						for position := int64(0); ; {
							data, ok := appends[position]
							if !ok {
								break
							}
							uploaded = append(uploaded, data...)
							position += int64(len(data))
						}
						mu.Unlock()
						status = http.StatusOK
					default:
						return nil, fmt.Errorf("unexpected upload request %s", req.URL)
					}
					return &http.Response{StatusCode: status, Header: make(http.Header), Body: http.NoBody, Request: req}, nil
				})
				type outcome struct {
					blob *ingestoptions.BlobSource
					err  error
				}
				done := make(chan outcome, 1)
				go func() {
					blob, err := u.Upload(t.Context(), source)
					done <- outcome{blob, err}
				}()
				<-retrying
				synctest.Wait()
				if aborts.Load() != 0 {
					t.Error("transient HTTP failure aborted owned input before SDK retries were exhausted")
				}
				var got outcome
				var returned bool
				select {
				case got = <-done:
					returned = true
					t.Error("transient HTTP failure prematurely ended the streaming upload")
				default:
				}
				writer.Close()
				if !returned {
					got = <-done
				}
				if got.err != nil || got.blob == nil || aborts.Load() != 0 {
					t.Fatalf("HTTP retry did not recover without closing input: blob=%v err=%v aborts=%d", got.blob, got.err, aborts.Load())
				}
				data := uploaded
				if tc.compress {
					gzipReader, err := gzip.NewReader(bytes.NewReader(uploaded))
					if err != nil {
						t.Fatal(err)
					}
					defer gzipReader.Close()
					data, err = io.ReadAll(gzipReader)
					if err != nil {
						t.Fatal(err)
					}
				}
				if !bytes.Equal(data, payload) {
					t.Fatalf("HTTP retry truncated or changed the upload: bytes=%d want=%d", len(data), len(payload))
				}
			})
		})
	}
}

func TestUploadStorageErrorsCycleContainers(t *testing.T) {
	for _, method := range []ingestoptions.UploadMethod{ingestoptions.UploadMethodStorage, ingestoptions.UploadMethodLake} {
		for _, status := range []int{http.StatusForbidden, http.StatusTooManyRequests} {
			for _, recover := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/status=%d/recover=%t", method, status, recover), func(t *testing.T) {
					const payload = "name\nAlice\n"
					requests := make(chan uploadRequest, 16)
					var failures atomic.Int32
					var nameMu sync.Mutex
					var uploadName string
					server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
						nameMu.Lock()
						name := path.Base(r.URL.Path)
						if uploadName == "" {
							uploadName = name
						} else if name != uploadName {
							t.Errorf("container retry changed the upload name: got %q, want %q", name, uploadName)
						}
						nameMu.Unlock()
						dataRequest := method == ingestoptions.UploadMethodStorage || r.URL.Query().Get("action") == "append"
						if dataRequest && (!recover || strings.HasPrefix(r.URL.Path, "/first/")) {
							if _, err := io.Copy(io.Discard, r.Body); err != nil {
								t.Error(err)
							}
							failures.Add(1)
							w.WriteHeader(status)
							return
						}
						recordUpload(t, requests, w, r)
					}))
					defer server.Close()
					u := newTestUploader(t, method, []string{server.URL + "/first", server.URL + "/second"})
					source := ingestoptions.NewStreamSource(seekableUploadReader{bytes.NewReader([]byte(payload))}, ingestoptions.FormatCSV)
					blob, err := u.Upload(context.Background(), source)
					if !recover {
						var storageErr *azcore.ResponseError
						if blob != nil || !errors.As(err, &storageErr) || storageErr.StatusCode != status || failures.Load() != 2 {
							t.Fatalf("retry exhaustion lost the storage error or returned success: blob=%v err=%v failures=%d",
								blob, err, failures.Load())
						}
						return
					}
					if err != nil || blob == nil || !strings.Contains(blob.BlobPath(), "/second/") || failures.Load() != 1 {
						t.Fatalf("did not recover using the next upload target: blob=%v err=%v failures=%d",
							blob, err, failures.Load())
					}
					var uploaded []byte
					for len(requests) > 0 {
						req := <-requests
						if !strings.HasPrefix(req.path, "/second/") {
							continue
						}
						if req.query.Get("comp") == "block" ||
							method == ingestoptions.UploadMethodStorage && req.query.Get("comp") == "" ||
							req.query.Get("action") == "append" {
							uploaded = append(uploaded, req.body...)
						}
					}
					reader, err := gzip.NewReader(bytes.NewReader(uploaded))
					if err != nil {
						t.Fatal(err)
					}
					body, err := io.ReadAll(reader)
					_ = reader.Close()
					if err != nil || string(body) != payload {
						t.Fatalf("retry did not preserve the complete payload: body=%q err=%v", body, err)
					}
				})
			}
		}
	}
}

func TestUploadRetryLimitsMatchV1(t *testing.T) {
	for _, method := range []ingestoptions.UploadMethod{ingestoptions.UploadMethodStorage, ingestoptions.UploadMethodLake} {
		for _, tc := range []struct {
			name         string
			destinations int
			wantAttempts int
		}{
			{"one-destination", 1, 1},
			{"two-destinations", 2, 2},
			{"three-destinations", 3, 3},
			{"four-destinations", 4, 3},
		} {
			t.Run(method.String()+"/"+tc.name, func(t *testing.T) {
				paths := make([]string, tc.destinations)
				for i := range paths {
					paths[i] = fmt.Sprintf("https://example.test/workspace/destination%d", i)
				}
				u := newTestUploader(t, method, paths)
				var calls []string
				u.clientOptions.Transport = uploadTransportFunc(func(r *http.Request) (*http.Response, error) {
					calls = append(calls, r.URL.Path)
					return &http.Response{
						StatusCode: http.StatusForbidden,
						Header:     make(http.Header),
						Body:       http.NoBody,
						Request:    r,
					}, nil
				})
				source := ingestoptions.NewStreamSource(seekableUploadReader{bytes.NewReader([]byte("data"))}, ingestoptions.FormatParquet)
				ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
				defer cancel()
				blob, err := u.Upload(ctx, source)
				var responseError *azcore.ResponseError
				if blob != nil || !errors.As(err, &responseError) || responseError.StatusCode != http.StatusForbidden {
					t.Fatalf("last storage error was not preserved: blob=%v err=%v", blob, err)
				}
				if len(calls) != tc.wantAttempts {
					t.Fatalf("got %d attempts, want %d: %v", len(calls), tc.wantAttempts, calls)
				}
				for i, path := range calls {
					if !strings.HasPrefix(path, fmt.Sprintf("/workspace/destination%d/", i)) {
						t.Fatalf("attempt %d revisited or skipped a destination: %s", i+1, path)
					}
				}
			})
		}
	}
}

func TestUploadHealthDeprioritizesFailedDestination(t *testing.T) {
	for _, method := range []ingestoptions.UploadMethod{ingestoptions.UploadMethodStorage, ingestoptions.UploadMethodLake} {
		t.Run(method.String(), func(t *testing.T) {
			var failedCalls atomic.Int32
			failing := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.Copy(io.Discard, r.Body)
				failedCalls.Add(1)
				w.WriteHeader(http.StatusForbidden)
			}))
			defer failing.Close()
			requests := make(chan uploadRequest, 32)
			healthy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				recordUpload(t, requests, w, r)
			}))
			defer healthy.Close()
			u := newTestUploader(t, method, []string{failing.URL + "/first", healthy.URL + "/second"})
			for range 4 {
				source := ingestoptions.NewStreamSource(seekableUploadReader{bytes.NewReader([]byte("data"))}, ingestoptions.FormatCSV)
				blob, err := u.Upload(t.Context(), source)
				if err != nil || blob == nil || !strings.HasPrefix(blob.BlobPath(), healthy.URL+"/") {
					t.Fatalf("healthy destination did not succeed: blob=%v err=%v", blob, err)
				}
				for len(requests) > 0 {
					<-requests
				}
			}
			if failedCalls.Load() != 1 {
				t.Fatalf("new uploads continued starting at the unhealthy destination: calls=%d", failedCalls.Load())
			}
		})
	}
}

func TestUploadHealthDoesNotMixBlobAndOneLake(t *testing.T) {
	for _, method := range []ingestoptions.UploadMethod{ingestoptions.UploadMethodDefault, ingestoptions.UploadMethodStorage, ingestoptions.UploadMethodLake} {
		for _, preference := range []string{"Lake", "Storage"} {
			t.Run(fmt.Sprintf("%s/preference=%s", method, preference), func(t *testing.T) {
				response := &config.ConfigurationResponse{ContainerSettings: &config.ContainerSettings{
					PreferredUploadMethod: preference,
					Containers: []config.ContainerInfo{
						{Path: "https://first.example/blob"},
						{Path: "https://second.example/blob"},
					},
					LakeFolders: []config.ContainerInfo{
						{Path: "https://first.example/workspace/first"},
						{Path: "https://first.example/workspace/second"},
					},
				}}
				cached := config.NewCachedConfigurationData(response)
				u, err := NewManagedUploader(WithUploaderConfigCache(cachedUploadConfig{cached}),
					WithUploaderUploadMethod(method))
				if err != nil {
					t.Fatal(err)
				}
				u.clientOptions.Retry.MaxRetries = -1
				var calls []string
				u.clientOptions.Transport = uploadTransportFunc(func(r *http.Request) (*http.Response, error) {
					calls = append(calls, r.URL.Host+r.URL.Path)
					return &http.Response{StatusCode: http.StatusForbidden, Header: make(http.Header),
						Body: http.NoBody, Request: r}, nil
				})
				effective := method
				if effective == ingestoptions.UploadMethodDefault {
					effective = ingestoptions.UploadMethodStorage
					if preference == "Lake" {
						effective = ingestoptions.UploadMethodLake
					}
				}
				var selected, untouched = cached.StorageContainerList(), cached.LakeContainerList()
				prefix := "/blob/"
				if effective == ingestoptions.UploadMethodLake {
					selected, untouched = untouched, selected
					prefix = "/workspace/"
				}
				// Preexisting failures in the selected type must not switch the upload type.
				selected.ReportResult(selected.Get(0), false)
				selected.ReportResult(selected.Get(1), false)
				source := ingestoptions.NewStreamSource(seekableUploadReader{bytes.NewReader([]byte("data"))}, ingestoptions.FormatParquet)
				blob, err := u.Upload(t.Context(), source)
				if blob != nil || err == nil || len(calls) != 2 {
					t.Fatalf("expected two failing attempts within the selected type: blob=%v err=%v calls=%v", blob, err, calls)
				}
				for _, path := range calls {
					if !strings.Contains(path, prefix) {
						t.Fatalf("retry switched upload type: effective=%s request=%s", effective, path)
					}
				}
				if untouched.Ranked()[0] != untouched.Get(0) {
					t.Fatal("selected upload type changed the other type's health or counter")
				}
			})
		}
	}
}

func TestUploadNonSeekableStorageErrorsAreNotReportedAsSuccess(t *testing.T) {
	for _, method := range []ingestoptions.UploadMethod{ingestoptions.UploadMethodStorage, ingestoptions.UploadMethodLake} {
		t.Run(method.String(), func(t *testing.T) {
			var calls atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				calls.Add(1)
				w.WriteHeader(http.StatusForbidden)
			}))
			defer server.Close()
			u := newTestUploader(t, method, []string{server.URL + "/container"})
			source := ingestoptions.NewStreamSource(io.NopCloser(strings.NewReader("data")), ingestoptions.FormatCSV)
			blob, err := u.Upload(context.Background(), source)
			var responseError *azcore.ResponseError
			if blob != nil || !errors.As(err, &responseError) || responseError.StatusCode != http.StatusForbidden {
				t.Fatalf("expected preserved upload error, got blob=%v err=%v", blob, err)
			}
			if calls.Load() != 1 {
				t.Errorf("non-seekable stream failure was retried %d times", calls.Load())
			}
		})
	}
}

func TestUploadNonSeekableFailureDoesNotRetryConsumedData(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		calls.Add(1)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer server.Close()
	u := newTestUploader(t, ingestoptions.UploadMethodStorage, []string{server.URL + "/first", server.URL + "/second"})
	source := ingestoptions.NewStreamSource(io.NopCloser(strings.NewReader("data")), ingestoptions.FormatCSV)
	blob, err := u.Upload(context.Background(), source)
	var responseError *azcore.ResponseError
	if blob != nil || !errors.As(err, &responseError) || !strings.Contains(err.Error(), "non-seekable") || calls.Load() != 1 {
		t.Fatalf("unsafe stream retry: blob=%v err=%v requests=%d", blob, err, calls.Load())
	}
}

type uploadTransportFunc func(*http.Request) (*http.Response, error)

func (f uploadTransportFunc) Do(req *http.Request) (*http.Response, error) { return f(req) }

func TestUploadCancellation(t *testing.T) {
	for _, method := range []ingestoptions.UploadMethod{ingestoptions.UploadMethodStorage, ingestoptions.UploadMethodLake} {
		t.Run(method.String(), func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			u := newTestUploader(t, method, []string{"https://example.test/workspace/folder", "https://other.test/workspace/folder"})
			u.clientOptions.Transport = uploadTransportFunc(func(req *http.Request) (*http.Response, error) {
				deadline, ok := req.Context().Deadline()
				if !ok || time.Until(deadline) > ingestoptions.BlobUploadTimeout {
					t.Error("upload timeout was not applied")
				}
				cancel()
				return nil, req.Context().Err()
			})
			source := ingestoptions.NewStreamSource(io.NopCloser(strings.NewReader("data")), ingestoptions.FormatCSV)
			blob, err := u.Upload(ctx, source)
			if blob != nil || !errors.Is(err, context.Canceled) {
				t.Fatalf("cancellation was not propagated: blob=%v err=%v", blob, err)
			}
			containers, err := u.doSelectContainers(context.Background(), method)
			if err != nil {
				t.Fatal(err)
			}
			for _, index := range []int{1, 0} {
				if containers.Ranked()[0] != containers.Get(index) {
					t.Fatal("caller cancellation lowered destination health")
				}
			}
		})
	}
}

func TestUploadReadFailure(t *testing.T) {
	want := errors.New("source read failed")
	for _, method := range []ingestoptions.UploadMethod{ingestoptions.UploadMethodStorage, ingestoptions.UploadMethodLake} {
		t.Run(method.String(), func(t *testing.T) {
			requests := make(chan uploadRequest, 16)
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				recordUpload(t, requests, w, r)
			}))
			defer server.Close()
			u := newTestUploader(t, method, []string{server.URL + "/workspace/folder", "https://other.test/workspace/folder"})
			source := ingestoptions.NewStreamSource(io.NopCloser(iotest.ErrReader(want)), ingestoptions.FormatCSV)
			blob, err := u.Upload(context.Background(), source)
			if blob != nil || !errors.Is(err, want) {
				t.Fatalf("source failure was not preserved: blob=%v err=%v", blob, err)
			}
			containers, err := u.doSelectContainers(context.Background(), method)
			if err != nil {
				t.Fatal(err)
			}
			for _, index := range []int{1, 0} {
				if containers.Ranked()[0] != containers.Get(index) {
					t.Fatal("local read failure lowered destination health")
				}
			}
		})
	}
}
