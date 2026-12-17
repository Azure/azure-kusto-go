// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package httpclient

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"

	"github.com/Azure/azure-kusto-go/azkustoingestv2/ingestoptions"
)

func TestBaseClient_HeadersSet(t *testing.T) {
	var capturedHeaders http.Header

	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == authMetadataPath {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		capturedHeaders = r.Header.Clone()
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()

	details := ingestoptions.NewClientDetails("myApp", "myUser", "1.0.0")
	client := NewBaseClient(
		func(ctx context.Context) (string, error) { return "test-token", nil },
		details,
		WithHTTPClient(server.Client()),
	)

	_, err := client.Do(context.Background(), "GET", server.URL, nil, "")
	if err != nil {
		t.Fatal(err)
	}

	// Verify required headers
	assertHeader(t, capturedHeaders, "Authorization", "Bearer test-token")
	assertHeader(t, capturedHeaders, ingestoptions.HeaderMSApp, "myApp")
	assertHeader(t, capturedHeaders, ingestoptions.HeaderMSUser, "myUser")
	assertHeader(t, capturedHeaders, ingestoptions.HeaderMSVersion, ingestoptions.KustoAPIVersion)
	assertHeader(t, capturedHeaders, ingestoptions.HeaderConnection, "keep-alive")
	assertHeader(t, capturedHeaders, ingestoptions.HeaderAccept, "application/json")
	assertHeader(t, capturedHeaders, ingestoptions.HeaderContentType, "application/json")

	// Client version should contain "1.0.0"
	cv := capturedHeaders.Get(ingestoptions.HeaderMSClientVersion)
	if !strings.Contains(cv, "1.0.0") {
		t.Errorf("expected client version to contain '1.0.0', got %q", cv)
	}

	// Client request ID should start with "KIC.execute;"
	crid := capturedHeaders.Get(ingestoptions.HeaderMSClientRequestID)
	if !strings.HasPrefix(crid, "KIC.execute;") {
		t.Errorf("expected client request ID to start with 'KIC.execute;', got %q", crid)
	}
}

func TestBaseClient_RequestHeadersArePerRequest(t *testing.T) {
	requests := make(chan http.Header, 1)
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == authMetadataPath {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		requests <- r.Header.Clone()
		w.WriteHeader(http.StatusOK)
	}))
	defer server.Close()
	client := NewBaseClient(
		func(context.Context) (string, error) { return "test-token", nil },
		ingestoptions.NewClientDetails("myApp", "myUser", "1.0.0"),
		WithHTTPClient(server.Client()),
	)
	response, err := client.DoWithHeaders(context.Background(), "POST", server.URL,
		strings.NewReader("payload"), "application/octet-stream",
		http.Header{"Content-Encoding": []string{"gzip"}})
	if err != nil {
		t.Fatal(err)
	}
	response.Body.Close()
	headers := <-requests
	assertHeader(t, headers, "Content-Encoding", "gzip")
	assertHeader(t, headers, "Authorization", "Bearer test-token")
	assertHeader(t, headers, ingestoptions.HeaderMSApp, "myApp")

	response, err = client.Do(context.Background(), "GET", server.URL, nil, "")
	if err != nil {
		t.Fatal(err)
	}
	response.Body.Close()
	assertHeader(t, <-requests, "Content-Encoding", "")
}

func TestBaseClient_DoJSON(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == authMetadataPath {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		body, _ := io.ReadAll(r.Body)
		var req map[string]string
		json.Unmarshal(body, &req)

		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]string{
			"echo": req["message"],
		})
	}))
	defer server.Close()

	client := NewBaseClient(nil, nil, WithHTTPClient(server.Client()))

	var result map[string]string
	_, err := client.DoJSON(context.Background(), "POST", server.URL,
		map[string]string{"message": "hello"},
		&result,
	)
	if err != nil {
		t.Fatal(err)
	}
	if result["echo"] != "hello" {
		t.Errorf("expected echo='hello', got %q", result["echo"])
	}
}

func TestParseErrorResponse_OneAPI(t *testing.T) {
	errorBody := `{"error":{"code":"BadRequest","message":"test error","@type":"Kusto.DataNode","@permanent":true,"@failureCode":"400"}}`

	resp := &http.Response{
		StatusCode: 400,
		Body:       io.NopCloser(strings.NewReader(errorBody)),
	}

	err := ParseErrorResponse(resp)
	if err == nil {
		t.Fatal("expected error")
	}

	reqErr, ok := err.(*ingestoptions.IngestRequestError)
	if !ok {
		t.Fatalf("expected IngestRequestError, got %T", err)
	}
	if !reqErr.IsPermanent {
		t.Error("expected permanent error")
	}
	if reqErr.FailureCode != 400 {
		t.Errorf("expected failure code 400, got %d", reqErr.FailureCode)
	}
}

func TestParseErrorResponse_404(t *testing.T) {
	errorBody := `{"error":{"code":"NotFound","message":"not found","@permanent":true}}`

	resp := &http.Response{
		StatusCode: 404,
		Body:       io.NopCloser(strings.NewReader(errorBody)),
	}

	err := ParseErrorResponse(resp)
	if err == nil {
		t.Fatal("expected error")
	}

	// 404 should override to non-permanent → IngestServiceError
	svcErr, ok := err.(*ingestoptions.IngestServiceError)
	if !ok {
		t.Fatalf("expected IngestServiceError for 404, got %T", err)
	}
	if svcErr.IsPermanent {
		t.Error("404 should be non-permanent")
	}
	if svcErr.FailureSubCode != "NETWORK_ERROR" {
		t.Errorf("expected NETWORK_ERROR sub-code, got %q", svcErr.FailureSubCode)
	}
}

func TestParseErrorResponse_NonJSON(t *testing.T) {
	resp := &http.Response{
		StatusCode: 500,
		Body:       io.NopCloser(strings.NewReader("Internal Server Error")),
	}

	err := ParseErrorResponse(resp)
	if err == nil {
		t.Fatal("expected error")
	}
	if !strings.Contains(err.Error(), "500") {
		t.Errorf("error should contain status code 500, got %q", err.Error())
	}
}

func assertHeader(t *testing.T, headers http.Header, key, expected string) {
	t.Helper()
	got := headers.Get(key)
	if got != expected {
		t.Errorf("header %q: expected %q, got %q", key, expected, got)
	}
}

type endpointTransport func(*http.Request) (*http.Response, error)

type endpointRequestBody struct {
	io.Reader
	closed bool
}

func (b *endpointRequestBody) Close() error {
	b.closed = true
	return nil
}

func (f endpointTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

func TestBaseClientBlocksHTTPSRedirectDowngrade(t *testing.T) {
	for _, tc := range []struct {
		name     string
		metadata bool
		extraHop bool
		skip     bool
	}{
		{"service", false, false, false},
		{"service-later-hop", false, true, false},
		{"service-security-bypass", false, false, true},
		{"metadata", true, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			origin := metadataTestURL()
			plainRequests, tokenCalls, redirectChecks := 0, 0, 0
			httpClient := &http.Client{
				CheckRedirect: func(*http.Request, []*http.Request) error {
					redirectChecks++
					return nil
				},
				Transport: endpointTransport(func(req *http.Request) (*http.Response, error) {
					if req.Body != nil {
						req.Body.Close()
					}
					if req.URL.Scheme == "http" {
						plainRequests++
						return &http.Response{StatusCode: http.StatusNotFound, Body: http.NoBody, Request: req}, nil
					}
					if req.URL.Path == authMetadataPath && !tc.metadata {
						return &http.Response{StatusCode: http.StatusNotFound, Body: http.NoBody, Request: req}, nil
					}
					if tc.metadata {
						assertHeader(t, req.Header, "Authorization", "")
					} else {
						assertHeader(t, req.Header, "Authorization", "Bearer token")
					}
					target := "http://" + req.URL.Host + req.URL.Path
					if tc.extraHop && req.URL.Path == "/start" {
						target = origin + "/middle"
					}
					return &http.Response{StatusCode: http.StatusTemporaryRedirect,
						Header: http.Header{"Location": []string{target}},
						Body:   http.NoBody, Request: req}, nil
				}),
			}
			client := NewBaseClient(func(context.Context) (string, error) {
				tokenCalls++
				return "token", nil
			}, nil, WithHTTPClient(httpClient), WithSkipSecurityChecks(tc.skip))
			response, err := client.Do(t.Context(), http.MethodPost, origin+"/start", strings.NewReader("payload"), "")
			if response != nil {
				response.Body.Close()
			}
			var clientErr *ingestoptions.IngestClientError
			if !errors.As(err, &clientErr) || !clientErr.IsPermanent || plainRequests != 0 {
				t.Fatalf("downgrade must fail before any plaintext request: err=%v plainRequests=%d", err, plainRequests)
			}
			wantTokens := 1
			if tc.metadata {
				wantTokens = 0
			}
			if tokenCalls != wantTokens {
				t.Fatalf("token calls = %d, want %d", tokenCalls, wantTokens)
			}
			previousChecks := redirectChecks
			if err := httpClient.CheckRedirect(nil, nil); err != nil || redirectChecks != previousChecks+1 {
				t.Fatalf("caller redirect policy was modified: err=%v calls=%d", err, redirectChecks)
			}
		})
	}
}

func TestBaseClientProtectsRedirectOrigin(t *testing.T) {
	for _, status := range []int{http.StatusTemporaryRedirect, http.StatusPermanentRedirect} {
		for _, tc := range []struct {
			name        string
			targetHost  string
			port        string
			rewrite     string
			skip        bool
			wantBlocked bool
		}{
			{name: "same-origin"},
			{name: "same-origin-default-port", port: "443"},
			{name: "cross-host", targetHost: "untrusted.example", wantBlocked: true},
			{name: "cross-port", port: "8443", wantBlocked: true},
			{name: "caller-rewrites-cross-origin", rewrite: "cross-origin", wantBlocked: true},
			{name: "caller-restores-origin", targetHost: "untrusted.example", rewrite: "same-origin"},
			{name: "security-bypass", targetHost: "untrusted.example", skip: true, wantBlocked: true},
		} {
			t.Run(strconv.Itoa(status)+"/"+tc.name, func(t *testing.T) {
				origin := metadataTestURL()
				originHost := strings.TrimPrefix(origin, "https://")
				targetHost := originHost
				if tc.targetHost != "" {
					targetHost = tc.targetHost
				}
				if tc.port != "" {
					targetHost += ":" + tc.port
				}
				calls := 0
				const payload = `{"blobUrl":"https://storage.blob.core.windows.net/c/data.csv?sig=test-sas"}`
				httpClient := &http.Client{
					Transport: endpointTransport(func(req *http.Request) (*http.Response, error) {
						if req.URL.Path == authMetadataPath {
							return &http.Response{StatusCode: http.StatusNotFound, Body: http.NoBody, Request: req}, nil
						}
						calls++
						body, err := io.ReadAll(req.Body)
						req.Body.Close()
						if err != nil {
							return nil, err
						}
						if req.Method != http.MethodPost || string(body) != payload {
							t.Errorf("redirect changed the POST payload: method=%s body=%s", req.Method, body)
						}
						if calls == 1 {
							return &http.Response{StatusCode: status,
								Header: http.Header{"Location": []string{"https://" + targetHost + "/end"}},
								Body:   http.NoBody, Request: req}, nil
						}
						return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody, Request: req}, nil
					}),
				}
				if tc.rewrite != "" {
					httpClient.CheckRedirect = func(next *http.Request, _ []*http.Request) error {
						next.URL.Host = originHost
						if tc.rewrite == "cross-origin" {
							next.URL.Host = "untrusted.example"
						}
						return nil
					}
				}
				client := NewBaseClient(func(context.Context) (string, error) { return "token", nil }, nil,
					WithHTTPClient(httpClient), WithSkipSecurityChecks(tc.skip))
				response, err := client.Do(t.Context(), http.MethodPost, origin+"/start", strings.NewReader(payload), "application/json")
				if response != nil {
					response.Body.Close()
				}
				if tc.wantBlocked {
					var clientErr *ingestoptions.IngestClientError
					if !errors.As(err, &clientErr) || !clientErr.IsPermanent || calls != 1 {
						t.Fatalf("cross-origin POST was not blocked: requests=%d error=%v", calls, err)
					}
				} else if err != nil || response == nil || response.StatusCode != http.StatusOK || calls != 2 {
					t.Fatalf("same-origin POST was not preserved: requests=%d response=%v error=%v", calls, response, err)
				}
			})
		}
	}
}

func TestBaseClientPreservesRedirectPolicy(t *testing.T) {
	policyError := errors.New("caller rejected redirect")
	for _, tc := range []struct {
		name        string
		scheme      string
		target      string
		auth        bool
		redirects   int
		policy      func(*http.Request, []*http.Request) error
		wantErr     error
		wantStatus  int
		wantCalls   int
		wantLimit   bool
		wantBlocked bool
	}{
		{name: "https", scheme: "https", target: "https", auth: true, redirects: 1, wantStatus: http.StatusOK, wantCalls: 2},
		{name: "http-without-auth", scheme: "http", target: "http", redirects: 1, wantStatus: http.StatusOK, wantCalls: 2},
		{name: "upgrade-without-auth", scheme: "http", target: "https", redirects: 1, wantBlocked: true, wantCalls: 1},
		{name: "caller-error", scheme: "https", target: "https", auth: true, redirects: 1,
			policy: func(*http.Request, []*http.Request) error { return policyError }, wantErr: policyError, wantCalls: 1},
		{name: "caller-stops", scheme: "https", target: "https", auth: true, redirects: 1,
			policy:     func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
			wantStatus: http.StatusTemporaryRedirect, wantCalls: 1},
		{name: "caller-rewrites-destination", scheme: "https", target: "https", auth: true, redirects: 1,
			policy:    func(req *http.Request, _ []*http.Request) error { req.URL.Scheme = "http"; return nil },
			wantCalls: 1, wantBlocked: true},
		{name: "default-limit", scheme: "https", target: "https", auth: true, redirects: 12, wantCalls: 10, wantLimit: true},
		{name: "caller-allows-longer-chain", scheme: "https", target: "https", auth: true, redirects: 12,
			policy: func(*http.Request, []*http.Request) error { return nil }, wantStatus: http.StatusOK, wantCalls: 13},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := 0
			httpClient := &http.Client{
				CheckRedirect: tc.policy,
				Transport: endpointTransport(func(req *http.Request) (*http.Response, error) {
					if req.URL.Path == authMetadataPath {
						assertHeader(t, req.Header, "Authorization", "")
						return &http.Response{StatusCode: http.StatusNotFound, Body: http.NoBody, Request: req}, nil
					}
					calls++
					if tc.auth {
						assertHeader(t, req.Header, "Authorization", "Bearer token")
					}
					hop, err := strconv.Atoi(strings.TrimPrefix(req.URL.Path, "/"))
					if err != nil {
						return nil, err
					}
					if hop < tc.redirects {
						return &http.Response{StatusCode: http.StatusTemporaryRedirect,
							Header: http.Header{"Location": []string{tc.target + "://" + req.URL.Host + "/" + strconv.Itoa(hop+1)}},
							Body:   http.NoBody, Request: req}, nil
					}
					return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody, Request: req}, nil
				}),
			}
			var tokenProvider TokenProvider
			if tc.auth {
				tokenProvider = func(context.Context) (string, error) { return "token", nil }
			}
			client := NewBaseClient(tokenProvider, nil, WithHTTPClient(httpClient))
			origin := strings.Replace(metadataTestURL(), "https://", tc.scheme+"://", 1)
			response, err := client.Do(t.Context(), http.MethodGet, origin+"/0", nil, "")
			if response != nil {
				response.Body.Close()
			}
			switch {
			case tc.wantErr != nil:
				if !errors.Is(err, tc.wantErr) {
					t.Fatalf("caller error was not preserved: %v", err)
				}
			case tc.wantBlocked:
				var clientErr *ingestoptions.IngestClientError
				if !errors.As(err, &clientErr) || !clientErr.IsPermanent {
					t.Fatalf("redirect origin protection was bypassed: %v", err)
				}
			case tc.wantLimit:
				if err == nil || !strings.Contains(err.Error(), "stopped after 10 redirects") {
					t.Fatalf("default redirect limit was not preserved: %v", err)
				}
			default:
				if err != nil || response == nil || response.StatusCode != tc.wantStatus {
					t.Fatalf("unexpected redirect result: response=%v err=%v", response, err)
				}
			}
			if calls != tc.wantCalls {
				t.Fatalf("service requests = %d, want %d", calls, tc.wantCalls)
			}
			if tc.policy == nil && httpClient.CheckRedirect != nil {
				t.Fatal("redirect guard modified the caller's HTTP client")
			}
		})
	}
}

func TestBaseClientValidatesEndpointBeforeAuthentication(t *testing.T) {
	for _, tc := range []struct {
		name          string
		url           string
		skip          bool
		wantErr       bool
		loginEndpoint string
	}{
		{"trusted", "https://cluster.kusto.windows.net", false, false, ""},
		{"trusted-http", "http://cluster.kusto.windows.net", false, true, ""},
		{"trusted-http-bypass", "http://cluster.kusto.windows.net", true, true, ""},
		{"custom-http-bypass", "http://custom.example", true, true, ""},
		{"non-loopback-ip", "https://192.0.2.1", false, true, ""},
		{"ipv6-zone", "https://[2001:db8::1%25.attacker.kusto.windows.net]", false, true, ""},
		{"localhost-http", "http://localhost", false, true, ""},
		{"loopback-http", "http://127.0.0.2", false, true, ""},
		{"untrusted", "https://custom.example", false, true, ""},
		{"localhost-lookalike", "https://localhost.example", false, true, ""},
		{"explicit-bypass", "https://custom.example", true, false, ""},
		{"government-cloud", "https://cluster.kusto.usgovcloudapi.net", false, false, "https://login.microsoftonline.us"},
		{"government-in-public-cloud", "https://public-login.kusto.usgovcloudapi.net", false, true, ""},
		{"public-in-government-cloud", "https://wrong-cloud.kusto.windows.net", false, true, "https://login.microsoftonline.us"},
		{"unknown-cloud", "https://unknown-cloud.kusto.windows.net", false, true, "https://unknown.example"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var tokenCalled, transportCalled bool
			loginEndpoint := tc.loginEndpoint
			if loginEndpoint == "" {
				loginEndpoint = "https://login.microsoftonline.com"
			}
			client := NewBaseClient(
				func(context.Context) (string, error) {
					tokenCalled = true
					return "token", nil
				}, nil,
				WithSkipSecurityChecks(tc.skip),
				WithHTTPClient(&http.Client{Transport: endpointTransport(func(req *http.Request) (*http.Response, error) {
					if req.URL.Path == authMetadataPath {
						if req.Header.Get("Authorization") != "" {
							t.Error("metadata request must not carry a token")
						}
						return &http.Response{StatusCode: http.StatusOK,
							Body:    io.NopCloser(strings.NewReader(`{"AzureAD":{"LoginEndpoint":"` + loginEndpoint + `"}}`)),
							Request: req}, nil
					}
					transportCalled = true
					assertHeader(t, req.Header, "Authorization", "Bearer token")
					return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody, Request: req}, nil
				})}),
			)
			body := &endpointRequestBody{Reader: strings.NewReader("data")}
			response, err := client.Do(context.Background(), http.MethodPost, tc.url, body, "")
			if response != nil {
				response.Body.Close()
			}
			if (err != nil) != tc.wantErr {
				t.Fatalf("unexpected request error: %v", err)
			}
			if tc.wantErr {
				if !body.closed {
					t.Error("rejected request body was not closed")
				}
				var clientErr *ingestoptions.IngestClientError
				if !errors.As(err, &clientErr) || !clientErr.IsPermanent {
					t.Fatalf("expected permanent client error, got %v", err)
				}
			}
			if tokenCalled != !tc.wantErr || transportCalled != !tc.wantErr {
				t.Fatalf("unexpected authentication/transport calls: token=%v, transport=%v",
					tokenCalled, transportCalled)
			}
		})
	}
}
