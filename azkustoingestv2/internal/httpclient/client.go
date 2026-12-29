// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package httpclient

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"

	"github.com/google/uuid"

	"github.com/Azure/azure-kusto-go/azkustoingestv2/ingestoptions"
)

// TokenProvider returns a bearer token for authentication.
type TokenProvider func(ctx context.Context) (string, error)

// TransportError identifies failures from sending a request, rather than local
// validation or authentication. The request may already have reached the service.
type TransportError struct {
	Cause error
}

func (e *TransportError) Error() string { return e.Cause.Error() }
func (e *TransportError) Unwrap() error { return e.Cause }

// BaseClient is a shared HTTP client for Kusto REST API calls.
// It handles authentication, tracing headers, timeouts, and JSON serialization.
type BaseClient struct {
	httpClient    *http.Client
	tokenProvider TokenProvider
	clientDetails *ingestoptions.ClientDetails

	validatedEndpoints sync.Map
	skipSecurityChecks bool
}

// Option configures a BaseClient.
type Option func(*BaseClient)

// WithSkipSecurityChecks disables trusted-endpoint validation.
// Authenticated requests still require HTTPS, including localhost and loopback addresses.
func WithSkipSecurityChecks(skip bool) Option {
	return func(b *BaseClient) { b.skipSecurityChecks = skip }
}

// WithHTTPClient sets a custom http.Client.
// Only same-origin redirects are followed, without modifying the supplied client.
func WithHTTPClient(c *http.Client) Option {
	return func(b *BaseClient) { b.httpClient = c }
}

// NewBaseClient creates a new BaseClient.
func NewBaseClient(
	tokenProvider TokenProvider,
	clientDetails *ingestoptions.ClientDetails,
	opts ...Option,
) *BaseClient {
	c := &BaseClient{
		httpClient: &http.Client{
			Timeout: ingestoptions.KustoAPIRequestTimeout,
		},
		tokenProvider: tokenProvider,
		clientDetails: clientDetails,
	}
	for _, opt := range opts {
		opt(c)
	}
	if c.clientDetails == nil {
		c.clientDetails = ingestoptions.NewClientDetails("", "", "")
	}
	return c
}

// Do executes an HTTP request with authentication and tracing headers.
func (c *BaseClient) Do(ctx context.Context, method, url string, body io.Reader, contentType string) (*http.Response, error) {
	return c.DoWithHeaders(ctx, method, url, body, contentType, nil)
}

// DoWithHeaders executes an authenticated request with additional headers.
func (c *BaseClient) DoWithHeaders(ctx context.Context, method, url string, body io.Reader, contentType string, headers http.Header) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, method, url, body)
	if err != nil {
		return nil, fmt.Errorf("failed to create request: %w", err)
	}

	if err := c.validateEndpoint(ctx, req.URL); err != nil {
		if req.Body != nil {
			req.Body.Close()
		}
		return nil, err
	}

	c.setHeaders(req, contentType)
	for name, values := range headers {
		req.Header[http.CanonicalHeaderKey(name)] = append([]string(nil), values...)
	}

	if err := c.setAuth(ctx, req); err != nil {
		return nil, err
	}

	resp, err := doWithRedirectProtection(c.httpClient, req)
	if err != nil {
		return resp, &TransportError{Cause: err}
	}
	return resp, nil
}

// DoJSON executes a request with a JSON body and parses a successful JSON response into result.
// Decoded responses have their body consumed, closed, and replaced with http.NoBody.
// Other response bodies remain caller-owned.
func (c *BaseClient) DoJSON(ctx context.Context, method, url string, requestBody any, result any) (*http.Response, error) {
	var body io.Reader
	if requestBody != nil {
		data, err := json.Marshal(requestBody)
		if err != nil {
			return nil, fmt.Errorf("failed to marshal request body: %w", err)
		}
		body = bytes.NewReader(data)
	}

	resp, err := c.Do(ctx, method, url, body, "application/json")
	if err != nil {
		return resp, err
	}

	if result != nil && resp.StatusCode >= 200 && resp.StatusCode < 300 {
		defer func() {
			resp.Body.Close()
			resp.Body = http.NoBody
		}()
		respBody, err := io.ReadAll(resp.Body)
		if err != nil {
			return resp, fmt.Errorf("failed to read response body: %w", err)
		}
		if len(respBody) > 0 {
			if err := json.Unmarshal(respBody, result); err != nil {
				return resp, fmt.Errorf("failed to unmarshal response: %w", err)
			}
		}
	}

	return resp, nil
}

// setHeaders applies standard Kusto API headers to the request.
func (c *BaseClient) setHeaders(req *http.Request, contentType string) {
	if contentType == "" {
		contentType = "application/json"
	}
	req.Header.Set(ingestoptions.HeaderContentType, contentType)
	req.Header.Set(ingestoptions.HeaderAccept, "application/json")
	req.Header.Set(ingestoptions.HeaderMSVersion, ingestoptions.KustoAPIVersion)
	req.Header.Set(ingestoptions.HeaderConnection, "keep-alive")
	req.Header.Set(ingestoptions.HeaderMSClientRequestID, fmt.Sprintf("KIC.execute;%s", uuid.New().String()))

	if c.clientDetails != nil {
		req.Header.Set(ingestoptions.HeaderMSApp, c.clientDetails.EffectiveApplicationForTracing())
		req.Header.Set(ingestoptions.HeaderMSUser, c.clientDetails.EffectiveUserNameForTracing())
		req.Header.Set(ingestoptions.HeaderMSClientVersion, c.clientDetails.ClientHeader())
	}
}

// setAuth sets the Authorization header.
func (c *BaseClient) setAuth(ctx context.Context, req *http.Request) error {
	if c.tokenProvider != nil {
		token, err := c.tokenProvider(ctx)
		if err != nil {
			return fmt.Errorf("failed to get auth token: %w", err)
		}
		if token != "" {
			req.Header.Set("Authorization", fmt.Sprintf("Bearer %s", token))
		}
	}

	return nil
}

func doWithRedirectProtection(client *http.Client, req *http.Request) (*http.Response, error) {
	privateClient := *client
	checkRedirect := client.CheckRedirect
	origin := *req.URL
	privateClient.CheckRedirect = func(next *http.Request, via []*http.Request) error {
		if checkRedirect != nil {
			if err := checkRedirect(next, via); err != nil {
				return err
			}
		} else if len(via) >= 10 {
			return errors.New("stopped after 10 redirects")
		}
		// Check after the caller's policy, which may rewrite the destination.
		if len(via) > 0 && via[len(via)-1].URL.Scheme == "https" && next.URL.Scheme == "http" {
			return ingestoptions.NewIngestClientError("cannot follow redirect from HTTPS to HTTP", nil, true)
		}
		if !sameOrigin(&origin, next.URL) {
			return ingestoptions.NewIngestClientError("cannot follow cross-origin redirect", nil, true)
		}
		return nil
	}
	return privateClient.Do(req)
}

func sameOrigin(a, b *url.URL) bool {
	return strings.EqualFold(a.Scheme, b.Scheme) &&
		strings.EqualFold(a.Hostname(), b.Hostname()) &&
		originPort(a) == originPort(b)
}

func originPort(u *url.URL) string {
	if port := u.Port(); port != "" {
		return port
	}
	switch strings.ToLower(u.Scheme) {
	case "https":
		return "443"
	case "http":
		return "80"
	default:
		return ""
	}
}

// HTTPClient returns the underlying http.Client.
func (c *BaseClient) HTTPClient() *http.Client {
	return c.httpClient
}
