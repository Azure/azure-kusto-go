// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package httpclient

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"sync"

	"github.com/Azure/azure-kusto-go/azkustoingestv2/ingestoptions"
	"github.com/Azure/azure-kusto-go/azkustoingestv2/internal/endpoints"
)

const authMetadataPath = "/v1/rest/auth/metadata"

type cachedLoginEndpoint struct {
	mu       sync.Mutex
	inflight chan struct{}
	ready    bool
	endpoint string
}

var loginEndpointCache sync.Map

var defaultLoginEndpoint = func() string {
	if value, ok := os.LookupEnv("AadAuthorityUri"); ok {
		return value
	}
	return endpoints.DefaultLoginEndpoint
}()

func (c *BaseClient) validateEndpoint(ctx context.Context, endpoint *url.URL) error {
	if err := endpoints.ValidateEndpointTransport(endpoint.String(), c.tokenProvider != nil); err != nil {
		return err
	}
	origin := (&url.URL{Scheme: endpoint.Scheme, Host: endpoint.Host}).String()
	if _, ok := c.validatedEndpoints.Load(origin); ok {
		return nil
	}
	loginEndpoint, err := getLoginEndpoint(ctx, origin, c.httpClient)
	if err != nil {
		return ingestoptions.NewIngestServiceError(
			"could not validate endpoint: failed to retrieve auth metadata: "+err.Error(),
			err, 0, "AUTH_METADATA_ERROR")
	}
	trusted := endpoints.NewKustoTrustedEndpoints(loginEndpoint, nil)
	if err := trusted.ValidateEndpointURL(origin, c.skipSecurityChecks); err != nil {
		return err
	}
	c.validatedEndpoints.Store(origin, struct{}{})
	return nil
}

func getLoginEndpoint(ctx context.Context, origin string, client *http.Client) (string, error) {
	value, _ := loginEndpointCache.LoadOrStore(origin, &cachedLoginEndpoint{})
	cached := value.(*cachedLoginEndpoint)
	for {
		if err := ctx.Err(); err != nil {
			return "", err
		}
		cached.mu.Lock()
		if cached.ready {
			endpoint := cached.endpoint
			cached.mu.Unlock()
			return endpoint, nil
		}
		if cached.inflight != nil {
			inflight := cached.inflight
			cached.mu.Unlock()
			select {
			case <-inflight:
				continue
			case <-ctx.Done():
				return "", ctx.Err()
			}
		}
		cached.inflight = make(chan struct{})
		cached.mu.Unlock()

		endpoint, err := fetchLoginEndpoint(ctx, origin, client)
		cached.mu.Lock()
		if err == nil {
			cached.endpoint, cached.ready = endpoint, true
		}
		close(cached.inflight)
		cached.inflight = nil
		cached.mu.Unlock()
		return endpoint, err
	}
}

func fetchLoginEndpoint(ctx context.Context, origin string, client *http.Client) (string, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, origin+authMetadataPath, nil)
	if err != nil {
		return "", err
	}
	resp, err := doWithRedirectProtection(client, req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= http.StatusMultipleChoices && resp.StatusCode != http.StatusNotFound {
		return "", fmt.Errorf("error %s when querying endpoint %s", resp.Status, req.URL)
	}
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return "", err
	}
	loginEndpoint := defaultLoginEndpoint
	if len(body) != 0 {
		var metadata struct {
			AzureAD struct {
				LoginEndpoint string
			}
		}
		if err := json.Unmarshal(body, &metadata); err != nil {
			return "", err
		}
		loginEndpoint = metadata.AzureAD.LoginEndpoint
	}
	return loginEndpoint, nil
}
