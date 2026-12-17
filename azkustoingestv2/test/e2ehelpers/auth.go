// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package e2ehelpers

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/cloud"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/policy"
	"github.com/Azure/azure-sdk-for-go/sdk/azidentity"
)

// TokenProviderFromEnvironment supports a static token, service principal, or
// Azure CLI, using cluster auth metadata for the cloud and token audience.
func TokenProviderFromEnvironment(ctx context.Context, endpoint string, httpClient *http.Client) (TokenProvider, error) {
	if token := os.Getenv("KUSTO_ACCESS_TOKEN"); token != "" {
		return func(context.Context) (string, error) { return token, nil }, nil
	}
	endpoint, err := validateEndpoint(endpoint)
	if err != nil {
		return nil, err
	}
	if httpClient == nil {
		httpClient = &http.Client{Timeout: 30 * time.Second}
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint+"/v1/rest/auth/metadata", nil)
	if err != nil {
		return nil, err
	}
	response, err := httpClient.Do(req)
	if err != nil {
		return nil, fmt.Errorf("fetching E2E authentication metadata: %w", err)
	}
	// Older clusters without metadata use the public-cloud defaults.
	legacy := response.StatusCode == http.StatusNotFound
	var body []byte
	if legacy {
		if err := response.Body.Close(); err != nil {
			return nil, fmt.Errorf("closing legacy E2E metadata response: %w", err)
		}
	} else {
		body, err = readResponse(response)
		if err != nil {
			return nil, err
		}
	}
	authority, resource := "https://login.microsoftonline.com", "https://kusto.kusto.windows.net"
	if !legacy && len(body) > 0 {
		var metadata struct {
			AzureAD struct {
				LoginEndpoint          string
				KustoServiceResourceID string `json:"KustoServiceResourceId"`
				LoginMfaRequired       bool
			}
		}
		if err := json.Unmarshal(body, &metadata); err != nil {
			return nil, fmt.Errorf("decoding E2E authentication metadata: %w", err)
		}
		authority, resource = metadata.AzureAD.LoginEndpoint, metadata.AzureAD.KustoServiceResourceID
		if authority == "" || resource == "" {
			return nil, fmt.Errorf("E2E authentication metadata lacks authority or resource")
		}
		if metadata.AzureAD.LoginMfaRequired {
			resource = strings.Replace(resource, ".kusto.", ".kustomfa.", 1)
		}
	}
	options := azcore.ClientOptions{
		Cloud:     cloud.Configuration{ActiveDirectoryAuthorityHost: authority},
		Transport: httpClient,
	}
	var credential azcore.TokenCredential
	clientID, secret, tenantID := os.Getenv("AZURE_CLIENT_ID"), os.Getenv("AZURE_CLIENT_SECRET"), os.Getenv("AZURE_TENANT_ID")
	if clientID != "" && secret != "" && tenantID != "" {
		credential, err = azidentity.NewClientSecretCredential(tenantID, clientID, secret,
			&azidentity.ClientSecretCredentialOptions{ClientOptions: options})
	} else {
		credential, err = azidentity.NewAzureCLICredential(nil)
	}
	if err != nil {
		return nil, fmt.Errorf("creating E2E Azure credential: %w", err)
	}
	scope := strings.TrimRight(resource, "/") + "/.default"
	return func(ctx context.Context) (string, error) {
		token, err := credential.GetToken(ctx, policy.TokenRequestOptions{Scopes: []string{scope}})
		return token.Token, err
	}, nil
}
