// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package azkustoingestv2

import (
	"context"
	"fmt"
	"net/http"
	"net/url"
	"strings"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/blob"
)

// The azkustoingest module estimates uncompressed blob content at an 11:1 compression ratio.
const estimatedBlobCompressionFactor int64 = 11

func fetchManagedBlobSize(ctx context.Context, blobPath string, httpClient *http.Client) (int64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	lowerPath := strings.ToLower(blobPath)
	if strings.Contains(lowerPath, "managed_identity=") || strings.Contains(lowerPath, "token=") {
		return 0, nil
	}
	parsed, err := url.Parse(blobPath)
	if err != nil {
		return 0, err
	}
	// Like azkustoingest, leave non-Azure and service-authenticated URI sizes unknown.
	if !strings.Contains(parsed.Hostname(), ".blob.") {
		return 0, nil
	}
	if parsed.Scheme != "https" {
		return 0, fmt.Errorf("blob URI scheme must be https")
	}
	escapedPath := parsed.EscapedPath()
	var escapedKey string
	var hasSharedKey bool
	if parsed.RawQuery == "" {
		escapedPath, escapedKey, hasSharedKey = strings.Cut(escapedPath, ";")
	}
	// Split literal authentication suffixes before decoding filename characters.
	objectPath, err := url.PathUnescape(escapedPath)
	if err != nil {
		return 0, fmt.Errorf("decode blob path: %w", err)
	}
	parts := strings.SplitN(strings.TrimLeft(objectPath, "/"), "/", 2)
	if len(parts) != 2 || parts[0] == "" || parts[1] == "" {
		return 0, fmt.Errorf("blob URI must contain a container and blob name")
	}

	options := &blob.ClientOptions{ClientOptions: azcore.ClientOptions{Transport: httpClient}}
	var client *blob.Client
	if hasSharedKey {
		key, err := url.PathUnescape(escapedKey)
		if err != nil {
			return 0, fmt.Errorf("decode blob shared key: %w", err)
		}
		account, _, _ := strings.Cut(parsed.Hostname(), ".")
		credential, err := blob.NewSharedKeyCredential(account, key)
		if err != nil {
			return 0, err
		}
		parsed.Path = objectPath
		parsed.RawPath = escapedPath
		client, err = blob.NewClientWithSharedKeyCredential(parsed.String(), credential, options)
		if err != nil {
			return 0, err
		}
	} else {
		client, err = blob.NewClientWithNoCredential(blobPath, options)
		if err != nil {
			return 0, err
		}
	}
	properties, err := client.GetProperties(ctx, nil)
	if err != nil {
		return 0, err
	}
	if properties.ContentLength == nil || *properties.ContentLength < 0 {
		return 0, fmt.Errorf("blob properties did not contain a valid content length")
	}
	return *properties.ContentLength, nil
}
