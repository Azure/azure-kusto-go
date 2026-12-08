// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package upload

import (
	"context"
	"fmt"
	"io"
	"net/url"

	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob/blockblob"
	"github.com/Azure/azure-sdk-for-go/sdk/storage/azdatalake/file"

	"github.com/Azure/azure-kusto-go/azkustoingestv2/ingestoptions"
)

func (u *ContainerUploaderBase) uploadUsingBlobAPI(ctx context.Context, blobPath string, stream io.Reader) error {
	client, err := blockblob.NewClientWithNoCredential(blobPath, &blockblob.ClientOptions{
		ClientOptions: u.clientOptions,
	})
	if err != nil {
		return fmt.Errorf("create blob upload client: %w", err)
	}
	_, err = client.UploadStream(ctx, stream, &blockblob.UploadStreamOptions{
		BlockSize:   ingestoptions.UploadBlockSizeBytes,
		Concurrency: u.maxConcurrency,
	})
	if err != nil {
		return fmt.Errorf("upload to blob storage: %w", err)
	}
	return nil
}

func (u *ContainerUploaderBase) uploadUsingDataLakeAPI(ctx context.Context, blobPath string, stream io.Reader) error {
	options := &file.ClientOptions{ClientOptions: u.clientOptions}
	var client *file.Client
	var err error
	if u.tokenCredential != nil {
		target, parseErr := url.Parse(blobPath)
		if parseErr != nil {
			return fmt.Errorf("parse data lake upload URL: %w", parseErr)
		}
		target.RawQuery = ""
		client, err = file.NewClient(target.String(), u.tokenCredential, options)
	} else {
		client, err = file.NewClientWithNoCredential(blobPath, options)
	}
	if err != nil {
		return fmt.Errorf("create data lake upload client: %w", err)
	}
	if _, err = client.Create(ctx, nil); err != nil {
		return fmt.Errorf("create data lake file: %w", err)
	}
	err = client.UploadStream(ctx, stream, &file.UploadStreamOptions{
		ChunkSize: ingestoptions.UploadBlockSizeBytes,
		// Avoid the shared byte-counter race in azdatalake's parallel chunk uploads.
		Concurrency: 1,
	})
	if err != nil {
		return fmt.Errorf("upload to data lake: %w", err)
	}
	return nil
}
