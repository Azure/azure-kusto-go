// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package ingestoptions

import "testing"

func TestFileCompressionPrecedence(t *testing.T) {
	for _, tc := range []struct {
		name        string
		path        string
		options     []FileSourceOption
		compression CompressionType
		compress    bool
	}{
		{"plain-default", "data.csv", nil, CompressionNone, true},
		{"gzip-inferred", "data.csv.gz", nil, CompressionGZip, false},
		{"zip-inferred", "data.csv.zip", nil, CompressionZip, false},
		{"gzip-explicit-none", "data.csv.gz", []FileSourceOption{WithFileCompression(CompressionNone)}, CompressionNone, true},
		{"zip-explicit-none", "data.csv.zip", []FileSourceOption{WithFileCompression(CompressionNone)}, CompressionNone, true},
		{"gzip-none-dont-compress", "data.csv.gz", []FileSourceOption{WithFileCompression(CompressionNone), DontCompress()}, CompressionNone, false},
		{"zip-none-dont-compress", "data.csv.zip", []FileSourceOption{DontCompress(), WithFileCompression(CompressionNone)}, CompressionNone, false},
		{"dont-compress-retains-inference", "data.csv.gz", []FileSourceOption{DontCompress()}, CompressionGZip, false},
		{"explicit-gzip", "data.csv.zip", []FileSourceOption{WithFileCompression(CompressionGZip)}, CompressionGZip, false},
		{"explicit-zip", "data.csv.gz", []FileSourceOption{WithFileCompression(CompressionZip)}, CompressionZip, false},
		{"last-option-none", "data.csv.gz", []FileSourceOption{WithFileCompression(CompressionZip), WithFileCompression(CompressionNone)}, CompressionNone, true},
		{"last-option-zip", "data.csv.gz", []FileSourceOption{WithFileCompression(CompressionNone), WithFileCompression(CompressionZip)}, CompressionZip, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			source := NewFileSource(tc.path, FormatCSV, tc.options...)
			if source.CompressionType() != tc.compression || source.ShouldCompress() != tc.compress {
				t.Fatalf("compression=%v auto-compress=%t; want compression=%v auto-compress=%t",
					source.CompressionType(), source.ShouldCompress(), tc.compression, tc.compress)
			}
		})
	}
}

func TestBlobPathForTracingRemovesCredentials(t *testing.T) {
	for _, tc := range []struct {
		input string
		want  string
	}{
		{"https://account.blob.core.windows.net/container/data.csv?sv=2026&sig=SAS_SECRET#KEY_SECRET",
			"https://account.blob.core.windows.net/container/data.csv"},
		{"https://account.blob.core.windows.net/container/data.csv;KEY_SECRET",
			"https://account.blob.core.windows.net/container/data.csv"},
		{"https://user:KEY_SECRET@account.blob.core.windows.net/container/data.csv%3BKEY_SECRET?sig=SAS_SECRET",
			"https://account.blob.core.windows.net/container/data.csv"},
		{"https://account.blob.core.windows.net/container/folder%2Fdata.csv?sig=SAS_SECRET",
			"https://account.blob.core.windows.net/container/folder%2Fdata.csv"},
		{"https://%zz?sig=SAS_SECRET", "[redacted URL]"},
		{"data:KEY_SECRET", "[redacted URL]"},
	} {
		t.Run(tc.input, func(t *testing.T) {
			source := &BlobSource{blobPath: tc.input}
			if got := source.PathForTracing(); got != tc.want {
				t.Fatalf("trace URI = %q, want %q", got, tc.want)
			}
			if source.BlobPath() != tc.input {
				t.Fatal("redacting trace output changed the actual ingestion URI")
			}
		})
	}
}
