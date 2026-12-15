// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package ingestoptions

import "testing"

func TestBlobCompressionPreservesEncodedSemicolons(t *testing.T) {
	for _, tc := range []struct {
		name        string
		path        string
		options     []BlobSourceOption
		compression CompressionType
	}{
		{"gzip", "https://storage/data%3B2026.csv.gz", nil, CompressionGZip},
		{"zip-lowercase-escape", "https://storage/data%3b2026.csv.ZIP", nil, CompressionZip},
		{"gzip-alias", "https://storage/data%3B2026.csv.GZIP", nil, CompressionGZip},
		{"encoded-extension", "https://storage/data%3B2026%2Ecsv%2Egz", nil, CompressionGZip},
		{"multiple-encoded-semicolons", "https://storage/data%3B2026%3Bpart.csv.gz", nil, CompressionGZip},
		{"token-auth", "https://storage/data%3B2026.csv.gz;token=first;second", nil, CompressionGZip},
		{"managed-identity-auth", "https://storage/data%3b2026.csv.zip;managed_identity=system", nil, CompressionZip},
		{"shared-key-auth", "https://storage/data%3B2026.csv.gz;a2V5", nil, CompressionGZip},
		{"query-auth", "https://storage/data%3B2026.csv.gz?sig=test&filename=other.zip", nil, CompressionGZip},
		{"literal-semicolon-with-query", "https://storage/data;2026.csv.gz?sig=test", nil, CompressionGZip},
		{"literal-auth-suffix", "https://storage/data.csv.zip;token=first;second", nil, CompressionZip},
		{"uncompressed", "https://storage/data%3B2026.csv;token=first", nil, CompressionNone},
		{"double-encoded-semicolon", "https://storage/data%253B2026.csv.gz", nil, CompressionGZip},
		{"no-double-decoding", "https://storage/data%3B2026.csv%252Egz", nil, CompressionNone},
		{"fragment", "https://storage/data%3B2026.csv.gz#other.zip", nil, CompressionGZip},
		{"explicit-none", "https://storage/data%3B2026.csv.gz", []BlobSourceOption{WithBlobCompression(CompressionNone)}, CompressionNone},
		{"explicit-zip", "https://storage/data%3B2026.csv.gz", []BlobSourceOption{WithBlobCompression(CompressionZip)}, CompressionZip},
		{"explicit-gzip", "https://storage/data%3B2026.csv.zip", []BlobSourceOption{WithBlobCompression(CompressionGZip)}, CompressionGZip},
	} {
		t.Run(tc.name, func(t *testing.T) {
			source, err := NewBlobSource(tc.path, FormatUnknown, tc.options...)
			if err != nil {
				t.Fatal(err)
			}
			if source.CompressionType() != tc.compression {
				t.Errorf("compression = %v, want %v", source.CompressionType(), tc.compression)
			}
			if source.BlobPath() != tc.path {
				t.Fatal("compression inference changed the original blob URI")
			}
		})
	}
}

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
