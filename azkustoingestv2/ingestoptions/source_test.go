// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package ingestoptions

import "testing"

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
