// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package endpoints

import (
	"net/url"
	"testing"
)

func TestGetIngestionEndpoint(t *testing.T) {
	tests := []struct {
		input    string
		expected string
	}{
		{"https://mycluster.kusto.windows.net", "https://ingest-mycluster.kusto.windows.net"},
		{"https://ingest-mycluster.kusto.windows.net", "https://ingest-mycluster.kusto.windows.net"},
		{"https://mycluster.kusto.windows.net:/path", "https://ingest-mycluster.kusto.windows.net:/path"},
		{"https://cluster.kusto.usgovclouda::::A:", "https://cluster.kusto.usgovclouda::::A:"},
		{"https://localhost:8080", "https://localhost:8080"},
		{"https://127.0.0.1:8080", "https://127.0.0.1:8080"},
		{"https://[::1]:8080", "https://[::1]:8080"},
		{"https://[fe80::1%25eth0]:8080", "https://[fe80::1%25eth0]:8080"},
		{"https://onebox.dev.kusto.windows.net", "https://onebox.dev.kusto.windows.net"},
		{"https://mycluster.kusto.windows.net:8443/path%2Fpart?name=ingest-value#fragment", "https://ingest-mycluster.kusto.windows.net:8443/path%2Fpart?name=ingest-value#fragment"},
		{"https://my-ingest-cluster.kusto.windows.net/ingest-data", "https://ingest-my-ingest-cluster.kusto.windows.net/ingest-data"},
		{"https://INGEST-mycluster.kusto.windows.net", "https://INGEST-mycluster.kusto.windows.net"},
		{"https://my-localhost.kusto.windows.net", "https://ingest-my-localhost.kusto.windows.net"},
		{"not-a-url", "not-a-url"},
		{"", ""},
	}

	for _, tt := range tests {
		t.Run(tt.input, func(t *testing.T) {
			result := GetIngestionEndpoint(tt.input)
			if result != tt.expected {
				t.Errorf("GetIngestionEndpoint(%q) = %q, want %q", tt.input, result, tt.expected)
			}
		})
	}
}

func TestGetQueryEndpoint(t *testing.T) {
	tests := []struct {
		input    string
		expected string
	}{
		{"https://ingest-mycluster.kusto.windows.net", "https://mycluster.kusto.windows.net"},
		{"https://mycluster.kusto.windows.net", "https://mycluster.kusto.windows.net"},
		{"https://ingest-mycluster.kusto.windows.net:/path", "https://mycluster.kusto.windows.net:/path"},
		{"https://ingest-[::]:", "https://ingest-[::]:"},
		{"https://localhost:8080", "https://localhost:8080"},
		{"https://127.0.0.1:8080", "https://127.0.0.1:8080"},
		{"https://[::1]:8080", "https://[::1]:8080"},
		{"https://[fe80::1%25eth0]:8080", "https://[fe80::1%25eth0]:8080"},
		{"https://onebox.dev.kusto.windows.net", "https://onebox.dev.kusto.windows.net"},
		{"https://INGEST-mycluster.kusto.windows.net:8443/path%2Fpart?name=ingest-value#fragment", "https://mycluster.kusto.windows.net:8443/path%2Fpart?name=ingest-value#fragment"},
		{"https://mycluster.kusto.windows.net/ingest-data?name=ingest-value", "https://mycluster.kusto.windows.net/ingest-data?name=ingest-value"},
		{"https://my-ingest-cluster.kusto.windows.net", "https://my-ingest-cluster.kusto.windows.net"},
		{"not-a-url", "not-a-url"},
		{"", ""},
	}

	for _, tt := range tests {
		t.Run(tt.input, func(t *testing.T) {
			result := GetQueryEndpoint(tt.input)
			if result != tt.expected {
				t.Errorf("GetQueryEndpoint(%q) = %q, want %q", tt.input, result, tt.expected)
			}
		})
	}
}

func TestIsReservedHostname(t *testing.T) {
	tests := []struct {
		input    string
		expected bool
	}{
		{"https://localhost:8080", true},
		{"https://127.0.0.1:8080", true},
		{"https://192.168.1.1", true},
		{"https://[::1]", true},
		{"https://onebox.dev.kusto.windows.net", true},
		{"https://mycluster.kusto.windows.net", false},
		{"not-a-url", true}, // non-absolute URI
	}

	for _, tt := range tests {
		t.Run(tt.input, func(t *testing.T) {
			result := IsReservedHostname(tt.input)
			if result != tt.expected {
				t.Errorf("IsReservedHostname(%q) = %v, want %v", tt.input, result, tt.expected)
			}
		})
	}
}

func FuzzEndpointCorrectionPreservesURLValidation(f *testing.F) {
	for _, input := range []string{
		"",
		" \t\r\n ",
		"not-a-url",
		"//cluster.kusto.windows.net",
		"https:cluster.kusto.windows.net",
		"https://",
		"https://:443",
		"https://cluster.kusto.windows.net",
		"https://INGEST-cluster.kusto.windows.net",
		"https://ingest-ingest-cluster.kusto.windows.net",
		"https://cluster.z7.kusto.fabric.microsoft.com",
		"https://cluster.kusto.usgovcloudapi.net",
		"https://cluster.kusto.windows.net:8443/path%2Fpart?name=ingest-value#fragment",
		"http://cluster.kusto.windows.net",
		"ftp://cluster.kusto.windows.net",
		"https://user@cluster.kusto.windows.net",
		"https://@cluster.kusto.windows.net",
		"https://cl%75ster.kusto.windows.net",
		"https://cluster.kusto.windows.net/%zz",
		"https://cluster.kusto.windows.net:invalid",
		"https://cluster.kusto.windows.net:/path",
		"https://cluster.kusto.usgovclouda::::A:",
		"https://ingest-[::]:",
		"https://cluster.kusto.windows.net/\r\n",
		"https://localhost:8443",
		"https://127.0.0.1:8443",
		"https://[::1]:8443",
		"https://[fe80::1%25eth0]:8443",
		"https://[::1",
		"https://onebox.dev.kusto.windows.net",
	} {
		f.Add(input)
	}
	f.Fuzz(func(t *testing.T, input string) {
		original, parseErr := url.Parse(input)
		for _, corrected := range []string{GetIngestionEndpoint(input), GetQueryEndpoint(input)} {
			for _, auth := range []bool{false, true} {
				if ValidateEndpointTransport(input, auth) != nil && ValidateEndpointTransport(corrected, auth) == nil {
					t.Fatalf("correction made invalid input acceptable: %q -> %q (auth=%t)", input, corrected, auth)
				}
			}
			if parseErr != nil || IsReservedHostname(input) {
				if corrected != input {
					t.Fatalf("correction changed malformed or reserved input: %q -> %q", input, corrected)
				}
				continue
			}
			got, err := url.Parse(corrected)
			if err != nil {
				t.Fatalf("correction broke URL syntax: %q -> %q: %v", input, corrected, err)
			}
			if got.Port() != original.Port() {
				t.Fatalf("correction changed the port: %q -> %q", input, corrected)
			}
			want := *original
			want.Host = got.Host
			if got.String() != want.String() {
				t.Fatalf("correction changed more than the host: %q -> %q", input, corrected)
			}
		}
	})
}
