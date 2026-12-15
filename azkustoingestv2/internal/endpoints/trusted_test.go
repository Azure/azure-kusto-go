// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package endpoints

import (
	"testing"
)

func TestFastSuffixMatcher(t *testing.T) {
	matcher := NewFastSuffixMatcher([]MatchRule{
		{Suffix: ".kusto.windows.net"},
		{Suffix: ".kusto.chinacloudapi.cn"},
	})

	tests := []struct {
		input    string
		expected bool
	}{
		{"mycluster.kusto.windows.net", true},
		{"mycluster.kusto.chinacloudapi.cn", true},
		{"mycluster.other.net", false},
		{"", false},
		{"kusto.windows.net", false},
	}

	for _, tt := range tests {
		t.Run(tt.input, func(t *testing.T) {
			result := matcher.Matches(tt.input)
			if result != tt.expected {
				t.Errorf("FastSuffixMatcher.Matches(%q) = %v, want %v", tt.input, result, tt.expected)
			}
		})
	}
}

func TestWellKnownKustoEndpoints(t *testing.T) {
	endpoints := DefaultKustoTrustedEndpoints()

	// Well-known endpoints should match
	if !endpoints.IsTrustedEndpoint("mycluster.kusto.windows.net") {
		t.Error("expected mycluster.kusto.windows.net to be well-known")
	}

	// Unknown endpoints should not match
	if endpoints.IsTrustedEndpoint("mycluster.unknown.net") {
		t.Error("expected mycluster.unknown.net to not be well-known")
	}
}

func TestKustoTrustedEndpointsValidateEndpoint(t *testing.T) {
	trusted := NewKustoTrustedEndpoints(DefaultLoginEndpoint, nil)

	// Well-known endpoint should pass
	err := trusted.ValidateEndpoint("mycluster.kusto.windows.net", false)
	if err != nil {
		t.Errorf("unexpected error for well-known endpoint: %v", err)
	}

	// Localhost should be trusted
	err = trusted.ValidateEndpoint("localhost:8080", false)
	if err != nil {
		t.Errorf("unexpected error for localhost: %v", err)
	}
}

func TestKustoTrustedEndpointsDisabled(t *testing.T) {
	trusted := NewKustoTrustedEndpoints(DefaultLoginEndpoint, nil)

	// With security checks skipped, any endpoint should pass
	err := trusted.ValidateEndpoint("unknown-cluster.random.com", true)
	if err != nil {
		t.Errorf("unexpected error when validation disabled: %v", err)
	}
}

func TestKustoTrustedEndpointsValidateEndpointURL(t *testing.T) {
	trusted := DefaultKustoTrustedEndpoints()
	for _, tc := range []struct {
		url     string
		skip    bool
		wantErr bool
	}{
		{"https://ingest-cluster.kusto.windows.net:443/v1/rest/ingestion", false, false},
		{"https://CLUSTER.KUSTO.WINDOWS.NET", false, false},
		{"https://ingest-cluster.z7.kusto.fabric.microsoft.com:443/v1/rest/ingestion/configuration", false, false},
		{"https://CLUSTER.Z7.KUSTO.FABRIC.MICROSOFT.COM", false, false},
		{"https://cluster.kusto.azuresynapse.net", false, false},
		{"https://cluster.synapse.azure.net", false, true},
		{"https://kusto.aria.microsoft.com", false, false},
		{"https://eu.kusto.aria.microsoft.com", false, false},
		{"https://other.aria.microsoft.com", false, true},
		{"https://other.kusto.aria.microsoft.com", false, true},
		{"https://ade.applicationinsights.io", false, false},
		{"https://region.ade.applicationinsights.io", false, true},
		{"http://cluster.kusto.windows.net", false, false},
		{"http://cluster.kusto.fabric.microsoft.com", false, false},
		{"http://cluster.kusto.windows.net", true, false},
		{"http://custom.example", true, false},
		{"http://localhost:8080", false, false},
		{"http://LOCALHOST:8080", false, true},
		{"http://127.0.0.1:8080", false, false},
		{"http://127.0.0.2:8080", false, false},
		{"http://[::1]:8080", false, false},
		{"http://[::ffff:127.0.0.1]:8080", false, true},
		{"http://[::1%25lo0]:8080", false, false},
		{"http://test.localhost:8080", false, true},
		{"https://test.localhost:8080", false, true},
		{"http://192.0.2.1:8080", false, true},
		{"https://192.0.2.1:443", false, true},
		{"http://[2001:db8::1]:8080", false, true},
		{"https://[2001:db8::1]:443", false, true},
		{"https://[2001:db8::1%25.attacker.kusto.windows.net]:443", false, true},
		{"https://[2001:db8::1%25.attacker.kusto.fabric.microsoft.com]:443", false, true},
		{"https://custom.example", false, true},
		{"https://custom.example", true, false},
		{"https://192.0.2.1:443", true, false},
		{"https://localhost.example", false, true},
		{"https://notlocalhost.example", false, true},
		{"https://cluster.kusto.windows.net.example", false, true},
		{"https://cluster.kusto.fabric.microsoft.com.example", false, true},
		{"https://notkusto.fabric.microsoft.com", false, true},
		{"https://cluster.kusto.windows.net@untrusted.example", false, true},
		{"https://user@cluster.kusto.windows.net", false, false},
		{"cluster.kusto.windows.net", false, false},
		{"https://", false, true},
		{"https://%", false, true},
		{"file:///cluster.kusto.windows.net", false, false},
		{"file:///custom.example", true, false},
	} {
		t.Run(tc.url, func(t *testing.T) {
			err := trusted.ValidateEndpointURL(tc.url, tc.skip)
			if (err != nil) != tc.wantErr {
				t.Fatalf("ValidateEndpointURL(%q, %v) = %v, want error %v", tc.url, tc.skip, err, tc.wantErr)
			}
		})
	}
}

func TestValidateEndpointTransport(t *testing.T) {
	for _, tc := range []struct {
		url     string
		auth    bool
		wantErr bool
	}{
		{"https://cluster.kusto.windows.net", true, false},
		{"http://cluster.kusto.windows.net", true, true},
		{"http://localhost:8080", true, true},
		{"http://127.0.0.1:8080", true, true},
		{"http://[::1]:8080", true, true},
		{"http://localhost:8080", false, false},
		{"http://cluster.kusto.windows.net", false, false},
		{"https://user@cluster.kusto.windows.net", true, true},
		{"cluster.kusto.windows.net", false, true},
		{"https://%", false, true},
		{"https://cluster.kusto.usgovclouda::::A:", false, true},
		{"https://2001:db8::1", false, true},
		{"https://[2001:db8::1]:443", true, false},
		{"file:///cluster.kusto.windows.net", false, true},
	} {
		t.Run(tc.url, func(t *testing.T) {
			if err := ValidateEndpointTransport(tc.url, tc.auth); (err != nil) != tc.wantErr {
				t.Fatalf("ValidateEndpointTransport(%q, %v) = %v, want error %v",
					tc.url, tc.auth, err, tc.wantErr)
			}
		})
	}
}

func TestKustoTrustedEndpointsLoginCloud(t *testing.T) {
	for _, tc := range []struct {
		login    string
		endpoint string
	}{
		{DefaultLoginEndpoint, "https://cluster.kusto.windows.net"},
		{"https://login.microsoftonline.us", "https://cluster.kusto.fabric.microsoft.us"},
		{"https://login.partner.microsoftonline.cn", "https://cluster.kusto.azuresynapse.azure.cn"},
		{"https://login.microsoftonline.eaglex.ic.gov", "https://cluster.kusto.core.eaglex.ic.gov"},
		{"https://login.microsoftonline.microsoft.scloud", "https://cluster.kusto.core.microsoft.scloud"},
		{"https://login.sovcloud-identity.fr", "https://cluster.kusto.fabric.sovcloud-api.fr"},
		{"https://login.sovcloud-identity.de", "https://cluster.kusto.fabric.sovcloud-api.de"},
		{"https://login.sovcloud-identity.sg", "https://cluster.kusto.sovcloud-api.sg"},
	} {
		t.Run(tc.login, func(t *testing.T) {
			trusted := NewKustoTrustedEndpoints(tc.login, nil)
			if err := trusted.ValidateEndpointURL(tc.endpoint, false); err != nil {
				t.Fatalf("endpoint rejected for its own cloud: %v", err)
			}
			if err := trusted.ValidateEndpointURL(tc.endpoint+".example.com", false); err == nil {
				t.Fatal("expected suffix spoof to be rejected")
			}
			otherEndpoint := "https://cluster.kusto.windows.net"
			if tc.login == DefaultLoginEndpoint {
				otherEndpoint = "https://cluster.kusto.fabric.microsoft.us"
			}
			if err := trusted.ValidateEndpointURL(otherEndpoint, false); err == nil {
				t.Fatal("expected endpoint from another cloud to be rejected")
			}
			if tc.login != DefaultLoginEndpoint {
				if err := DefaultKustoTrustedEndpoints().ValidateEndpointURL(tc.endpoint, false); err == nil {
					t.Fatal("expected sovereign endpoint to be rejected by the public cloud")
				}
			}
		})
	}
}

func TestKustoTrustedEndpointsLoginAndAdditionalRules(t *testing.T) {
	for _, login := range []string{"", "https://unknown.example"} {
		trusted := NewKustoTrustedEndpoints(login, []MatchRule{{Suffix: "custom.example", Exact: true}})
		if err := trusted.ValidateEndpointURL("https://cluster.kusto.windows.net", false); err == nil {
			t.Fatalf("unknown login %q must not fall back to the public cloud", login)
		}
		if err := trusted.ValidateEndpointURL("https://custom.example", false); err != nil {
			t.Fatalf("additional trusted host rejected: %v", err)
		}
		if err := trusted.ValidateEndpointURL("https://region.custom.example", false); err == nil {
			t.Fatal("expected additional exact-match rule to reject subdomains")
		}
	}
	trusted := NewKustoTrustedEndpoints("HTTPS://LOGIN.MICROSOFTONLINE.US", nil)
	if err := trusted.ValidateEndpointURL("https://cluster.kusto.usgovcloudapi.net", false); err != nil {
		t.Fatalf("login endpoint matching should be case-insensitive: %v", err)
	}
}
