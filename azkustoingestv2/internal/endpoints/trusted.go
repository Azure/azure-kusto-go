// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package endpoints

import (
	_ "embed"
	"encoding/json"
	"net/url"
	"strings"

	"github.com/Azure/azure-kusto-go/azkustoingestv2/ingestoptions"
)

// MatchRule represents a matching rule for endpoint validation.
type MatchRule struct {
	// Suffix is the suffix or hostname to match.
	Suffix string
	// Exact indicates whether an exact match is required (true) or suffix match (false).
	Exact bool
}

// FastSuffixMatcher provides efficient suffix matching for endpoint validation.
// It organizes rules by their top-level domain for faster lookup.
type FastSuffixMatcher struct {
	// rules maps TLD to a list of match rules
	rules map[string][]MatchRule
}

// NewFastSuffixMatcher creates a new FastSuffixMatcher from the given rules.
func NewFastSuffixMatcher(rules []MatchRule) *FastSuffixMatcher {
	m := &FastSuffixMatcher{
		rules: make(map[string][]MatchRule),
	}
	for _, rule := range rules {
		tld := extractTLD(rule.Suffix)
		m.rules[tld] = append(m.rules[tld], rule)
	}
	return m
}

// Matches checks if the given hostname matches any of the rules.
func (m *FastSuffixMatcher) Matches(hostname string) bool {
	hostname = strings.ToLower(hostname)
	tld := extractTLD(hostname)

	rules, ok := m.rules[tld]
	if !ok {
		return false
	}

	for _, rule := range rules {
		suffix := strings.ToLower(rule.Suffix)
		if rule.Exact {
			if hostname == suffix {
				return true
			}
		} else {
			if strings.HasSuffix(hostname, suffix) {
				return true
			}
		}
	}
	return false
}

// extractTLD extracts the top-level domain from a hostname.
func extractTLD(hostname string) string {
	parts := strings.Split(hostname, ".")
	if len(parts) == 0 {
		return hostname
	}
	return parts[len(parts)-1]
}

// DefaultLoginEndpoint is the public Azure login endpoint.
const DefaultLoginEndpoint = "https://login.microsoftonline.com"

// Keep this catalog identical to azkustodata/trusted_endpoints/well_known_kusto_endpoints.json.
//
//go:embed well_known_kusto_endpoints.json
var wellKnownKustoEndpointsJSON []byte

var wellKnownKustoEndpointRules = loadWellKnownKustoEndpointRules()

func loadWellKnownKustoEndpointRules() map[string][]MatchRule {
	var data struct {
		AllowedEndpointsByLogin map[string]struct {
			AllowedKustoSuffixes  []string
			AllowedKustoHostnames []string
		}
	}
	if err := json.Unmarshal(wellKnownKustoEndpointsJSON, &data); err != nil {
		panic("invalid embedded Kusto trusted endpoint catalog: " + err.Error())
	}
	rulesByLogin := make(map[string][]MatchRule, len(data.AllowedEndpointsByLogin))
	for login, allowed := range data.AllowedEndpointsByLogin {
		rules := make([]MatchRule, 0, len(allowed.AllowedKustoSuffixes)+len(allowed.AllowedKustoHostnames))
		for _, suffix := range allowed.AllowedKustoSuffixes {
			rules = append(rules, MatchRule{Suffix: suffix})
		}
		for _, hostname := range allowed.AllowedKustoHostnames {
			rules = append(rules, MatchRule{Suffix: hostname, Exact: true})
		}
		rulesByLogin[strings.ToLower(login)] = rules
	}
	return rulesByLogin
}

// KustoTrustedEndpoints validates that a Kusto endpoint is trusted.
type KustoTrustedEndpoints struct {
	matcher         *FastSuffixMatcher
	additionalRules []MatchRule
}

// DefaultKustoTrustedEndpoints creates a validator for the public Azure login cloud.
func DefaultKustoTrustedEndpoints() *KustoTrustedEndpoints {
	return NewKustoTrustedEndpoints(DefaultLoginEndpoint, nil)
}

// NewKustoTrustedEndpoints creates a validator for a login cloud with additional rules.
// Unknown login endpoints have no built-in trusted hosts.
func NewKustoTrustedEndpoints(loginEndpoint string, additionalRules []MatchRule) *KustoTrustedEndpoints {
	cloudRules := wellKnownKustoEndpointRules[strings.ToLower(loginEndpoint)]
	allRules := make([]MatchRule, 0, len(cloudRules)+len(additionalRules))
	allRules = append(allRules, cloudRules...)
	allRules = append(allRules, additionalRules...)
	return &KustoTrustedEndpoints{
		matcher:         NewFastSuffixMatcher(allRules),
		additionalRules: additionalRules,
	}
}

// IsTrustedEndpoint checks if the given hostname is a trusted Kusto endpoint.
func (e *KustoTrustedEndpoints) IsTrustedEndpoint(hostname string) bool {
	return e.matcher.Matches(hostname)
}

// ValidateEndpoint validates that the endpoint is trusted or security checks are skipped.
// Returns an error if the endpoint is not trusted and security checks are not skipped.
func (e *KustoTrustedEndpoints) ValidateEndpoint(hostname string, skipSecurityChecks bool) error {
	return e.ValidateEndpointURL("https://"+hostname, skipSecurityChecks)
}

// ValidateEndpointTransport prevents bearer tokens from being sent over HTTP.
func ValidateEndpointTransport(rawURL string, authorizationRequired bool) error {
	u, err := url.Parse(rawURL)
	if err != nil || (u.Scheme != "https" && u.Scheme != "http") || u.Hostname() == "" || u.User != nil ||
		(strings.Contains(u.Hostname(), ":") && !strings.HasPrefix(u.Host, "[")) {
		return ingestoptions.NewIngestClientError("invalid Kusto endpoint URL", err, true)
	}
	if u.Scheme != "https" && authorizationRequired {
		return ingestoptions.NewIngestClientError(
			"cannot use token provider with http endpoint, as it would send the token in clear text", nil, true)
	}
	return nil
}

// ValidateEndpointURL validates hostname trust independently of transport security, as in V1.
func (e *KustoTrustedEndpoints) ValidateEndpointURL(rawURL string, skipSecurityChecks bool) error {
	u, err := url.Parse(rawURL)
	if err != nil {
		return ingestoptions.NewIngestClientError("invalid Kusto endpoint URL", err, true)
	}
	hostname := u.Hostname()
	// IPv6 zones identify an interface, not a trusted DNS suffix.
	if i := strings.IndexByte(hostname, '%'); i >= 0 {
		hostname = hostname[:i]
	}
	if hostname == "" {
		hostname = rawURL
	}
	if skipSecurityChecks || isLocalAddress(hostname) {
		return nil
	}

	if !e.IsTrustedEndpoint(hostname) {
		return ingestoptions.NewIngestClientError(
			"endpoint is not a trusted Kusto endpoint: "+hostname+". Use WithSkipSecurityChecks(true) only for a trusted custom endpoint.",
			nil, true)
	}
	return nil
}

func isLocalAddress(host string) bool {
	if host == "localhost" || host == "127.0.0.1" || host == "::1" || host == "[::1]" {
		return true
	}
	if strings.HasPrefix(host, "127.") && len(host) <= 15 && len(host) >= 9 {
		for _, c := range host {
			if c != '.' && (c < '0' || c > '9') {
				return false
			}
		}
		return true
	}
	return false
}
