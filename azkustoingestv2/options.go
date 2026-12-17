// Copyright (c) Microsoft Corporation.
// Licensed under the MIT License.

package azkustoingestv2

import (
	"net/http"
	"strings"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"

	"github.com/Azure/azure-kusto-go/azkustoingestv2/ingestoptions"
	"github.com/Azure/azure-kusto-go/azkustoingestv2/internal/config"
	"github.com/Azure/azure-kusto-go/azkustoingestv2/internal/endpoints"
	"github.com/Azure/azure-kusto-go/azkustoingestv2/internal/httpclient"
	"github.com/Azure/azure-kusto-go/azkustoingestv2/internal/policy"
	"github.com/Azure/azure-kusto-go/azkustoingestv2/internal/upload"
	"github.com/Azure/azure-kusto-go/azkustoingestv2/internal/validation"
)

// ClientOption configures an ingest client.
type ClientOption func(*clientConfig)

type clientConfig struct {
	defaults ingestionDefaults
	// Common options
	DMURL                     string
	EngineURL                 string
	WithoutEndpointCorrection bool

	// HTTP and identity
	HTTPClient            *http.Client
	TokenProvider         httpclient.TokenProvider
	ClientDetails         *ingestoptions.ClientDetails
	UploadTokenCredential azcore.TokenCredential
	SkipSecurityChecks    bool

	// Uploader options
	UploadMethod   ingestoptions.UploadMethod
	MaxConcurrency *int

	QueuedSubmitRetryPolicy ingestoptions.IngestRetryPolicy

	// Managed streaming options
	ManagedStreamingPolicy policy.ManagedStreamingPolicy

	// Config cache
	ConfigRefreshInterval time.Duration
}

// WithDefaultDatabase sets the destination used unless Database overrides it.
func WithDefaultDatabase(database string) ClientOption {
	return func(c *clientConfig) { c.defaults.database = database }
}

// WithDefaultTable sets the destination used unless Table overrides it.
func WithDefaultTable(table string) ClientOption {
	return func(c *clientConfig) { c.defaults.table = table }
}

// WithDMURL sets the Data Management endpoint URL.
func WithDMURL(url string) ClientOption {
	return func(c *clientConfig) { c.DMURL = url }
}

// WithEngineURL sets the Engine endpoint URL.
func WithEngineURL(url string) ClientOption {
	return func(c *clientConfig) { c.EngineURL = url }
}

// WithoutEndpointCorrection uses the supplied Kusto URLs without adding or removing "ingest-".
// Trusted-endpoint validation remains enabled.
func WithoutEndpointCorrection() ClientOption {
	return func(c *clientConfig) { c.WithoutEndpointCorrection = true }
}

// WithTokenProvider sets the token provider for authentication.
func WithTokenProvider(p httpclient.TokenProvider) ClientOption {
	return func(c *clientConfig) { c.TokenProvider = p }
}

// WithUploadMethod sets the upload method (Storage, Lake, or Default).
func WithUploadMethod(m ingestoptions.UploadMethod) ClientOption {
	return func(c *clientConfig) { c.UploadMethod = m }
}

// WithMaxConcurrency overrides concurrency for Blob/Data Lake chunks and parallel source uploads.
// Without an override, Blob/source concurrency is 4 and Data Lake chunk concurrency is 1.
// Values above 1 can trigger the storage SDK's Data Lake chunk-upload race.
func WithMaxConcurrency(n int) ClientOption {
	return func(c *clientConfig) { c.MaxConcurrency = &n }
}

// WithQueuedSubmitRetryPolicy configures retries of safe queued DM submissions,
// including the queued path of managed streaming. Uploads are not repeated.
// The default is two retries, ten seconds apart plus jitter. Policy retry indices
// start at zero. Use ingestoptions.NewSimpleRetryPolicy(0, 0) to disable retries.
func WithQueuedSubmitRetryPolicy(p ingestoptions.IngestRetryPolicy) ClientOption {
	return func(c *clientConfig) { c.QueuedSubmitRetryPolicy = p }
}

// WithConfigRefreshInterval sets the configuration cache refresh interval.
func WithConfigRefreshInterval(d time.Duration) ClientOption {
	return func(c *clientConfig) { c.ConfigRefreshInterval = d }
}

// WithHTTPClient sets a custom HTTP client for API and upload calls.
func WithHTTPClient(client *http.Client) ClientOption {
	return func(c *clientConfig) { c.HTTPClient = client }
}

// WithSkipSecurityChecks disables trusted-endpoint validation for custom endpoints.
// Authenticated requests still require HTTPS, including localhost and loopback addresses.
// Only enable this for endpoints you trust.
func WithSkipSecurityChecks(skip bool) ClientOption {
	return func(c *clientConfig) { c.SkipSecurityChecks = skip }
}

// WithUploadTokenCredential sets the storage-scoped credential for OneLake uploads.
// It is separate from WithTokenProvider, which authenticates Kusto API calls.
func WithUploadTokenCredential(credential azcore.TokenCredential) ClientOption {
	return func(c *clientConfig) { c.UploadTokenCredential = credential }
}

// WithClientDetails sets the client identity details for tracing.
func WithClientDetails(details *ingestoptions.ClientDetails) ClientOption {
	return func(c *clientConfig) { c.ClientDetails = details }
}

func defaultClientConfig() *clientConfig {
	return &clientConfig{
		UploadMethod:            ingestoptions.UploadMethodDefault,
		QueuedSubmitRetryPolicy: defaultQueuedSubmitRetryPolicy(),
		ConfigRefreshInterval:   ingestoptions.DefaultConfigurationRefreshInterval,
	}
}

// buildBaseClient creates a shared BaseClient from the config.
func buildBaseClient(cfg *clientConfig) (*httpclient.BaseClient, error) {
	if !cfg.WithoutEndpointCorrection {
		cfg.DMURL = endpoints.GetIngestionEndpoint(cfg.DMURL)
		cfg.EngineURL = endpoints.GetQueryEndpoint(cfg.EngineURL)
	}
	for _, endpoint := range []string{cfg.DMURL, cfg.EngineURL} {
		if endpoint != "" {
			if err := endpoints.ValidateEndpointTransport(endpoint, cfg.TokenProvider != nil); err != nil {
				return nil, err
			}
		}
	}
	opts := []httpclient.Option{httpclient.WithSkipSecurityChecks(cfg.SkipSecurityChecks)}
	if cfg.HTTPClient != nil {
		opts = append(opts, httpclient.WithHTTPClient(cfg.HTTPClient))
	}
	return httpclient.NewBaseClient(cfg.TokenProvider, cfg.ClientDetails, opts...), nil
}

// NewQueuedClient creates a new QueuedIngestClient with the given options.
// The dmURL is required: it's the Data Management endpoint.
// An Engine URL is corrected to its DM endpoint unless WithoutEndpointCorrection is set.
func NewQueuedClient(dmURL string, opts ...ClientOption) (*QueuedIngestClient, error) {
	cfg := defaultClientConfig()
	cfg.DMURL = dmURL
	for _, opt := range opts {
		opt(cfg)
	}
	if strings.TrimSpace(cfg.DMURL) == "" {
		return nil, ingestoptions.NewIngestClientError("DM endpoint cannot be empty", nil, true)
	}
	if validation.IsNil(cfg.QueuedSubmitRetryPolicy) {
		return nil, ingestoptions.NewIngestClientError("queued submit retry policy cannot be nil", nil, true)
	}

	baseClient, err := buildBaseClient(cfg)
	if err != nil {
		return nil, err
	}
	apiClient := NewAPIClient(cfg.DMURL, cfg.EngineURL, baseClient)

	configClient := config.NewConfigurationClient(cfg.DMURL, baseClient)
	configCache := config.NewDefaultConfigurationCache(configClient,
		config.WithCacheRefreshInterval(cfg.ConfigRefreshInterval),
	)

	uploaderOpts := []upload.ManagedUploaderOption{
		upload.WithUploaderConfigCache(configCache),
		upload.WithUploaderUploadMethod(cfg.UploadMethod),
		upload.WithUploaderTokenCredential(cfg.UploadTokenCredential),
		upload.WithUploaderHTTPClient(cfg.HTTPClient),
	}
	if cfg.MaxConcurrency != nil {
		uploaderOpts = append(uploaderOpts, upload.WithUploaderMaxConcurrency(*cfg.MaxConcurrency))
	}
	uploader, err := upload.NewManagedUploader(uploaderOpts...)
	if err != nil {
		configCache.Close()
		return nil, err
	}

	client := newQueuedIngestClient(apiClient, configCache, uploader, true)
	client.submitRetryPolicy = cfg.QueuedSubmitRetryPolicy
	client.defaults = cfg.defaults
	client.ownsConfigCache = true
	return client, nil
}

// NewStreamingClient creates a new StreamingIngestClient with the given options.
// The engineURL is required: it's the Kusto Engine endpoint.
// A DM URL is corrected to its Engine endpoint unless WithoutEndpointCorrection is set.
func NewStreamingClient(engineURL string, opts ...ClientOption) (*StreamingIngestClient, error) {
	cfg := defaultClientConfig()
	cfg.EngineURL = engineURL
	for _, opt := range opts {
		opt(cfg)
	}
	if strings.TrimSpace(cfg.EngineURL) == "" {
		return nil, ingestoptions.NewIngestClientError("Engine endpoint cannot be empty", nil, true)
	}

	baseClient, err := buildBaseClient(cfg)
	if err != nil {
		return nil, err
	}
	apiClient := NewAPIClient(cfg.DMURL, cfg.EngineURL, baseClient)
	client := NewStreamingIngestClient(apiClient)
	client.defaults = cfg.defaults
	return client, nil
}

// NewManagedStreamingClient creates a new ManagedStreamingIngestClient with the given options.
// The clusterURL may be an Engine or DM URL; both endpoint roles are derived from it.
// WithDMURL and WithEngineURL override individual roles. WithoutEndpointCorrection
// uses the supplied URLs unchanged, so both roles default to clusterURL.
func NewManagedStreamingClient(clusterURL string, opts ...ClientOption) (*ManagedStreamingIngestClient, error) {
	cfg := defaultClientConfig()
	cfg.DMURL = clusterURL
	cfg.EngineURL = clusterURL
	for _, opt := range opts {
		opt(cfg)
	}
	if strings.TrimSpace(cfg.DMURL) == "" {
		return nil, ingestoptions.NewIngestClientError("DM endpoint cannot be empty", nil, true)
	}
	if strings.TrimSpace(cfg.EngineURL) == "" {
		return nil, ingestoptions.NewIngestClientError("Engine endpoint cannot be empty", nil, true)
	}
	if validation.IsNil(cfg.QueuedSubmitRetryPolicy) {
		return nil, ingestoptions.NewIngestClientError("queued submit retry policy cannot be nil", nil, true)
	}

	baseClient, err := buildBaseClient(cfg)
	if err != nil {
		return nil, err
	}
	apiClient := NewAPIClient(cfg.DMURL, cfg.EngineURL, baseClient)

	configClient := config.NewConfigurationClient(cfg.DMURL, baseClient)
	configCache := config.NewDefaultConfigurationCache(configClient,
		config.WithCacheRefreshInterval(cfg.ConfigRefreshInterval),
	)

	uploaderOpts := []upload.ManagedUploaderOption{
		upload.WithUploaderConfigCache(configCache),
		upload.WithUploaderUploadMethod(cfg.UploadMethod),
		upload.WithUploaderTokenCredential(cfg.UploadTokenCredential),
		upload.WithUploaderHTTPClient(cfg.HTTPClient),
	}
	if cfg.MaxConcurrency != nil {
		uploaderOpts = append(uploaderOpts, upload.WithUploaderMaxConcurrency(*cfg.MaxConcurrency))
	}
	uploader, err := upload.NewManagedUploader(uploaderOpts...)
	if err != nil {
		configCache.Close()
		return nil, err
	}

	queuedClient := newQueuedIngestClient(apiClient, configCache, uploader, true)
	queuedClient.submitRetryPolicy = cfg.QueuedSubmitRetryPolicy
	queuedClient.defaults = cfg.defaults
	queuedClient.ownsConfigCache = true
	streamingClient := NewStreamingIngestClient(apiClient)
	streamingClient.defaults = cfg.defaults

	client := newManagedStreamingIngestClient(streamingClient, queuedClient, cfg.ManagedStreamingPolicy)
	client.defaults = cfg.defaults
	return client, nil
}
