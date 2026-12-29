package azkustodata

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"sync/atomic"

	truestedEndpoints "github.com/Azure/azure-kusto-go/azkustodata/trusted_endpoints"
	"github.com/Azure/azure-kusto-go/azkustodata/utils"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/Azure/azure-sdk-for-go/sdk/azcore/policy"
)

type TokenProvider struct {
	tokenCred   azcore.TokenCredential          //Holds the received token credential as per the authorization
	tokenScheme string                          //Contains token scheme for tokenprovider
	customToken string                          //Holds the custom auth token to be used for authorization
	initOnce    utils.Once[*tokenWrapperResult] //To ensure tokenprovider will be initialized only once while aquiring token
	initFn      func(ctx context.Context) (*tokenWrapperResult, error)
	scopes      []string     //Contains scopes of the auth token
	http        atomic.Value //Contains the http client to be used for token provider
}

// tokenProvider need to be received as reference, to reflect updations to the structs
func (tkp *TokenProvider) AcquireToken(ctx context.Context) (string, string, error) {
	if !isEmpty(tkp.customToken) {
		return tkp.customToken, tkp.tokenScheme, nil
	}

	if tkp.initOnce != nil {
		_, err := tkp.initOnce.Do(func() (*tokenWrapperResult, error) { return tkp.initFn(ctx) })
		if err != nil {
			return "", "", err
		}
	}

	if tkp.tokenCred != nil {
		token, err := tkp.tokenCred.GetToken(ctx, policy.TokenRequestOptions{Scopes: tkp.scopes})
		if err != nil {
			return "", "", err
		}
		return token.Token, tkp.tokenScheme, nil
	}

	return "", "", fmt.Errorf("Error: No token info present in token provider")
}

func (tkp *TokenProvider) AuthorizationRequired() bool {
	return !(tkp.initOnce == nil && tkp.tokenCred == nil && isEmpty(tkp.customToken))
}

type tokenWrapperResult struct {
	credential azcore.TokenCredential
	scopes     []string
}

func (tkp *TokenProvider) setInit(kcsb *ConnectionStringBuilder, f func(*CloudInfo, *azcore.ClientOptions, string) (azcore.TokenCredential, error)) {
	tkp.initOnce = utils.NewOnce[*tokenWrapperResult]()
	tkp.initFn = func(ctx context.Context) (*tokenWrapperResult, error) {
		wrapper, err := tokenWrapper(ctx, kcsb, func() *http.Client { return tkp.http.Load().(*http.Client) }, f)
		if err != nil {
			return nil, err
		}

		tkp.tokenCred = wrapper.credential
		tkp.scopes = wrapper.scopes

		return wrapper, err
	}
}

func (tkp *TokenProvider) SetHttp(http *http.Client) {
	tkp.http.Store(http)
}

func tokenWrapper(ctx context.Context, kcsb *ConnectionStringBuilder, http func() *http.Client, f func(*CloudInfo, *azcore.ClientOptions, string) (azcore.TokenCredential, error)) (*tokenWrapperResult,
	error) {
	ci, cliOpts, appClientId, err := getCommonCloudInfo(ctx, kcsb, http)
	if err != nil {
		return nil, err
	}

	credential, err := f(ci, cliOpts, appClientId)
	if err != nil {
		return nil, err
	}

	resourceURI := ci.KustoServiceResourceID
	if ci.LoginMfaRequired {
		resourceURI = strings.Replace(resourceURI, ".kusto.", ".kustomfa.", 1)
	}
	scopes := []string{fmt.Sprintf("%s/.default", resourceURI)}

	return &tokenWrapperResult{
		credential: credential,
		scopes:     scopes,
	}, nil
}

func getCommonCloudInfo(ctx context.Context, kcsb *ConnectionStringBuilder, http func() *http.Client) (*CloudInfo, *azcore.ClientOptions, string, error) {
	client := http()
	if http == nil {
		return nil, nil, "", fmt.Errorf("error: No http client provided")
	}

	// The metadata determines the token audience and authority, so its source must itself be trusted,
	// independently of the endpoint the token is later sent to. Untrusted hosts are rejected before the
	// metadata request is sent.
	var cloud *CloudInfo
	err := truestedEndpoints.Instance.ValidateTrustedEndpointLazy(kcsb.DataSource, func() (string, error) {
		ci, err := getMetadata(ctx, kcsb.DataSource, client)
		if err != nil {
			return "", err
		}
		cloud = &ci
		return ci.LoginEndpoint, nil
	})
	if err != nil {
		return nil, nil, "", err
	}
	// Hosts trusted without the login endpoint (loopback, override policy, additional hosts) still need the metadata.
	if cloud == nil {
		ci, err := getMetadata(ctx, kcsb.DataSource, client)
		if err != nil {
			return nil, nil, "", err
		}
		cloud = &ci
	}
	cliOpts := kcsb.ClientOptions
	appClientId := kcsb.ApplicationClientId
	if cliOpts == nil {
		cliOpts = &azcore.ClientOptions{
			Transport: client,
		}
	}
	if cliOpts.Transport == nil {
		cliOpts.Transport = client
	}
	if isEmpty(cliOpts.Cloud.ActiveDirectoryAuthorityHost) {
		cliOpts.Cloud.ActiveDirectoryAuthorityHost = cloud.LoginEndpoint
	}
	if isEmpty(appClientId) {
		appClientId = cloud.KustoClientAppID
	}
	return cloud, cliOpts, appClientId, nil
}
