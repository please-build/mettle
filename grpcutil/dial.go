package grpcutil

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"os"
	"strings"
	"time"

	"golang.org/x/oauth2"
	"google.golang.org/api/idtoken"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/keepalive"
)

// ClientCreds defines how a client authenticates to a server.
type ClientCreds struct {
	TokenFile       string `long:"token_file" env:"TOKEN_FILE" description:"File containing a static token to authenticate with"`
	IDTokenAudience string `long:"id_token_audience" env:"ID_TOKEN_AUDIENCE" description:"Authenticate with Google ID tokens for this audience (uses Application Default Credentials)"`
}

// dialOptions returns the per-RPC credentials for these creds, if any.
// The context must outlive the connection since it is used to refresh tokens.
func (c ClientCreds) dialOptions(ctx context.Context) []grpc.DialOption {
	if c.IDTokenAudience != "" && c.TokenFile != "" {
		log.Fatalf("Cannot specify both --token_file and --id_token_audience")
	} else if c.IDTokenAudience != "" {
		ts, err := idtoken.NewTokenSource(ctx, c.IDTokenAudience)
		if err != nil {
			log.Fatalf("Failed to initialise Google ID token source: %s", err)
		}
		return []grpc.DialOption{grpc.WithPerRPCCredentials(tokenSourceCredProvider{ts})}
	} else if c.TokenFile != "" {
		return []grpc.DialOption{grpc.WithPerRPCCredentials(tokenCredProvider{
			"authorization": "Bearer " + mustLoadToken(c.TokenFile),
		})}
	}
	return nil
}

// Dial is a convenience function wrapping up some common gRPC functionality.
// If the URL is prefixed by a protocol (grpc:// or grpcs://) that overrides the TLS flag.
// The client type, if non-empty, is sent as the mettle-client-type header on all requests that don't already set one.
func Dial(ctx context.Context, address string, tls bool, caFile string, creds ClientCreds, clientType string) (*grpc.ClientConn, error) {
	address, tls = parseAddress(address, tls)
	return grpc.Dial(address, append(DialOptions(ctx, creds, clientType), tlsOpt(tls, caFile))...)
}

// DialOptions returns some common dial options.
// The context must outlive any connections made with them.
func DialOptions(ctx context.Context, creds ClientCreds, clientType string) []grpc.DialOption {
	opts := []grpc.DialOption{
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(419430400)),
		grpc.WithKeepaliveParams(keepalive.ClientParameters{
			Time:    20 * time.Second,
			Timeout: 20 * time.Second,
		}),
	}
	if clientType != "" {
		opts = append(opts, clientTypeDialOptions(clientType)...)
	}
	return append(opts, creds.dialOptions(ctx)...)
}

func tlsOpt(useTLS bool, caFile string) grpc.DialOption {
	if useTLS {
		if caFile != "" {
			return grpc.WithTransportCredentials(credentials.NewTLS(&tls.Config{
				RootCAs: mustLoadCACert(caFile),
			}))
		}
		return grpc.WithTransportCredentials(credentials.NewClientTLSFromCert(nil, ""))
	}
	return grpc.WithInsecure()
}

// parseAddress parses a URL with an optional prefix like grpcs:// and returns the URL without it.
func parseAddress(url string, tlsDefault bool) (string, bool) {
	if strings.HasPrefix(url, "grpcs://") {
		return strings.TrimPrefix(url, "grpcs://"), true
	} else if strings.HasPrefix(url, "grpc://") {
		return strings.TrimPrefix(url, "grpc://"), false
	}
	return url, tlsDefault
}

// mustLoadCACert loads a CA cert from a file and dies on any errors.
func mustLoadCACert(filename string) *x509.CertPool {
	ca, err := os.ReadFile(filename)
	if err != nil {
		log.Fatalf("Failed to read CA cert from %s: %s", filename, err)
	}
	cp := x509.NewCertPool()
	if !cp.AppendCertsFromPEM(ca) {
		log.Fatalf("Failed to append CA cert to pool (invalid PEM file?)")
	}
	return cp
}

func mustLoadToken(tokenFile string) string {
	contents, err := os.ReadFile(tokenFile)
	if err != nil {
		log.Fatalf("Failed to read token file: %s", err)
	}
	return strings.TrimSpace(string(contents))
}

type tokenCredProvider map[string]string

func (cred tokenCredProvider) GetRequestMetadata(ctx context.Context, uri ...string) (map[string]string, error) {
	return cred, nil
}

func (cred tokenCredProvider) RequireTransportSecurity() bool {
	return false // Allow these to be provided over an insecure channel; this facilitates e.g. service meshes like Istio.
}

// tokenSourceCredProvider supplies tokens from an oauth2.TokenSource without requiring transport security.
type tokenSourceCredProvider struct {
	oauth2.TokenSource
}

func (cred tokenSourceCredProvider) GetRequestMetadata(ctx context.Context, uri ...string) (map[string]string, error) {
	token, err := cred.Token()
	if err != nil {
		return nil, err
	}
	return map[string]string{"authorization": token.Type() + " " + token.AccessToken}, nil
}

func (cred tokenSourceCredProvider) RequireTransportSecurity() bool {
	return false // As above, this facilitates service meshes.
}
