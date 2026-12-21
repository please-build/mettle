package rpc

import (
	"context"
	"testing"

	pb "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/please-build/mettle/auth"
)

const getCapabilitiesMethod = "/build.bazel.remote.execution.v2.Capabilities/GetCapabilities"

func TestGetCapabilitiesUpdateEnabled(t *testing.T) {
	for name, tc := range map[string]struct {
		permissions []string
		expected    bool
	}{
		"read only":  {[]string{auth.Capabilities, auth.CASRead, auth.ACRead}, false},
		"read write": {[]string{auth.Capabilities, auth.CASRead, auth.ACRead, auth.CASWrite, auth.ACWrite}, true},
	} {
		t.Run(name, func(t *testing.T) {
			a := auth.MustNewAuthenticator(t.Context(), &auth.Config{Roles: map[string]auth.Role{
				"anonymous": {Permissions: tc.permissions, Principals: []string{auth.AnonymousPrincipal}},
			}})
			ctx, err := a.AuthRPC(t.Context(), getCapabilitiesMethod)
			require.NoError(t, err)
			caps, err := (&server{}).GetCapabilities(ctx, &pb.GetCapabilitiesRequest{})
			require.NoError(t, err)
			assert.Equal(t, tc.expected, caps.CacheCapabilities.ActionCacheUpdateCapabilities.UpdateEnabled)
		})
	}
}

func TestGetCapabilitiesNoAuthenticator(t *testing.T) {
	var a *auth.Authenticator
	ctx, err := a.AuthRPC(context.Background(), getCapabilitiesMethod)
	require.NoError(t, err)
	caps, err := (&server{}).GetCapabilities(ctx, &pb.GetCapabilitiesRequest{})
	require.NoError(t, err)
	assert.True(t, caps.CacheCapabilities.ActionCacheUpdateCapabilities.UpdateEnabled)
}
