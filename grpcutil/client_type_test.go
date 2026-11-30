package grpcutil

import (
	"context"
	"net"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	hpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
)

type recordingHealth struct {
	hpb.UnimplementedHealthServer
	md metadata.MD
}

func (h *recordingHealth) Check(ctx context.Context, _ *hpb.HealthCheckRequest) (*hpb.HealthCheckResponse, error) {
	h.md, _ = metadata.FromIncomingContext(ctx)
	return &hpb.HealthCheckResponse{Status: hpb.HealthCheckResponse_SERVING}, nil
}

func (h *recordingHealth) Watch(_ *hpb.HealthCheckRequest, stream hpb.Health_WatchServer) error {
	h.md, _ = metadata.FromIncomingContext(stream.Context())
	return stream.Send(&hpb.HealthCheckResponse{Status: hpb.HealthCheckResponse_SERVING})
}

// forwardingHealth is a minimal proxy that forwards calls using the context it was handed,
// in the same way Flair forwards requests to its backends.
type forwardingHealth struct {
	hpb.UnimplementedHealthServer
	backend hpb.HealthClient
}

func (f forwardingHealth) Check(ctx context.Context, req *hpb.HealthCheckRequest) (*hpb.HealthCheckResponse, error) {
	return f.backend.Check(ctx, req)
}

func (f forwardingHealth) Watch(req *hpb.HealthCheckRequest, stream hpb.Health_WatchServer) error {
	client, err := f.backend.Watch(stream.Context(), req)
	if err != nil {
		return err
	}
	resp, err := client.Recv()
	if err != nil {
		return err
	}
	return stream.Send(resp)
}

// serve starts s on a local port, returning its address. It is stopped when the test ends.
func serve(t *testing.T, lis net.Listener, s *grpc.Server) string {
	t.Helper()
	go s.Serve(lis)
	t.Cleanup(s.Stop)
	return lis.Addr().String()
}

// serveBackend starts a plain gRPC server hosting the given health server.
func serveBackend(t *testing.T, h hpb.HealthServer) string {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	s := grpc.NewServer()
	hpb.RegisterHealthServer(s, h)
	return serve(t, lis, s)
}

// handledCount returns the value of grpc_server_handled_total for the given method and client_type label.
func handledCount(t *testing.T, method, clientType string) float64 {
	t.Helper()
	families, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)
	for _, family := range families {
		if family.GetName() != "grpc_server_handled_total" {
			continue
		}
		for _, m := range family.GetMetric() {
			labels := map[string]string{}
			for _, l := range m.GetLabel() {
				labels[l.GetName()] = l.GetValue()
			}
			if labels["client_type"] == clientType && labels["grpc_method"] == method {
				return m.GetCounter().GetValue()
			}
		}
	}
	return 0
}

// TestServerMetricsClientType checks that the server's gRPC metrics carry a client_type label
// populated from the Mettle-Client-Type header, and that it is empty when no header is sent.
// It goes through a real server and client so it covers both ends of the header.
func TestServerMetricsClientType(t *testing.T) {
	for _, tc := range []struct {
		name       string
		clientType string
	}{
		{
			name:       "client type is recorded as a label",
			clientType: "test-metrics-worker",
		},
		{
			name:       "missing client type gives an empty label",
			clientType: "",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			lis, s := NewServer(t.Context(), Opts{Host: "127.0.0.1"})
			conn, err := Dial(serve(t, lis, s), false, "", "", tc.clientType)
			require.NoError(t, err)
			t.Cleanup(func() { conn.Close() })

			_, err = hpb.NewHealthClient(conn).Check(t.Context(), &hpb.HealthCheckRequest{})
			require.NoError(t, err)

			assert.Equal(t, 1.0, handledCount(t, "Check", tc.clientType))
		})
	}
}

// TestDialOptionsClientType checks that DialOptions (used by the Remote Execution SDK clients
// in rexclient) attach the client type header to outgoing requests.
func TestDialOptionsClientType(t *testing.T) {
	backend := &recordingHealth{}
	conn, err := grpc.NewClient(serveBackend(t, backend), append(DialOptions("", "client-type"), grpc.WithTransportCredentials(insecure.NewCredentials()))...)
	require.NoError(t, err)
	t.Cleanup(func() { conn.Close() })

	_, err = hpb.NewHealthClient(conn).Check(t.Context(), &hpb.HealthCheckRequest{})
	require.NoError(t, err)

	assert.Equal(t, []string{"client-type"}, backend.md.Get(ClientTypeHeader))
}

// TestProxyClientType checks that a server with ProxyName set (as Flair does) forwards the incoming
// client type to its backends prefixed with its name, for both unary and streaming calls.
// The proxy's own connection to the backend is dialled with backendType to check that a default
// client type on that connection doesn't produce a second header or override the forwarded one.
func TestProxyClientType(t *testing.T) {
	for _, tc := range []struct {
		name        string
		incoming    string
		backendType string
		stream      bool
		want        []string
	}{
		{
			name:     "unary call is prefixed",
			incoming: "mettle-worker",
			want:     []string{"flair-mettle-worker"},
		},
		{
			name:     "streaming call is prefixed",
			incoming: "mettle-worker",
			stream:   true,
			want:     []string{"flair-mettle-worker"},
		},
		{
			name: "missing incoming type becomes the proxy name",
			want: []string{"flair"},
		},
		{
			name:   "missing incoming type becomes the proxy name for streams",
			stream: true,
			want:   []string{"flair"},
		},
		{
			name:        "forwarded type wins over the connection default",
			incoming:    "please",
			backendType: "flair",
			want:        []string{"flair-please"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			backend := &recordingHealth{}
			backendConn, err := Dial(serveBackend(t, backend), false, "", "", tc.backendType)
			require.NoError(t, err)
			t.Cleanup(func() { backendConn.Close() })

			lis, s := NewServer(t.Context(), Opts{Host: "127.0.0.1", NoHealth: true, ProxyName: "flair"})
			hpb.RegisterHealthServer(s, forwardingHealth{backend: hpb.NewHealthClient(backendConn)})
			conn, err := Dial(serve(t, lis, s), false, "", "", tc.incoming)
			require.NoError(t, err)
			t.Cleanup(func() { conn.Close() })

			client := hpb.NewHealthClient(conn)
			if tc.stream {
				w, err := client.Watch(t.Context(), &hpb.HealthCheckRequest{})
				require.NoError(t, err)
				_, err = w.Recv()
				require.NoError(t, err)
			} else {
				_, err = client.Check(t.Context(), &hpb.HealthCheckRequest{})
				require.NoError(t, err)
			}

			assert.Equal(t, tc.want, backend.md.Get(ClientTypeHeader))
		})
	}
}
