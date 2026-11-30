package grpcutil

import (
	"context"

	"github.com/prometheus/client_golang/prometheus"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
)

// ClientTypeHeader is the gRPC metadata key clients use to identify what kind of client they are.
// It is exposed as the client_type label on server metrics.
const ClientTypeHeader = "mettle-client-type"

const clientTypeLabel = "client_type"

// clientType returns the client type in the given metadata, or the empty string.
func clientType(md metadata.MD) string {
	if v := md.Get(ClientTypeHeader); len(v) > 0 {
		return v[0]
	}
	return ""
}

// clientTypeLabels extracts the metric labels for a request from its incoming metadata.
func clientTypeLabels(ctx context.Context) prometheus.Labels {
	md, _ := metadata.FromIncomingContext(ctx)
	return prometheus.Labels{clientTypeLabel: clientType(md)}
}

// withClientType returns a context whose outgoing client type is set to the given value.
func withClientType(ctx context.Context, value string) context.Context {
	md, _ := metadata.FromOutgoingContext(ctx)
	md = md.Copy()
	md.Set(ClientTypeHeader, value)
	return metadata.NewOutgoingContext(ctx, md)
}

// defaultClientType returns a context that carries a client type, using the given one if none is set.
func defaultClientType(ctx context.Context, value string) context.Context {
	if md, _ := metadata.FromOutgoingContext(ctx); clientType(md) != "" {
		return ctx
	}
	return withClientType(ctx, value)
}

func clientTypeDialOptions(value string) []grpc.DialOption {
	return []grpc.DialOption{
		grpc.WithChainUnaryInterceptor(func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
			return invoker(defaultClientType(ctx, value), method, req, reply, cc, opts...)
		}),
		grpc.WithChainStreamInterceptor(func(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, streamer grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
			return streamer(defaultClientType(ctx, value), desc, cc, method, opts...)
		}),
	}
}

// proxiedClientType returns the client type to forward for a request received with the given
// metadata, prefixed with the proxy's name.
func proxiedClientType(proxyName string, md metadata.MD) string {
	if incoming := clientType(md); incoming != "" {
		return proxyName + "-" + incoming
	}
	return proxyName
}

func proxyUnaryInterceptor(proxyName string) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		md, _ := metadata.FromIncomingContext(ctx)
		return handler(withClientType(ctx, proxiedClientType(proxyName, md)), req)
	}
}

func proxyStreamInterceptor(proxyName string) grpc.StreamServerInterceptor {
	return func(srv any, ss grpc.ServerStream, _ *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		md, _ := metadata.FromIncomingContext(ss.Context())
		return handler(srv, &contextStream{
			ServerStream: ss,
			ctx:          withClientType(ss.Context(), proxiedClientType(proxyName, md)),
		})
	}
}

// contextStream overrides the context of a ServerStream.
type contextStream struct {
	grpc.ServerStream
	ctx context.Context
}

func (s *contextStream) Context() context.Context {
	return s.ctx
}
