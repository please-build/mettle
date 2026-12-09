subinclude("///go//build_defs:go")

package(default_visibility = ["PUBLIC"])

go_toolchain(
    name = "toolchain",
    install_std = False,
    version = "1.27.5",
)

go_stdlib(
    name = "std",
    tags = [
        "netgo",
        "osusergo",
    ],
)

go_repo(
    module = "github.com/thought-machine/http-admin",
    version = "v1.2.0",
)

go_repo(
    module = "github.com/hashicorp/errwrap",
    version = "v1.1.0",
)

go_repo(
    module = "github.com/dustin/go-humanize",
    version = "v1.1.0",
)

go_repo(
    module = "google.golang.org/protobuf",
    version = "v1.36.12",
)

# For go-proto-rules
filegroup(
    name = "protobuf",
    exported_deps = [
        "///third_party/go/google.golang.org_protobuf//reflect/protoreflect",
        "///third_party/go/google.golang.org_protobuf//runtime/protoimpl",
    ],
)

go_repo(
    module = "google.golang.org/genproto/googleapis/rpc",
    version = "v0.0.0-20261202194610-22e8acf14972",
)

go_repo(
    module = "google.golang.org/api",
    version = "v0.288.0",
)

go_repo(
    module = "github.com/go-logr/logr",
    version = "v1.4.4",
)

go_repo(
    module = "cloud.google.com/go",
    version = "v0.123.0",
)

go_repo(
    module = "golang.org/x/net",
    version = "v0.63.0",
)

go_repo(
    module = "github.com/stretchr/testify",
    version = "v1.12.1",
)

go_repo(
    module = "go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp",
    version = "v0.69.0",
)

go_repo(
    module = "google.golang.org/grpc/cmd/protoc-gen-go-grpc",
    version = "v1.6.2",
)

go_repo(
    module = "golang.org/x/text",
    version = "v0.44.0",
)

go_repo(
    module = "golang.org/x/sys",
    version = "v0.50.0",
)

go_repo(
    module = "golang.org/x/xerrors",
    version = "v0.0.0-20240903120638-7835f813f4da",
)

go_repo(
    module = "github.com/envoyproxy/protoc-gen-validate",
    version = "v1.3.3",
)

go_repo(
    module = "github.com/mostynb/go-grpc-compression",
    version = "v1.2.3",
)

go_repo(
    module = "github.com/googleapis/gax-go/v2",
    version = "v2.23.0",
)

go_repo(
    module = "github.com/munnerz/goautoneg",
    version = "v0.0.0-20191010083416-a7dc8b61c822",
)

go_repo(
    module = "golang.org/x/term",
    version = "v0.48.0",
)

go_repo(
    module = "go.opentelemetry.io/otel/sdk",
    version = "v1.48.0",
)

go_repo(
    module = "github.com/go-redis/redis/v8",
    version = "v8.11.5",
)

go_repo(
    module = "github.com/dgryski/go-rendezvous",
    version = "v0.0.0-20200823014737-9f7001d12a5f",
)

go_repo(
    module = "github.com/go-logr/stdr",
    version = "v1.2.2",
)

go_repo(
    module = "gopkg.in/op/go-logging.v1",
    version = "v1.0.0-20160211212156-b2cb9fa56473",
)

go_repo(
    module = "github.com/google/pprof",
    version = "v0.0.0-20261118010117-084b33a85f63",
)

go_repo(
    module = "github.com/google/uuid",
    version = "v1.6.0",
)

go_repo(
    module = "github.com/pborman/uuid",
    version = "v1.2.0",
)

go_repo(
    module = "github.com/googleapis/enterprise-certificate-proxy",
    version = "v0.3.18",
)

go_repo(
    module = "github.com/bazelbuild/remote-apis",
    version = "v0.0.0-20260331222004-becdd8f9ff81",
)

go_repo(
    module = "cloud.google.com/go/pubsub",
    version = "v1.50.4",
)

go_repo(
    module = "cloud.google.com/go/compute/metadata",
    version = "v0.9.0",
)

go_repo(
    module = "github.com/hashicorp/go-cleanhttp",
    version = "v0.5.2",
)

go_repo(
    module = "gocloud.dev",
    version = "v0.46.0",
)

go_repo(
    module = "github.com/shirou/gopsutil",
    version = "v3.21.11+incompatible",
)

go_repo(
    module = "github.com/prometheus/common",
    version = "v0.74.0",
)

go_repo(
    module = "go.uber.org/automaxprocs",
    version = "v1.6.0",
)

go_repo(
    module = "github.com/pkg/xattr",
    version = "v0.4.12",
)

go_repo(
    module = "github.com/mostynb/zstdpool-syncpool",
    version = "v0.0.7",
)

go_repo(
    module = "github.com/golang/protobuf",
    version = "v1.5.4",
)

go_repo(
    module = "github.com/thought-machine/go-flags",
    version = "v1.7.0",
)

go_repo(
    module = "github.com/dgraph-io/ristretto",
    version = "v0.2.0",
)

go_repo(
    module = "github.com/kr/text",
    version = "v0.2.0",
)

go_repo(
    module = "google.golang.org/genproto/googleapis/api",
    version = "v0.0.0-20260817212433-ac3dfec99bb1",
)

go_repo(
    module = "github.com/prometheus/client_model",
    version = "v0.6.3",
)

go_repo(
    module = "github.com/peterebden/go-sri",
    version = "v1.1.1",
)

go_repo(
    module = "github.com/felixge/httpsnoop",
    version = "v1.1.0",
)

go_repo(
    module = "google.golang.org/genproto/googleapis/bytestream",
    version = "v0.0.0-20260706201446-f0a921348800",
)

go_repo(
    module = "github.com/prometheus/client_golang",
    version = "v1.25.0",
)

go_repo(
    module = "gopkg.in/yaml.v3",
    version = "v3.0.1",
)

go_repo(
    module = "golang.org/x/oauth2",
    version = "v0.38.0",
)

go_repo(
    module = "go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc",
    version = "v0.69.0",
)

go_repo(
    module = "github.com/grpc-ecosystem/go-grpc-middleware/v2",
    version = "v2.3.3",
)

go_repo(
    module = "cloud.google.com/go/monitoring",
    version = "v1.29.0",
)

go_repo(
    module = "cloud.google.com/go/longrunning",
    version = "v1.2.0",
)

go_repo(
    module = "cloud.google.com/go/iam",
    version = "v1.11.0",
)

go_repo(
    module = "github.com/peterebden/go-cli-init/v4",
    version = "v4.0.2",
)

go_repo(
    module = "github.com/google/s2a-go",
    version = "v0.1.9",
)

go_repo(
    module = "github.com/prometheus/procfs",
    version = "v0.23.0",
)

go_repo(
    module = "golang.org/x/crypto",
    version = "v0.59.0",
)

go_repo(
    module = "golang.org/x/sync",
    version = "v0.25.0",
)

go_repo(
    module = "github.com/cespare/xxhash/v2",
    version = "v2.3.0",
)

go_repo(
    module = "go.opentelemetry.io/otel",
    version = "v1.48.0",
)

go_repo(
    module = "github.com/golang/glog",
    version = "v1.2.5",
)

go_repo(
    module = "github.com/sirupsen/logrus",
    version = "v1.9.4",
)

go_repo(
    module = "github.com/klauspost/compress",
    version = "v1.20.1",
)

go_repo(
    module = "google.golang.org/grpc",
    version = "v1.85.0",
)

# For go-proto-rules
filegroup(
    name = "grpc",
    exported_deps = [
        "///third_party/go/google.golang.org_grpc//:grpc",
        "///third_party/go/google.golang.org_grpc//codes",
        "///third_party/go/google.golang.org_grpc//status",
    ],
)

go_repo(
    module = "google.golang.org/genproto",
    version = "v0.0.0-20260706201446-f0a921348800",
)

go_repo(
    module = "github.com/pkg/errors",
    version = "v0.9.1",
)

go_repo(
    module = "github.com/hashicorp/go-retryablehttp",
    version = "v0.7.8",
)

go_repo(
    module = "github.com/gorilla/mux",
    version = "v1.8.1",
)

go_repo(
    module = "cloud.google.com/go/storage",
    version = "v1.63.0",
)

go_repo(
    module = "github.com/beorn7/perks",
    version = "v1.0.1",
)

go_repo(
    module = "go.opentelemetry.io/otel/sdk/metric",
    version = "v1.48.0",
)

go_repo(
    module = "github.com/hashicorp/go-multierror",
    version = "v1.1.1",
)

go_repo(
    module = "github.com/cncf/xds/go",
    version = "v0.0.0-20260202195803-dba9d589def2",
)

go_repo(
    module = "github.com/google/wire",
    version = "v0.7.0",
)

go_repo(
    module = "go.opentelemetry.io/otel/trace",
    version = "v1.48.0",
)

go_repo(
    module = "go.opentelemetry.io/otel/metric",
    version = "v1.48.0",
)

go_repo(
    module = "github.com/grpc-ecosystem/go-grpc-middleware/providers/prometheus",
    version = "v1.1.0",
)

go_repo(
    module = "golang.org/x/time",
    version = "v0.15.0",
)

go_mod_download(
    name = "remote-apis-sdks_download",
    labels = ["go_replace_directive"],
    module = "github.com/peterebden/remote-apis-sdks",
    version = "v0.0.0-20230519151942-2a9420921957",
)

go_repo(
    download = ":remote-apis-sdks_download",
    module = "github.com/bazelbuild/remote-apis-sdks",
)

go_repo(
    licences = ["Apache-2.0"],
    module = "cloud.google.com/go/profiler",
    version = "v0.6.0",
)

go_repo(
    licences = ["MIT"],
    module = "github.com/go-ole/go-ole",
    version = "v1.3.0",
)

go_repo(
    licences = ["MIT"],
    module = "github.com/yusufpapurcu/wmi",
    version = "v1.2.4",
)

go_repo(
    licences = ["Apache-2.0"],
    module = "go.opentelemetry.io/auto/sdk",
    version = "v1.2.2",
)

go_repo(
    licences = ["Apache-2.0"],
    module = "cel.dev/expr",
    version = "v0.25.3",
)

go_repo(
    licences = ["Apache-2.0"],
    module = "cloud.google.com/go/auth",
    version = "v0.21.0",
)

go_repo(
    licences = ["Apache-2.0"],
    module = "cloud.google.com/go/auth/oauth2adapt",
    version = "v0.2.8",
)

go_repo(
    licences = ["Apache-2.0"],
    module = "cloud.google.com/go/pubsub/v2",
    version = "v2.6.1",
)

go_repo(
    module = "github.com/GoogleCloudPlatform/opentelemetry-operations-go/detectors/gcp",
    version = "v1.35.0",
)

go_repo(
    module = "github.com/GoogleCloudPlatform/opentelemetry-operations-go/exporter/metric",
    version = "v0.58.0",
)

go_repo(
    module = "github.com/GoogleCloudPlatform/opentelemetry-operations-go/internal/resourcemapping",
    version = "v0.58.0",
)

go_repo(
    licences = ["Apache-2.0"],
    module = "github.com/envoyproxy/go-control-plane/envoy",
    version = "v1.39.1-0.20260819172001-e6e3fd93e4be",
)

go_repo(
    licences = ["Apache-2.0"],
    module = "github.com/go-jose/go-jose/v4",
    version = "v4.1.9",
)

go_repo(
    licences = ["BSD-3-Clause"],
    module = "github.com/planetscale/vtprotobuf",
    version = "v0.6.1-0.20240319094008-0393e58bdf10",
)

go_repo(
    licences = ["Apache-2.0"],
    module = "github.com/spiffe/go-spiffe/v2",
    version = "v2.8.1",
)

go_repo(
    licences = [
        "Apache-2.0",
        "BSD-3-Clause",
    ],
    module = "go.opentelemetry.io/contrib/detectors/gcp",
    version = "v1.45.0",
)

go_repo(
    licences = ["MIT"],
    module = "github.com/felixge/fgprof",
    version = "v0.9.5",
)

go_repo(
    licences = ["MIT"],
    module = "github.com/pandatix/go-abnf",
    version = "v0.5.5",
)

go_repo(
    licences = ["MIT"],
    module = "go.yaml.in/yaml/v3",
    version = "v3.0.6",
)

go_repo(
    licences = ["MIT"],
    module = "github.com/alicebob/miniredis/v2",
    version = "v2.40.0",
)

go_repo(
    licences = ["MIT"],
    module = "github.com/yuin/gopher-lua",
    version = "v1.1.1",
)

go_repo(
    licences = ["MPL-2.0"],
    module = "github.com/hashicorp/golang-lru/v2",
    version = "v2.0.7",
)

go_repo(
    licences = ["BSD-2-Clause"],
    module = "github.com/rabbitmq/amqp091-go",
    version = "v1.17.0",
)

go_repo(
    licences = ["Apache-2.0"],
    module = "gocloud.dev/pubsub/rabbitpubsub",
    version = "v0.46.0",
)

go_repo(
    licences = [
        "Apache-2.0",
        "BSD-3-Clause",
    ],
    module = "go.opentelemetry.io/otel/log",
    version = "v1.48.0",
)
