// Package worker implements the worker side of Mettle.
package worker

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/ioutil"
	"math"
	"os"
	"os/exec"
	"os/signal"
	"path"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"syscall"
	"time"

	psraw "cloud.google.com/go/pubsub/apiv1"
	"github.com/bazelbuild/remote-apis-sdks/go/pkg/client"
	"github.com/bazelbuild/remote-apis-sdks/go/pkg/command"
	"github.com/bazelbuild/remote-apis-sdks/go/pkg/digest"
	"github.com/bazelbuild/remote-apis-sdks/go/pkg/filemetadata"
	"github.com/bazelbuild/remote-apis-sdks/go/pkg/uploadinfo"
	pb "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	"github.com/dgraph-io/ristretto"
	"github.com/dustin/go-humanize"
	"github.com/go-redis/redis/v8"
	"github.com/golang/protobuf/proto"
	"github.com/golang/protobuf/ptypes"
	"github.com/golang/protobuf/ptypes/timestamp"
	"github.com/peterebden/go-cli-init/v4/logging"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/push"
	"github.com/prometheus/common/expfmt"
	"github.com/sirupsen/logrus"
	"gocloud.dev/pubsub"
	pspb "google.golang.org/genproto/googleapis/pubsub/v1"
	rpcstatus "google.golang.org/genproto/googleapis/rpc/status"
	"google.golang.org/grpc/codes"
	grpcstatus "google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/durationpb"

	mettlecli "github.com/please-build/mettle/cli"
	elan "github.com/please-build/mettle/elan/rpc"
	"github.com/please-build/mettle/grpcutil"
	"github.com/please-build/mettle/mettle/common"
	lpb "github.com/please-build/mettle/proto/lucidity"
	"github.com/please-build/mettle/rexclient"
	bbcas "github.com/please-build/mettle/third_party/proto/cas"
	bbru "github.com/please-build/mettle/third_party/proto/resourceusage"
)

var log = logging.MustGetLogger()
var logr = logrus.StandardLogger()

var totalBuilds = prometheus.NewCounter(prometheus.CounterOpts{
	Namespace: "mettle",
	Name:      "builds_total",
})
var currentBuilds = prometheus.NewGaugeVec(prometheus.GaugeOpts{
	Namespace: "mettle",
	Name:      "builds_current",
}, []string{"mettle_instance"})
var executeDurations = prometheus.NewHistogram(prometheus.HistogramOpts{
	Namespace: "mettle",
	Name:      "build_durations_secs",
	Buckets:   []float64{1, 5, 10, 30, 60, 120, 300, 600, 900, 1200},
})
var fetchDurations = prometheus.NewHistogram(prometheus.HistogramOpts{
	Namespace: "mettle",
	Name:      "fetch_durations_secs",
	Buckets:   []float64{1, 2, 5, 10, 20, 50, 200, 500},
})
var uploadDurations = prometheus.NewHistogram(prometheus.HistogramOpts{
	Namespace: "mettle",
	Name:      "upload_durations_secs",
	Buckets:   []float64{1, 2, 5, 10, 20, 50, 200, 500},
})
var peakMemory = prometheus.NewHistogram(prometheus.HistogramOpts{
	Namespace: "mettle",
	Name:      "peak_memory_usage_mb",
	Buckets:   []float64{50, 200, 500, 1000, 5000, 10000},
})
var cpuUsage = prometheus.NewHistogram(prometheus.HistogramOpts{
	Namespace: "mettle",
	Name:      "cpu_usage_per_sec",
	Buckets:   []float64{0.2, 0.5, 1.0, 2.0, 5.0},
})
var cacheHits = prometheus.NewCounter(prometheus.CounterOpts{
	Namespace: "mettle",
	Name:      "cache_hits_total",
})
var cacheMisses = prometheus.NewCounter(prometheus.CounterOpts{
	Namespace: "mettle",
	Name:      "cache_misses_total",
})
var blobNotFoundErrors = prometheus.NewCounterVec(prometheus.CounterOpts{
	Namespace: "mettle",
	Name:      "blob_not_found_errors_total",
}, []string{"version"})
var packsDownloaded = prometheus.NewCounter(prometheus.CounterOpts{
	Namespace: "mettle",
	Name:      "packs_downloaded_total",
})
var packBytesRead = prometheus.NewCounter(prometheus.CounterOpts{
	Namespace: "mettle",
	Name:      "pack_bytes_read_total",
})
var collectOutputErrors = prometheus.NewCounter(prometheus.CounterOpts{
	Namespace: "mettle",
	Name:      "collect_output_errors_total",
})

var nackedMessages = prometheus.NewCounter(prometheus.CounterOpts{
	Namespace: "mettle",
	Name:      "nacked_messages_total",
})

var actionTimeout = prometheus.NewCounter(prometheus.CounterOpts{
	Namespace: "mettle",
	Name:      "action_timeout",
})

// ErrTimeout is returned when the build action exceeds the action timeout
var ErrTimeout = errors.New("action execution timed out")

var metrics = []prometheus.Collector{
	totalBuilds,
	currentBuilds,
	executeDurations,
	fetchDurations,
	uploadDurations,
	peakMemory,
	cpuUsage,
	cacheHits,
	cacheMisses,
	blobNotFoundErrors,
	redisHits,
	redisMisses,
	redisBytesRead,
	redisLatency,
	packsDownloaded,
	packBytesRead,
	collectOutputErrors,
	nackedMessages,
	actionTimeout,
	cgroupPeakAnon,
	cgroupPeakWorkingSet,
	cgroupMaxEvents,
	cgroupOOMKills,
}

func init() {
	for _, metric := range metrics {
		prometheus.MustRegister(metric)
	}
}

// Opts configures a worker.
type Opts struct {
	InstanceName      string
	RequestQueue      string
	ResponseQueue     string
	Name              string // Defaults to the hostname if empty.
	Storage           string
	SecureStorage     bool
	Creds             grpcutil.ClientCreds
	Dir               string
	Clean             bool
	CacheDir          string
	CachePrefix       []string
	CacheParts        []string
	MaxCacheSize      int64
	BrowserURL        string
	Sandbox           string
	AltSandbox        string
	Lucidity          string
	LucidityAudience  string // ID token audience for Lucidity; if it matches the storage audience it's possible to re-use tokens across them which may be suboptimal from a security perspective.
	PromGatewayURL    string
	PrimaryRedis      *redis.Client
	ReadRedis         *redis.Client
	LargeBlobSize     int64
	MinDiskSpace      int64
	MemoryThreshold   float64
	WarnMemory        int64   // Peak working set in bytes above which an action is logged. 0 disables it.
	WarnCPU           float64 // Average CPU cores above which an action is logged. 0 disables it.
	VersionFile       string
	Costs             map[string]mettlecli.Currency
	AckExtension      time.Duration
	PreflightAction   bool
	ConnCheck         string
	ConnCheckPeriod   time.Duration
	ImmediateShutdown bool
	// FailedConditionalWriteLogRate logs 1 in this many CAS writes that fail because the blob already exists. Zero disables logging.
	FailedConditionalWriteLogRate int
}

// RunForever runs the worker, receiving jobs until terminated.
func RunForever(ctx context.Context, opts Opts) {
	err := runForever(ctx, opts)
	log.Fatalf("Failed to run: %s", err)
}

// RunOne runs one single request, returning any error received.
// The queues and resource limits in opts are overridden since only a single local task is run.
func RunOne(ctx context.Context, opts Opts, digest *pb.Digest) error {
	opts.RequestQueue = "mem://requests"
	opts.ResponseQueue = "mem://responses"
	opts.MaxCacheSize = 0
	opts.MinDiskSpace = math.MaxInt64
	opts.MemoryThreshold = 100.0
	// Must create this to submit on first
	topic := common.MustOpenTopic(ctx, opts.RequestQueue)
	w, err := initialiseWorker(ctx, opts)
	if err != nil {
		return err
	}
	defer w.ShutdownQueues(ctx)

	logr.WithFields(logrus.Fields{
		"hash": digest.Hash,
	}).Info("Queuing task")
	b, _ := proto.Marshal(&pb.ExecuteRequest{
		InstanceName: opts.InstanceName,
		ActionDigest: digest,
	})
	if err := topic.Send(ctx, &pubsub.Message{Body: b}); err != nil {
		log.Fatalf("Failed to submit job to internal queue: %s", err)
	}
	logr.WithFields(logrus.Fields{
		"hash": digest.Hash,
	}).Info("Queued task")

	if response, err := w.RunTask(ctx); err != nil {
		return fmt.Errorf("Failed to run task: %s", err)
	} else if response.Result == nil {
		return fmt.Errorf("Execution unsuccessful: %s", response.Status)
	} else if response.Result.ExitCode != 0 {
		return fmt.Errorf("Execution failed: %s", response.Message)
	}
	logr.WithFields(logrus.Fields{
		"hash": digest.Hash,
	}).Info("Completed execution successfully")
	return nil
}

func runForever(ctx context.Context, opts Opts) error {
	w, err := initialiseWorker(ctx, opts)
	if err != nil {
		return err
	}
	defer w.ShutdownQueues(ctx)

	if opts.PreflightAction {
		if err := w.runPreflightAction(ctx); err != nil {
			return err
		}
	}

	ch := make(chan os.Signal, 2)
	signal.Notify(ch, syscall.SIGHUP, syscall.SIGINT, syscall.SIGQUIT, syscall.SIGABRT, syscall.SIGTERM)
	ctx, cancel := context.WithCancel(ctx)
	go func() {
		sig := <-ch
		if opts.ImmediateShutdown {
			w.forceShutdown(fmt.Sprintf("Received shutdown signal %s, shutting down...", sig))
		}
		log.Warning("Received signal %s, shutting down when any in-progress task completes or times out", sig)
		cancel()

		for {
			select {
			case <-time.After(10 * time.Minute):
				w.forceShutdown("Exceeded timeout, shutting down immediately...")
			case sig = <-ch:
				w.forceShutdown(fmt.Sprintf("Received another signal %s, shutting down immediately...", sig))
			}
		}
	}()
	w.checkConnectivity(opts.ConnCheck)
	go w.periodicallyPushMetrics()
	defer w.metricTicker.Stop()
	t := time.NewTicker(opts.ConnCheckPeriod)
	defer t.Stop()
	for {
		w.waitForFreeResources()
		w.waitForLiveConnection(ctx)
		w.waitIfDisabled()

		// Run the connectivity check if the period has expired
		select {
		case <-t.C:
			w.checkConnectivity(opts.ConnCheck)
		default:
		}

		// Run an explicit GC to clear up after the last task; ideally we leave as much free as
		// possible for the subprocesses.
		runtime.GC()
		w.Report(true, false, true, "Awaiting next task...")
		_, err := w.RunTask(ctx)
		if ctx.Err() != nil {
			// Error came from a signal triggered above. Give a brief period to send reports then die.
			time.Sleep(500 * time.Millisecond)
			return fmt.Errorf("terminated by signal")
		}
		if err != nil {
			// If we get an error back here, we have failed to communicate with one of
			// our queues or something else bad happened internally  so we are basically doomed
			// and should stop.
			err = fmt.Errorf("Failed to run task: %s", err)
			w.Report(false, false, false, "%s", err)
			return err
		}
	}
}

func initialiseWorker(ctx context.Context, opts Opts) (*worker, error) {
	// Make sure we have a directory to run in
	if err := os.MkdirAll(opts.Dir, os.ModeDir|0755); err != nil {
		return nil, fmt.Errorf("Failed to create working directory: %s", err)
	}
	if opts.CacheDir != "" && (len(opts.CachePrefix) > 0 || len(opts.CacheParts) > 0) {
		// If we're gonna be copying to the cache dir we should make sure it exists first.
		if err := os.MkdirAll(opts.CacheDir, os.ModeDir|0755); err != nil {
			return nil, fmt.Errorf("Failed to create cache directory: %s", err)
		}
	}
	// Remove anything existing within this directory.
	// We don't just do a RemoveAll above in case we don't have permissions to create it in the first place.
	if opts.Clean {
		files, err := ioutil.ReadDir(opts.Dir)
		if err != nil {
			return nil, err // If we can't even list the directory, may as well bomb out now.
		}
		for _, file := range files {
			if err := os.RemoveAll(path.Join(opts.Dir, file.Name())); err != nil {
				log.Warning("Failed to remove existing work directory: %s", err)
			}
		}
	}
	// If no name is given, default to the hostname.
	if opts.Name == "" {
		hostname, err := os.Hostname()
		if err != nil {
			return nil, fmt.Errorf("Failed to determine hostname, must pass --name explicitly: %s", err)
		}
		opts.Name = hostname
		log.Notice("This is %s", opts.Name)
	}
	// Check this exists upfront
	if opts.Sandbox != "" {
		if _, err := os.Stat(opts.Sandbox); err != nil {
			return nil, fmt.Errorf("Error checking sandbox tool: %s", err)
		}
	}
	client, err := elan.New(ctx, opts.Storage, opts.SecureStorage, opts.Creds, "worker", elan.WithFailedConditionalWriteLogRate(opts.FailedConditionalWriteLogRate))
	if err != nil {
		return nil, err
	}

	home, err := os.UserHomeDir()
	if err != nil {
		return nil, err
	}
	abspath, err := filepath.Abs(opts.Dir)
	if err != nil {
		return nil, fmt.Errorf("Failed to make path absolute: %s", err)
	}

	requests, err := common.OpenSubscription(ctx, opts.RequestQueue, 1)
	if err != nil {
		return nil, err
	}
	w := &worker{
		requests:        requests,
		responses:       common.MustOpenTopic(ctx, opts.ResponseQueue),
		ackExtension:    opts.AckExtension,
		client:          client,
		rclient:         rexclient.Uninitialised(),
		rootDir:         abspath,
		clean:           opts.Clean,
		home:            home,
		name:            opts.Name,
		sandbox:         mustAbs(opts.Sandbox),
		altSandbox:      mustAbs(opts.AltSandbox),
		limiter:         make(chan struct{}, downloadParallelism),
		iolimiter:       make(chan struct{}, ioParallelism),
		browserURL:      opts.BrowserURL,
		promGatewayURL:  opts.PromGatewayURL,
		startTime:       time.Now(),
		diskSpace:       opts.MinDiskSpace,
		memoryThreshold: opts.MemoryThreshold,
		warnMemory:      opts.WarnMemory,
		warnCPU:         opts.WarnCPU,
		instanceName:    opts.InstanceName,
		costs:           map[string]*bbru.MonetaryResourceUsage_Expense{},
		metricTicker:    time.NewTicker(5 * time.Minute),
	}
	if opts.PrimaryRedis != nil {
		w.client = newRedisClient(client, opts.PrimaryRedis, opts.ReadRedis, opts.LargeBlobSize)
	}
	if opts.AckExtension > 0 {
		if !strings.HasPrefix(opts.RequestQueue, "gcppubsub://") {
			return nil, fmt.Errorf("Cannot specify a non-zero ack extension on subscription %s", opts.RequestQueue)
		}
		w.ackExtensionSub = strings.TrimPrefix(opts.RequestQueue, "gcppubsub://")
	}
	if opts.CacheDir != "" {
		w.fileCache = newCache(opts.CacheDir, opts.CachePrefix, opts.CacheParts)
	}
	if opts.MaxCacheSize > 0 {
		c, err := ristretto.NewCache(&ristretto.Config{
			NumCounters: opts.MaxCacheSize / 10, // bit of a guess
			MaxCost:     opts.MaxCacheSize,
			BufferItems: 64, // recommended by upstream
		})
		if err != nil {
			return nil, fmt.Errorf("Failed to create cache: %s", err)
		}
		w.cache = c
	}
	// Load the version file if given
	if opts.VersionFile != "" {
		if b, err := os.ReadFile(opts.VersionFile); err != nil {
			log.Errorf("Failed to read version file: %s", err)
		} else {
			w.version = strings.TrimSpace(string(b))
		}
	}
	if opts.Lucidity != "" {
		w.lucidChan = make(chan *lpb.Worker, 100)
		log.Notice("Dialling Lucidity...")
		creds := grpcutil.ClientCreds{TokenFile: opts.Creds.TokenFile}
		if opts.LucidityAudience != "" {
			creds = grpcutil.ClientCreds{IDTokenAudience: opts.LucidityAudience}
		} else if opts.Creds.IDTokenAudience != "" {
			return nil, fmt.Errorf("--lucidity_audience must be set when using ID tokens")
		}
		conn, err := grpcutil.Dial(ctx, opts.Lucidity, true, "", creds, "worker") // CA is currently not configurable.
		if err != nil {
			return nil, fmt.Errorf("Failed to dial Lucidity server: %s", err)
		}
		w.lucidity = lpb.NewLucidityClient(conn)
		go w.sendReports(ctx)
	}
	for name, cost := range opts.Costs {
		w.costs[name] = &bbru.MonetaryResourceUsage_Expense{Currency: cost.Denomination, Cost: cost.Amount}
	}

	// Vector metrics need initialising explicitly with labels. See https://github.com/prometheus/client_golang/blob/main/prometheus/examples_test.go#L51-L73
	currentBuilds.WithLabelValues(w.instanceName).Add(0)
	blobNotFoundErrors.WithLabelValues(w.version).Add(0)

	log.Notice("%s initialised with settings: CAS: %s cache dir: %s max cache size: %d sandbox: %s alt sandbox: %s", opts.Name, opts.Storage, opts.CacheDir, opts.MaxCacheSize, w.sandbox, w.altSandbox)
	return w, nil
}

type worker struct {
	requests        common.Subscription
	responses       *pubsub.Topic
	currentMsg      *pubsub.Message
	ackExtension    time.Duration
	ackExtensionSub string
	client          elan.Client
	rclient         *client.Client
	lucidity        lpb.LucidityClient
	lucidChan       chan *lpb.Worker
	cache           *ristretto.Cache
	instanceName    string
	dir, rootDir    string
	home            string
	name            string
	version         string
	browserURL      string
	promGatewayURL  string
	sandbox         string
	altSandbox      string
	clean           bool
	disabled        bool
	fileCache       *cache
	startTime       time.Time
	diskSpace       int64
	memoryThreshold float64
	warnMemory      int64   // See Opts.WarnMemory
	warnCPU         float64 // See Opts.WarnCPU
	costs           map[string]*bbru.MonetaryResourceUsage_Expense
	metricTicker    *time.Ticker

	// These properties are per-action and reset each time.
	actionDigest    *pb.Digest
	action          *actionInfo // Describes the action being run, nil between actions
	metadata        *pb.ExecutedActionMetadata
	downloadedBytes int64
	cachedBytes     int64
	taskStartTime   time.Time
	metadataFetch   time.Duration
	dirCreation     time.Duration
	fileDownload    time.Duration
	lastURL         string // This is reset somewhat lazily.
	stdout, stderr  bytes.Buffer
	memSample       *cgroupMemSample // nil if the cgroup couldn't be sampled

	// For limiting parallelism during download / write actions
	limiter, iolimiter chan struct{}
}

// ShutdownQueues shuts down the internal topic & subscription when done.
func (w *worker) ShutdownQueues(ctx context.Context) {
	log.Notice("Shutting down queues")
	// context.WithoutCancel is defensive to ensure the graceful shutdown can be completed even if
	// the parent context is cancelled.
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 30*time.Second)
	defer cancel()
	if err := w.responses.Shutdown(ctx); err != nil {
		log.Warning("Failed to shut down topic: %s", err)
	}
	if err := w.requests.Shutdown(ctx); err != nil {
		log.Warning("Failed to shut down subscription: %s", err)
	}
}

// RunTask runs a single task.
// Note that it only returns errors for reasons this service controls (i.e. queue comms),
// failures at actually running the task are communicated back on the responses queue.
func (w *worker) RunTask(ctx context.Context) (*pb.ExecuteResponse, error) {
	msg, err := w.receiveTask(ctx)
	if err != nil {
		log.Error("Error receiving message: %s", err)
		return nil, err
	}
	// A shutdown signal only stops us receiving new tasks; an in-progress one runs to completion.
	// Make sure the context we're using doesn't get cancelled while we're still working.
	ctx = context.WithoutCancel(ctx)
	w.currentMsg = msg
	w.downloadedBytes = 0
	w.cachedBytes = 0
	response := w.runTask(ctx, msg)
	if err = w.update(ctx, pb.ExecutionStage_COMPLETED, response); err != nil {
		msg.Nack()
		nackedMessages.Inc()
	} else {
		msg.Ack()
	}
	w.currentMsg = nil
	w.actionDigest = nil
	w.action = nil
	return response, err
}

// receiveTask receives a task off the queue.
func (w *worker) receiveTask(ctx context.Context) (*pubsub.Message, error) {
	log.Debug("Waiting for next task...")
	for {
		msg, err := w.receiveOne(ctx)
		if err == context.DeadlineExceeded {
			log.Debug("Task receive timed out, retrying...")
			w.waitForFreeResources()
			w.waitForLiveConnection(ctx)
			w.waitIfDisabled()
			continue
		}
		return msg, err
	}
}

func (w *worker) receiveOne(ctx context.Context) (*pubsub.Message, error) {
	ctx, cancel := context.WithTimeout(ctx, 5*time.Minute)
	defer cancel()
	return w.requests.Receive(ctx)
}

// runTask does the actual running of a task.
func (w *worker) runTask(ctx context.Context, msg *pubsub.Message) *pb.ExecuteResponse {
	if w.ackExtension > 0 {
		ctx, cancel := context.WithCancel(ctx)
		defer cancel()
		go w.extendAckDeadline(ctx, msg)
	}
	req := &pb.ExecuteRequest{}
	if err := proto.Unmarshal(msg.Body, req); err != nil {
		log.Error("Badly serialised request: %s")
		return &pb.ExecuteResponse{
			Result: &pb.ActionResult{},
			Status: status(err, codes.FailedPrecondition, "Badly serialised request: %s", err),
		}
	}
	return w.runTaskRequest(ctx, req)
}

// runTaskRequest runs a task from a proto request
func (w *worker) runTaskRequest(ctx context.Context, req *pb.ExecuteRequest) *pb.ExecuteResponse {
	totalBuilds.Inc()
	currentBuilds.WithLabelValues(w.instanceName).Inc()
	defer currentBuilds.WithLabelValues(w.instanceName).Dec()
	w.metadata = &pb.ExecutedActionMetadata{
		Worker:               w.name,
		WorkerStartTimestamp: ptypes.TimestampNow(),
	}
	w.taskStartTime = time.Now()
	w.actionDigest = req.ActionDigest
	logr.WithFields(logrus.Fields{
		"hash": w.actionDigest.Hash,
	}).Debug("Received task for action digest")
	w.lastURL = w.actionURL()

	action, command, status := w.fetchRequestBlobs(ctx, req)
	if status != nil {
		log.Error("Bad request: %s", status)
		return &pb.ExecuteResponse{
			Result: &pb.ActionResult{},
			Status: status,
		}
	}
	w.action = newActionInfo(action, command)
	if status := w.prepareDir(ctx, action, command); status != nil {
		logr.WithFields(logrus.Fields{
			"hash":   w.actionDigest.Hash,
			"status": status,
		}).Warn("Failed to prepare directory for action digest")
		ar := &pb.ActionResult{
			ExitCode:          255, // Not really but shouldn't look like it was successful
			ExecutionMetadata: w.metadata,
		}
		status.Message += w.writeUncachedResult(ctx, ar, status.Message)
		return &pb.ExecuteResponse{
			Result: ar,
			Status: status,
		}
	}
	return w.execute(ctx, req, action, command)
}

// forceShutdown sends any shutdown reports and calls log.Fatal() to shut down the worker
func (w *worker) forceShutdown(shutdownMsg string) {
	w.Report(false, false, false, "%s", shutdownMsg)
	log.Debug("Force shutting down worker")
	if w.currentMsg != nil {
		if w.actionDigest != nil {
			logr.WithFields(logrus.Fields{
				"hash": w.actionDigest.Hash,
			}).Debug("Nacking action")
		} else {
			log.Error("Nacking action but action digest is nil")
		}
		w.currentMsg.Nack()
		nackedMessages.Inc()
	}
	log.Fatal(shutdownMsg)
}

// extendAckDeadline continuously extends the ack deadline of a message until the
// supplied context expires.
func (w *worker) extendAckDeadline(ctx context.Context, msg *pubsub.Message) {
	var rm *pspb.ReceivedMessage
	if !msg.As(&rm) {
		log.Warning("Failed to convert message to a *ReceivedMessage, cannot extend ack deadline")
		return
	}
	ackID := rm.AckId
	var client *psraw.SubscriberClient
	if !w.requests.As(&client) {
		log.Warning("Failed to convert subscription to a *SubscriberClient, cannot extend ack deadline")
		return
	}
	w.extendAckDeadlineOnce(ctx, client, ackID)
	t := time.NewTicker(w.ackExtension / 2) // Extend twice as frequently as the deadline expiry
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			w.extendAckDeadlineOnce(ctx, client, ackID)
		}
	}
}

// extendAckDeadlineOnce extends the message's ack deadline one time.
func (w *worker) extendAckDeadlineOnce(ctx context.Context, client *psraw.SubscriberClient, ackID string) {
	ctx, cancel := context.WithTimeout(ctx, 20*time.Second)
	defer cancel()
	if err := client.ModifyAckDeadline(ctx, &pspb.ModifyAckDeadlineRequest{
		Subscription:       w.ackExtensionSub,
		AckIds:             []string{ackID},
		AckDeadlineSeconds: int32(w.ackExtension.Seconds()),
	}); err != nil {
		logr.WithFields(logrus.Fields{
			"hash": w.actionDigest.Hash,
		}).WithError(err).Warn("Failed to extend ack deadline")
	}
}

// fetchRequestBlobs fetches and unmarshals the action and command for an execution request.
func (w *worker) fetchRequestBlobs(ctx context.Context, req *pb.ExecuteRequest) (*pb.Action, *pb.Command, *rpcstatus.Status) {
	action := &pb.Action{}
	command := &pb.Command{}
	if err := w.readBlobToProto(ctx, req.ActionDigest, action); err != nil {
		return nil, nil, status(err, codes.FailedPrecondition, "Invalid action digest %s/%d: %s", req.ActionDigest.Hash, req.ActionDigest.SizeBytes, err)
	} else if err := w.readBlobToProto(ctx, action.CommandDigest, command); err != nil {
		return nil, nil, status(err, codes.FailedPrecondition, "Invalid command digest %s/%d: %s", action.CommandDigest.Hash, action.CommandDigest.SizeBytes, err)
	} else if err := common.CheckOutputPaths(command); err != nil {
		return nil, nil, status(err, codes.InvalidArgument, "Invalid command outputs: %s", err)
	}
	return action, command, nil
}

// prepareDir prepares the directory for executing this request.
func (w *worker) prepareDir(ctx context.Context, action *pb.Action, command *pb.Command) *rpcstatus.Status {
	if status := w.prepareDirWithPacks(ctx, action, command, true); status != nil {
		logr.WithFields(logrus.Fields{
			"hash":   w.actionDigest.Hash,
			"status": status,
		}).Warn("Failed to prepare directory with packs, falling back to without")
		return w.prepareDirWithPacks(ctx, action, command, false)
	}
	return nil
}

// prepareDirWithPacks is like prepareDir but optionally uses pack files to optimise the download.
func (w *worker) prepareDirWithPacks(ctx context.Context, action *pb.Action, command *pb.Command, usePacks bool) *rpcstatus.Status {
	logr.WithFields(logrus.Fields{
		"hash": w.actionDigest.Hash,
	}).Info("Preparing directory")
	defer func() {
		w.metadata.InputFetchCompletedTimestamp = toTimestamp(time.Now())
	}()
	w.update(ctx, pb.ExecutionStage_EXECUTING, nil)
	if err := w.createTempDir(); err != nil {
		return status(err, codes.Internal, "Failed to create temp dir: %s", err)
	}
	start := time.Now()
	w.metadata.InputFetchStartTimestamp = toTimestamp(start)
	if err := w.downloadDirectory(ctx, action.InputRootDigest, usePacks); err != nil {
		if grpcstatus.Code(err) == codes.NotFound {
			blobNotFoundErrors.WithLabelValues(w.version).Inc()
		}
		return status(err, codes.Unknown, "Failed to download input root: %s", err)
	}
	// We are required to create directories for all the outputs.
	if !containsEnvVar(command, "_CREATE_OUTPUT_DIRS", "false") {
		for _, out := range command.OutputPaths {
			if dir := path.Dir(out); out != "" && out != "." {
				if err := os.MkdirAll(path.Join(w.dir, dir), os.ModeDir|0755); err != nil {
					return status(err, codes.Internal, "Failed to create directory: %s", err)
				}
			}
		}
	}
	fetchDurations.Observe(time.Since(start).Seconds())
	if total := w.cachedBytes + w.downloadedBytes; total > 0 {
		percentage := float64(w.downloadedBytes) * 100.0 / float64(total)
		logr.WithFields(logrus.Fields{
			"hash":       w.actionDigest.Hash,
			"bytes":      humanize.Bytes(uint64(w.downloadedBytes)),
			"total":      humanize.Bytes(uint64(total)),
			"percentage": fmt.Sprintf("%0.1f%%", percentage),
		}).Debug("Prepared directory")
	} else {
		logr.WithFields(logrus.Fields{
			"hash": w.actionDigest.Hash,
		}).Debug("Prepared directory")
	}
	log.Debug("Metadata fetch: %s, dir creation: %s, file download: %s", w.metadataFetch, w.dirCreation, w.fileDownload)
	return nil
}

// createTempDir creates the temporary workdir.
func (w *worker) createTempDir() error {
	dir := path.Join(w.rootDir, "mettle_"+w.actionDigest.Hash[:10])
	err := os.Mkdir(dir, os.ModeDir|0755)
	if err == nil {
		w.dir = dir
		return nil
	} else if os.IsExist(err) {
		// Attempt to remove and try again
		if err := os.RemoveAll(dir); err == nil {
			if err := os.Mkdir(dir, os.ModeDir|0755); err == nil {
				w.dir = dir
				return nil
			}
		}
	}
	log.Warning("Failed to create work dir: %s. Falling back to temp dir", err)
	dir, err = os.MkdirTemp(w.rootDir, "mettle_")
	w.dir = dir
	return err
}

// execute runs the actual commands once the inputs are prepared.
func (w *worker) execute(ctx context.Context, req *pb.ExecuteRequest, action *pb.Action, command *pb.Command) *pb.ExecuteResponse {
	if w.clean {
		defer func() {
			if err := os.RemoveAll(w.dir); err != nil {
				log.Error("Failed to clean workdir: %s", err)
			}
		}()
	}
	unstampedDigest := unstampedActionDigest(action, command)
	command.Arguments = w.addSandbox(command)
	start := time.Now()
	w.metadata.ExecutionStartTimestamp = toTimestamp(start)
	duration, _ := ptypes.Duration(action.Timeout)
	cmdCtx, cancel := context.WithTimeout(ctx, duration)
	defer cancel()

	logr.WithFields(logrus.Fields{
		"hash":    w.actionDigest.Hash,
		"stage":   "exec_action",
		"timeout": duration.String(),
		"argv0":   command.Arguments[0],
		"argc":    len(command.Arguments),
	}).Debug("Executing action - started")

	logr.WithFields(logrus.Fields{
		"hash":          w.actionDigest.Hash,
		"sandbox":       w.sandbox,
		"altSandbox":    w.altSandbox,
		"shouldSandbox": w.shouldSandbox(command),
		"argv0":         command.Arguments[0],
	}).Debug("Sandbox selection")

	cmd := exec.CommandContext(cmdCtx, commandPath(command), command.Arguments[1:]...)
	// Setting Pdeathsig should ideally make subprocesses get kill signals if we die.

	if cmd.SysProcAttr = sysProcAttr(); cmd.SysProcAttr == nil {
		cmd.SysProcAttr = &syscall.SysProcAttr{}
	}
	cmd.SysProcAttr.Setpgid = true

	cmd.Dir = path.Join(w.dir, command.WorkingDirectory)
	cmd.Env = make([]string, len(command.EnvironmentVariables))
	for i, v := range command.EnvironmentVariables {
		// This is a crappy little hack; tool paths that are made relative don't always work
		// (notably for "go build" which needs an absolute path for -toolexec). For now, we
		// fix up here, but ideally we shouldn't need to know the detail of this.
		if strings.HasPrefix(v.Name, "TOOL") && !path.IsAbs(v.Value) && strings.ContainsRune(v.Value, '/') {
			v.Value = w.sandboxDir(v.Value)
		} else if v.Name == "PATH" {
			v.Value = strings.ReplaceAll(v.Value, "~", w.home)
		} else if v.Name == "TEST" {
			v.Value = w.sandboxDir(v.Value)
		}
		cmd.Env[i] = v.Name + "=" + v.Value
	}

	err := w.runCommand(cmdCtx, cmd, duration)

	execEnd := time.Now()
	w.metadata.VirtualExecutionDuration = durationpb.New(duration)
	w.metadata.ExecutionCompletedTimestamp = toTimestamp(execEnd)
	w.metadata.OutputUploadStartTimestamp = w.metadata.ExecutionCompletedTimestamp
	execDuration := execEnd.Sub(start).Seconds()
	executeDurations.Observe(execDuration)

	logr.WithFields(logrus.Fields{
		"hash":  w.actionDigest.Hash,
		"stage": "exec_action",
		"took":  execDuration,
		"err":   fmt.Sprintf("%v", err),
	}).Debug("Executing action - completed")

	ar := &pb.ActionResult{
		ExitCode:          int32(cmd.ProcessState.ExitCode()),
		ExecutionMetadata: w.metadata,
	}

	stdoutDigest, uploadErr := w.client.WriteBlob(ctx, w.stdout.Bytes())
	if uploadErr != nil {
		logr.WithFields(logrus.Fields{
			"hash": w.actionDigest.Hash,
		}).WithError(uploadErr).Error("Failed to upload stdout")
		return &pb.ExecuteResponse{
			Status: status(uploadErr, codes.Internal, "Failed to upload stdout: %s", uploadErr),
			Result: ar,
		}
	}
	ar.StdoutDigest = stdoutDigest

	stderrDigest, uploadErr := w.client.WriteBlob(ctx, w.stderr.Bytes())
	if uploadErr != nil {
		logr.WithFields(logrus.Fields{
			"hash": w.actionDigest.Hash,
		}).WithError(uploadErr).Error("Failed to upload stderr")
		return &pb.ExecuteResponse{
			Status: status(uploadErr, codes.Internal, "Failed to upload stderr: %s", uploadErr),
			Result: ar,
		}
	}
	ar.StderrDigest = stderrDigest

	logr.WithFields(logrus.Fields{
		"hash": w.actionDigest.Hash,
	}).Info("Uploading outputs")
	w.observeSysUsage(cmd, execDuration)
	w.observeCgroupMemory()
	if err != nil {
		log.Debug("Execution failed.\nStdout: %s\nStderr: %s", w.stdout.String(), w.stderr.String())
		msg := "Execution failed for " + w.actionDigest.Hash + ": " + err.Error()
		msg += w.writeUncachedResult(ctx, ar, msg)
		// Attempt to collect outputs. They may exist and contain useful information such as a test.results file
		_ = w.collectOutputs(ctx, ar, command)
		// Still counts as OK on a status code.
		status := &rpcstatus.Status{Code: int32(codes.OK)}
		if err == ErrTimeout {
			// For timeouts, the execution did not complete, so we should return this status as the docs suggest.
			status.Code = int32(codes.DeadlineExceeded)
			status.Message = ErrTimeout.Error()
		}
		return &pb.ExecuteResponse{
			Status:  status,
			Result:  ar,
			Message: msg,
		}
	}
	if err := w.collectOutputs(ctx, ar, command); err != nil {
		collectOutputErrors.Inc()
		logr.WithFields(logrus.Fields{
			"hash": w.actionDigest.Hash,
		}).WithError(err).Error("Failed to collect outputs")
		return &pb.ExecuteResponse{
			Status: status(err, codes.Internal, "Failed to collect outputs: %s", err),
			Result: ar,
		}
	}
	end := time.Now()
	w.metadata.OutputUploadCompletedTimestamp = toTimestamp(end)
	uploadDurations.Observe(end.Sub(execEnd).Seconds())
	logr.WithFields(logrus.Fields{
		"hash": w.actionDigest.Hash,
	}).Debug("Uploaded outputs")
	w.metadata.WorkerCompletedTimestamp = toTimestamp(time.Now())
	w.observeCosts()

	// If the result was missing some output paths, we should still return it however avoid caching the result
	if !containsAllOutputPaths(command, ar) {
		logr.WithFields(logrus.Fields{
			"hash": w.actionDigest.Hash,
		}).Warn("Result missing some outputs")
		msg := "result was missing some outputs"
		w.writeUncachedResult(ctx, ar, msg)
		return &pb.ExecuteResponse{
			Status:  &rpcstatus.Status{Code: int32(codes.OK)}, // Still counts as OK on a status code.
			Result:  ar,
			Message: msg,
		}
	}

	ar, err = w.client.UpdateActionResult(ctx, &pb.UpdateActionResultRequest{
		InstanceName: w.instanceName,
		ActionDigest: w.actionDigest,
		ActionResult: ar,
		ResultsCachePolicy: &pb.ResultsCachePolicy{
			Priority: resultsCachePriority(req.SkipCacheLookup),
		},
	})
	if err != nil {
		logr.WithFields(logrus.Fields{
			"hash": w.actionDigest.Hash,
		}).WithError(err).Error("Failed to upload action result")
		return &pb.ExecuteResponse{
			Status: status(err, codes.Internal, "Failed to upload action result: %s", err),
			Result: ar,
		}
	}
	logr.WithFields(logrus.Fields{
		"hash": w.actionDigest.Hash,
	}).Debug("Uploaded action result")

	// If the action was stamped, we upload it under the unstamped digest as well.
	// This is a behaviour from Please that we currently need to retain, and generally workers will be the
	// only thing able to write to the AC so it must happen here (unless we manage to completely drop this feature).
	if unstampedDigest != nil {
		if _, err := w.client.UpdateActionResult(ctx, &pb.UpdateActionResultRequest{
			InstanceName: w.instanceName,
			ActionDigest: unstampedDigest,
			ActionResult: ar,
			ResultsCachePolicy: &pb.ResultsCachePolicy{
				Priority: resultsCachePriority(req.SkipCacheLookup),
			},
		}); err != nil {
			logr.WithFields(logrus.Fields{
				"hash":         unstampedDigest.Hash,
				"stamped_hash": w.actionDigest.Hash,
			}).WithError(err).Error("Failed to upload unstamped action result")
			// This is not fatal, we have uploaded the real action result.
		} else {
			logr.WithFields(logrus.Fields{
				"hash":         unstampedDigest.Hash,
				"stamped_hash": w.actionDigest.Hash,
			}).Debug("Uploaded unstamped action result")
		}
	}

	return &pb.ExecuteResponse{
		Status: &rpcstatus.Status{Code: int32(codes.OK)},
		Result: ar,
	}
}

func containsAllOutputPaths(cmd *pb.Command, ar *pb.ActionResult) bool {
	paths := make(map[string]bool, len(ar.OutputDirectories)+len(ar.OutputFiles)+len(ar.OutputSymlinks)+len(ar.OutputDirectorySymlinks)+len(ar.OutputFileSymlinks))

	// Build up the list of outputs that were generated
	for _, o := range ar.OutputFiles {
		paths[o.Path] = true
	}

	for _, o := range ar.OutputDirectories {
		paths[o.Path] = true
	}

	for _, o := range ar.OutputSymlinks {
		paths[o.Path] = true
	}

	for _, o := range ar.OutputDirectorySymlinks {
		paths[o.Path] = true
	}

	for _, o := range ar.OutputFileSymlinks {
		paths[o.Path] = true
	}

	// Check that we generated all the required outputs
	for _, p := range cmd.OutputPaths {
		if !paths[p] {
			log.Warningf("Action result doesn't contain output path %s. Action result object: %#v\n", p, ar)
			return false
		}
	}

	return true
}

// runCommand runs a command with a timeout, terminating it in a sensible manner
func (w *worker) runCommand(ctx context.Context, cmd *exec.Cmd, timeout time.Duration) error {
	w.stdout.Reset()
	w.stderr.Reset()
	w.memSample = nil

	cmd.Stdout = &w.stdout
	cmd.Stderr = &w.stderr
	gracePeriod := 5 * time.Second
	cmd.WaitDelay = gracePeriod

	cmd.Cancel = func() error {
		if cmd.Process == nil || cmd.Process.Pid <= 0 {
			return nil
		}

		// send SIGTERM to the entire group (-PID) created by Setpgid
		err := syscall.Kill(-cmd.Process.Pid, syscall.SIGTERM)

		// If the group doesn't exist yet or already gone, ignore the error
		if errors.Is(err, syscall.ESRCH) {
			return nil
		}
		return err
	}

	sampler := newCgroupSampler(memoryCgroupDir())
	if err := cmd.Start(); err != nil {
		return err
	}
	stopSampling := sampler.start()

	err := cmd.Wait()
	w.memSample = stopSampling()

	if errors.Is(ctx.Err(), context.DeadlineExceeded) {
		actionTimeout.Inc()

		forceKilled := false
		if ps := cmd.ProcessState; ps != nil {
			if status, ok := ps.Sys().(syscall.WaitStatus); ok {
				if status.Signaled() && (status.Signal() == syscall.SIGTERM || status.Signal() == syscall.SIGKILL) {
					forceKilled = true
				}
			}
		}

		msg := "Terminating process due to timeout"
		if forceKilled {
			msg += "; grace period expired; process killed (SIGKILL)"
		}
		logr.WithFields(logrus.Fields{
			"hash":        w.actionDigest.Hash,
			"timeout":     timeout.String(),
			"gracePeriod": gracePeriod.String(),
			"forceKilled": forceKilled,
		}).Warn(msg)

		// log last line
		lastLine := func(s string) string {
			s = strings.TrimRight(s, "\n")
			if s == "" {
				return ""
			}
			if i := strings.LastIndexByte(s, '\n'); i >= 0 {
				return s[i+1:]
			}
			return s
		}
		stdoutStr := w.stdout.String()
		stderrStr := w.stderr.String()
		logr.WithFields(logrus.Fields{
			"hash":         w.actionDigest.Hash,
			"stdout_bytes": len(stdoutStr),
			"stderr_bytes": len(stderrStr),
			"stdout_last":  lastLine(stdoutStr),
			"stderr_last":  lastLine(stderrStr),
		}).Debug("Output summary at timeout")

		return ErrTimeout
	}
	return err
}

// writeUncachedResult attempts to write an uncached action result proto.
// This is an extension for buildbarn-browser that lets it display results of a failed build.
// It returns a string that, on success, contains an appropriate message about it (they are
// communicated back in the human-readable part of the response).
func (w *worker) writeUncachedResult(ctx context.Context, ar *pb.ActionResult, msg string) string {
	// No point if we don't know where the browser is.
	if w.browserURL == "" {
		return ""
	}
	b, _ := proto.Marshal(&bbcas.UncachedActionResult{
		ActionDigest: w.actionDigest,
		ExecuteResponse: &pb.ExecuteResponse{
			Status: status(nil, codes.Unknown, "%s", msg),
			Result: ar,
		},
	})
	digest, err := w.client.WriteBlob(ctx, b)
	if err != nil {
		log.Warning("Failed to save uncached action result: %s", err)
		return ""
	}
	w.lastURL = fmt.Sprintf("%s/uncached_action_result/%s/%s/%d/", w.browserURL, w.instanceName, digest.Hash, digest.SizeBytes)
	return "\nFailed action details: " + w.lastURL + "\n      Original action: " + w.actionURL()
}

// actionURL returns a browser URL for the currently executed action, or the empty string if no browser is configured.
func (w *worker) actionURL() string {
	if w.browserURL == "" {
		return ""
	}
	return fmt.Sprintf("%s/action/%s/%s/%d/", w.browserURL, w.instanceName, w.actionDigest.Hash, w.actionDigest.SizeBytes)
}

// shouldSandbox returns true if we should sandbox execution of the given command.
// This is determined by it having a SANDBOX environment variable set to "true".
func (w *worker) shouldSandbox(command *pb.Command) bool {
	for _, e := range command.EnvironmentVariables {
		if e.Name == "SANDBOX" && e.Value == "true" {
			return true
		}
	}
	return false
}

// addSandbox adds the sandbox to the given command arguments.
func (w *worker) addSandbox(command *pb.Command) []string {
	if w.sandbox != "" && w.shouldSandbox(command) {
		return append([]string{w.sandbox}, command.Arguments...)
	} else if w.altSandbox != "" {
		return append([]string{w.altSandbox}, command.Arguments...)
	}
	return command.Arguments
}

// sandboxDir puts a path within either the sandbox directory or the worker's directory.
func (w *worker) sandboxDir(v string) string {
	if w.sandbox != "" && w.altSandbox != "" {
		return path.Join("/tmp/plz_sandbox", v)
	}
	return path.Join(w.dir, v)
}

// observeSysUsage observes some stats from a running process.
// It's split to a separate function to handle panics; the docs are a little unclear under what
// circumstances this might happen, but we've definitely seen it.
func (w *worker) observeSysUsage(cmd *exec.Cmd, execDuration float64) {
	defer func() {
		if r := recover(); r != nil {
			log.Warning("Failed to observe process sys usage: %s", r)
		}
	}()
	if cmd.ProcessState == nil {
		return
	}
	rusage := cmd.ProcessState.SysUsage().(*syscall.Rusage)
	peakMemory.Observe(w.peakMemoryMB(rusage))
	userSeconds, systemSeconds := timevalSeconds(rusage.Utime), timevalSeconds(rusage.Stime)
	cpuUsage.Observe((userSeconds + systemSeconds) / execDuration)
	w.warnIfCPUOverLimit(userSeconds, systemSeconds, execDuration)
	// Add this to the metadata.
	any, err := ptypes.MarshalAny(&bbru.POSIXResourceUsage{
		UserTime:                   toDuration(rusage.Utime),
		SystemTime:                 toDuration(rusage.Stime),
		MaximumResidentSetSize:     w.peakMemoryBytes(rusage),
		PageReclaims:               rusage.Minflt,
		PageFaults:                 rusage.Majflt,
		Swaps:                      rusage.Nswap,
		BlockInputOperations:       rusage.Inblock,
		BlockOutputOperations:      rusage.Oublock,
		MessagesSent:               rusage.Msgsnd,
		MessagesReceived:           rusage.Msgrcv,
		SignalsReceived:            rusage.Nsignals,
		VoluntaryContextSwitches:   rusage.Nvcsw,
		InvoluntaryContextSwitches: rusage.Nivcsw,
	})
	if err != nil {
		log.Warning("Failed to serialise resource usage: %s", err)
		return
	}
	w.metadata.AuxiliaryMetadata = append(w.metadata.AuxiliaryMetadata, any)
}

// observeCosts attaches any costs to the completed action.
func (w *worker) observeCosts() {
	if len(w.costs) == 0 {
		return
	}
	duration := time.Since(w.taskStartTime).Seconds()
	msg := &bbru.MonetaryResourceUsage{
		Expenses: make(map[string]*bbru.MonetaryResourceUsage_Expense, len(w.costs)),
	}
	for name, cost := range w.costs {
		msg.Expenses[name] = &bbru.MonetaryResourceUsage_Expense{
			Currency: cost.Currency,
			Cost:     cost.Cost * duration,
		}
	}
	any, err := ptypes.MarshalAny(msg)
	if err != nil {
		log.Warning("Failed to serialise costs: %s", err)
		return
	}
	w.metadata.AuxiliaryMetadata = append(w.metadata.AuxiliaryMetadata, any)
}

// timevalSeconds converts a Timeval to seconds.
func timevalSeconds(tv syscall.Timeval) float64 {
	sec, nsec := tv.Unix()
	return float64(sec) + float64(nsec)/1e9
}

func toDuration(tv syscall.Timeval) *bbru.Duration {
	return &bbru.Duration{
		Seconds: tv.Sec,
		Nanos:   int32(tv.Usec) * 1000,
	}
}

func (w *worker) markOutputsAsBinary(cmd *pb.Command) error {
	for _, o := range cmd.OutputPaths {
		filePath := filepath.Join(w.dir, o)
		info, err := os.Lstat(filePath)
		if err != nil {
			return err
		}

		if info.IsDir() {
			err := filepath.Walk(filePath, func(path string, info os.FileInfo, err error) error {
				if !info.Mode().IsRegular() || info.Mode() == 0555 {
					return nil
				}
				return os.Chmod(path, 0555)
			})
			if err != nil {
				return err
			}
		} else if err := os.Chmod(filePath, 0555); err != nil {
			return err
		}
	}
	return nil
}

// collectOutputs collects all the outputs of a command and adds them to the given ActionResult.
func (w *worker) collectOutputs(ctx context.Context, ar *pb.ActionResult, cmd *pb.Command) error {
	if containsEnvVar(cmd, "_BINARY", "true") {
		if err := w.markOutputsAsBinary(cmd); err != nil {
			return err
		}
	}

	m, ar2, err := w.rclient.ComputeOutputsToUpload(w.dir, ".", cmd.OutputPaths, filemetadata.NewNoopCache(), command.PreserveSymlink)
	if err != nil {
		return err
	}
	entries := make([]*uploadinfo.Entry, 0, len(m))
	compressors := make([]pb.Compressor_Value, 0, len(m))
	for _, e := range m {
		entries = append(entries, e)
		compressors = append(compressors, w.entryCompressor(e))
	}
	err = w.client.UploadIfMissing(ctx, entries, compressors)

	setRootDirectoryDigests(ar2.OutputDirectories, m)
	ar.OutputFiles = ar2.OutputFiles
	ar.OutputDirectories = ar2.OutputDirectories
	ar.OutputFileSymlinks = ar2.OutputFileSymlinks
	ar.OutputDirectorySymlinks = ar2.OutputDirectorySymlinks
	ar.OutputSymlinks = allOutputSymlinks(ar2)
	return err
}

// setRootDirectoryDigests populates root_directory_digest on each output directory (REAPI 2.8), which
// lets clients use an output directory without fetching its whole Tree.
// ComputeOutputsToUpload already uploads every Directory individually as well as the Tree, so we
// only need to find the root's digest. We use the root as it appears in the Tree, which includes the
// pack property if there is one.
// This is best-effort: if we can't work it out we leave it unset, and clients can still use the Tree.
func setRootDirectoryDigests(dirs []*pb.OutputDirectory, entries map[digest.Digest]*uploadinfo.Entry) {
	for _, dir := range dirs {
		entry, present := entries[digest.NewFromProtoUnvalidated(dir.TreeDigest)]
		if !present || !entry.IsBlob() {
			log.Warning("Can't find Tree for output directory %s, not setting its root directory digest", dir.Path)
			continue
		}
		tree := &pb.Tree{}
		if err := proto.Unmarshal(entry.Contents, tree); err != nil {
			log.Warning("Failed to decode Tree for output directory %s: %s", dir.Path, err)
			continue
		}
		rootDigest, err := digest.NewFromMessage(tree.Root)
		if err != nil {
			log.Warning("Failed to calculate root directory digest for output directory %s: %s", dir.Path, err)
			continue
		} else if _, present := entries[rootDigest]; !present {
			log.Warning("Root directory for output directory %s is not being uploaded, not setting its digest", dir.Path)
			continue
		}
		dir.RootDirectoryDigest = rootDigest.ToProto()
	}
}

// allOutputSymlinks returns all the output symlinks from an action result, preferring output_symlinks
// if it's populated and falling back to the deprecated per-type fields otherwise.
func allOutputSymlinks(ar *pb.ActionResult) []*pb.OutputSymlink {
	if len(ar.OutputSymlinks) > 0 {
		return ar.OutputSymlinks
	}
	return slices.Concat(ar.OutputFileSymlinks, ar.OutputDirectorySymlinks)
}

// update sends an update on the response channel
func (w *worker) update(ctx context.Context, stage pb.ExecutionStage_Value, response *pb.ExecuteResponse) error {
	w.Report(true, stage == pb.ExecutionStage_EXECUTING, true, "%s", stage)
	body := common.MarshalOperation(stage, w.actionDigest, response, w.metadata)
	ctx, cancel := context.WithTimeout(ctx, 1*time.Minute)
	defer cancel()
	return common.PublishWithOrderingKey(ctx, w.responses, body, w.actionDigest.Hash, w.name)
}

// periodicallyPushMetrics will push this worker's metrics to the gateway every 5 minutes.
func (w *worker) periodicallyPushMetrics() {
	if w.promGatewayURL != "" {
		// Set up the metrics
		pusher := push.New(w.promGatewayURL, w.name)
		for _, metric := range metrics {
			pusher = pusher.Collector(metric).Format(expfmt.FmtText)
		}
		// Push to the gateway every 5 minutes
		for range w.metricTicker.C {
			if err := pusher.Push(); err != nil {
				log.Warningf("Error pushing to Prometheus pushgateway: %s", err)
			}
		}
	}
}

// readBlobToProto reads an entire blob and deserialises it into a message.
func (w *worker) readBlobToProto(ctx context.Context, digest *pb.Digest, msg proto.Message) error {
	b, err := w.client.ReadBlob(ctx, digest)
	if err != nil {
		return err
	}
	return proto.Unmarshal(b, msg)
}

func status(err error, code codes.Code, msg string, args ...interface{}) *rpcstatus.Status {
	if c := grpcstatus.Code(err); c != codes.Unknown && c != codes.OK {
		code = c
	} else if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		code = codes.DeadlineExceeded
	}
	return &rpcstatus.Status{
		Code:    int32(code),
		Message: fmt.Sprintf(msg, args...),
	}
}

// toTimestamp converts the given time to a proto timestamp, ignoring errors
func toTimestamp(t time.Time) *timestamp.Timestamp {
	ts, _ := ptypes.TimestampProto(t)
	return ts
}

// containsEnvVar returns true if the given env var is set on this command.
func containsEnvVar(command *pb.Command, name, value string) bool {
	return getEnvVar(command, name) == value
}

// getEnvVar returns the value of an env var on the given command.
func getEnvVar(command *pb.Command, name string) string {
	for _, e := range command.EnvironmentVariables {
		if e.Name == name {
			return e.Value
		}
	}
	return ""
}

// mustAbs converts the given path to an absolute one, or dies in the attempt.
// If it's the empty string it is left as that.
func mustAbs(file string) string {
	if file == "" {
		return file
	}
	p, err := filepath.Abs(file)
	if err != nil {
		log.Fatalf("Failed to make %s absolute: %s", file, err)
	}
	return p
}

// resultsCachePriority returns the priority of an action cache update based on the SkipCacheLookup flag.
// If that flag is true it's deemed 'urgent' which will allow overwriting whatever is there.
func resultsCachePriority(skipCacheLookup bool) int32 {
	if skipCacheLookup {
		return -1
	}
	return 0
}

// commandPath returns the path that should be used for this command.
// Per the spec, if it contains a path separator we don't alter it; if not we look it up,
// honouring the given env var if present.
func commandPath(command *pb.Command) string {
	arg := command.Arguments[0]
	if strings.ContainsRune(arg, filepath.Separator) {
		return arg
	}
	for _, env := range command.EnvironmentVariables {
		if env.Name == "PATH" {
			for _, p := range filepath.SplitList(env.Value) {
				result := filepath.Join(p, arg)
				if _, err := os.Stat(result); err == nil {
					return result
				}
			}
		}
	}
	path, err := exec.LookPath(arg)
	if err != nil {
		log.Error("Failed to look up path: %s", err)
		return arg // Let exec deal with this later
	}
	return path
}

// unstampedActionDigest returns the unstamped digest for an action, if it is stamped, otherwise nil.
func unstampedActionDigest(action *pb.Action, command *pb.Command) *pb.Digest {
	if !slices.ContainsFunc(command.EnvironmentVariables, func(env *pb.Command_EnvironmentVariable) bool {
		return env.Name == "STAMP"
	}) {
		return nil
	}
	// Don't modify the originals
	action = proto.Clone(action).(*pb.Action)
	command = proto.Clone(command).(*pb.Command)
	command.EnvironmentVariables = slices.DeleteFunc(command.EnvironmentVariables, func(env *pb.Command_EnvironmentVariable) bool {
		switch env.Name {
		case "STAMP", "STAMP_FILE", "SCM_REVISION", "SCM_DESCRIBE", "SCM_COMMIT_DATE":
			return true
		default:
			return false
		}
	})
	commandDigest, _ := digest.NewFromMessage(command)
	action.CommandDigest = commandDigest.ToProto()
	actionDigest, _ := digest.NewFromMessage(action)
	return actionDigest.ToProto()
}
