package worker

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/bazelbuild/remote-apis-sdks/go/pkg/digest"
	"github.com/bazelbuild/remote-apis-sdks/go/pkg/uploadinfo"
	pb "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/durationpb"

	elan "github.com/please-build/mettle/elan/rpc"
	"github.com/please-build/mettle/rexclient"
)

func TestUnstampedActionDigest(t *testing.T) {
	t.Run("matches the equivalent unstamped action", func(t *testing.T) {
		unstamped, _ := stampTestAction(t, false)
		action, command := stampTestAction(t, true)
		assertProtoEqual(t, mustDigest(t, unstamped), unstampedActionDigest(action, command))
	})

	t.Run("does not modify its arguments", func(t *testing.T) {
		action, command := stampTestAction(t, true)
		originalAction, originalCommand := proto.Clone(action), proto.Clone(command)
		unstampedActionDigest(action, command)
		assertProtoEqual(t, originalAction, action)
		assertProtoEqual(t, originalCommand, command)
	})

	t.Run("nil if not stamped", func(t *testing.T) {
		action, command := stampTestAction(t, false)
		assert.Nil(t, unstampedActionDigest(action, command))
	})

	t.Run("invariant to stamp variables", func(t *testing.T) {
		action, command := stampTestAction(t, true)
		expected := unstampedActionDigest(action, command)
		action, command = stampTestActionWith(t, true, func(env map[string]string) {
			env["SCM_COMMIT_DATE"] = "20261221"
			env["SCM_DESCRIBE"] = "v11.24.0"
			env["SCM_REVISION"] = "0bd2b4bba7ad4d3d5a2c1e0e5ee4b1c4e3b8f6a2"
		})
		assertProtoEqual(t, expected, unstampedActionDigest(action, command))
	})

	t.Run("changes with other variables", func(t *testing.T) {
		action, command := stampTestAction(t, true)
		original := unstampedActionDigest(action, command)
		action, command = stampTestActionWith(t, true, func(env map[string]string) {
			env["RULE_HASH"] = "b3RoZXI"
			env["STAMP"] = "b3RoZXI"
		})
		assert.False(t, proto.Equal(original, unstampedActionDigest(action, command)))
	})
}

func TestExecuteStoresUnstampedResult(t *testing.T) {
	unstamped, _ := stampTestAction(t, false)
	unstampedDigest := mustDigest(t, unstamped)

	t.Run("stamped", func(t *testing.T) {
		client := &fakeClient{}
		stampedDigest, resp := executeStampTest(t, client, true)
		require.Len(t, client.updates, 2)
		assertProtoEqual(t, stampedDigest, client.updates[0].ActionDigest)
		assertProtoEqual(t, unstampedDigest, client.updates[1].ActionDigest)
		assertProtoEqual(t, client.updates[0].ActionResult, client.updates[1].ActionResult)
		assertStampedOutput(t, resp)
	})

	t.Run("not stamped", func(t *testing.T) {
		client := &fakeClient{}
		executeStampTest(t, client, false)
		require.Len(t, client.updates, 1)
		assertProtoEqual(t, unstampedDigest, client.updates[0].ActionDigest)
	})

	t.Run("failure is not fatal", func(t *testing.T) {
		client := &fakeClient{onUpdate: func(req *pb.UpdateActionResultRequest) (*pb.ActionResult, error) {
			if proto.Equal(req.ActionDigest, unstampedDigest) {
				return nil, errors.New("action cache is down")
			}
			return req.ActionResult, nil
		}}
		_, resp := executeStampTest(t, client, true)
		require.Len(t, client.updates, 2)
		assertStampedOutput(t, resp)
	})

	t.Run("existing unstamped result is not returned", func(t *testing.T) {
		client := &fakeClient{onUpdate: func(req *pb.UpdateActionResultRequest) (*pb.ActionResult, error) {
			if proto.Equal(req.ActionDigest, unstampedDigest) {
				return &pb.ActionResult{StdoutRaw: []byte("from another revision")}, nil
			}
			return req.ActionResult, nil
		}}
		_, resp := executeStampTest(t, client, true)
		require.Len(t, client.updates, 2)
		assertStampedOutput(t, resp)
	})
}

const stampTestRevision = "e791e6ac0f4c2373459a3c20f33a0c230c7bdc1a"

// stampTestAction returns an action & command resembling what Please sends, which writes its SCM revision to a file.
// The stamped and unstamped versions differ only in the variables that Please adds for stamped targets.
func stampTestAction(t *testing.T, stamped bool) (*pb.Action, *pb.Command) {
	t.Helper()
	return stampTestActionWith(t, stamped, func(map[string]string) {})
}

// stampTestActionWith is like stampTestAction but allows modifying the environment variables.
func stampTestActionWith(t *testing.T, stamped bool, modify func(env map[string]string)) (*pb.Action, *pb.Command) {
	t.Helper()
	env := map[string]string{
		"OUT":       "out.txt",
		"PATH":      "~/bin:/usr/local/bin:/usr/bin:/bin",
		"RULE_HASH": "c3RhbXA",
		"TOOL":      "./tools/tool",
	}
	if stamped {
		env["SCM_COMMIT_DATE"] = "20261220"
		env["SCM_DESCRIBE"] = "v11.23.0"
		env["SCM_REVISION"] = stampTestRevision
		env["STAMP"] = "c3RhbXA"
		env["STAMP_FILE"] = ".stamp_test"
	}
	modify(env)
	command := &pb.Command{
		Arguments:   []string{"/bin/sh", "-c", `printf "%s" "$SCM_REVISION" > "$OUT"`},
		OutputPaths: []string{"out.txt"},
	}
	for name, value := range env {
		command.EnvironmentVariables = append(command.EnvironmentVariables, &pb.Command_EnvironmentVariable{
			Name:  name,
			Value: value,
		})
	}
	slices.SortFunc(command.EnvironmentVariables, func(a, b *pb.Command_EnvironmentVariable) int {
		return strings.Compare(a.Name, b.Name)
	})
	return &pb.Action{
		CommandDigest:   mustDigest(t, command),
		InputRootDigest: digest.Empty.ToProto(),
		Timeout:         durationpb.New(time.Minute),
	}, command
}

// executeStampTest executes a test action, returning its digest and the response.
func executeStampTest(t *testing.T, client *fakeClient, stamped bool) (*pb.Digest, *pb.ExecuteResponse) {
	t.Helper()
	action, command := stampTestAction(t, stamped)
	dg := mustDigest(t, action)
	w := &worker{
		client:       client,
		rclient:      rexclient.Uninitialised(),
		dir:          t.TempDir(),
		home:         "/home/worker",
		altSandbox:   "/usr/bin/env", // Runs the command as-is, but still alters the arguments like a real sandbox.
		actionDigest: dg,
		action:       newActionInfo(action, command),
		metadata:     &pb.ExecutedActionMetadata{},
	}
	resp := w.execute(context.Background(), &pb.ExecuteRequest{ActionDigest: dg}, action, command)
	require.EqualValues(t, 0, resp.Status.Code, "%s", resp.Status.Message)
	return dg, resp
}

// assertStampedOutput asserts that a response has the output of the stamped test action.
func assertStampedOutput(t *testing.T, resp *pb.ExecuteResponse) {
	t.Helper()
	require.NotNil(t, resp.Result)
	require.Len(t, resp.Result.OutputFiles, 1)
	assertProtoEqual(t, digest.NewFromBlob([]byte(stampTestRevision)).ToProto(), resp.Result.OutputFiles[0].Digest)
}

func assertProtoEqual(t *testing.T, expected, actual proto.Message) {
	t.Helper()
	assert.True(t, proto.Equal(expected, actual), "expected: %s\nactual:   %s", expected, actual)
}

func mustDigest(t *testing.T, msg proto.Message) *pb.Digest {
	t.Helper()
	dg, err := digest.NewFromMessage(msg)
	require.NoError(t, err)
	return dg.ToProto()
}

// fakeClient is a storage client that records action result updates and discards blobs.
type fakeClient struct {
	elan.Client
	updates  []*pb.UpdateActionResultRequest
	onUpdate func(*pb.UpdateActionResultRequest) (*pb.ActionResult, error)
}

func (c *fakeClient) WriteBlob(_ context.Context, b []byte) (*pb.Digest, error) {
	return digest.NewFromBlob(b).ToProto(), nil
}

func (c *fakeClient) UploadIfMissing(context.Context, []*uploadinfo.Entry, []pb.Compressor_Value) error {
	return nil
}

func (c *fakeClient) UpdateActionResult(_ context.Context, req *pb.UpdateActionResultRequest) (*pb.ActionResult, error) {
	c.updates = append(c.updates, req)
	if c.onUpdate != nil {
		return c.onUpdate(req)
	}
	return req.ActionResult, nil
}
