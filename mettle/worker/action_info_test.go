package worker

import (
	"testing"
	"time"

	pb "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	"github.com/sirupsen/logrus"
	"github.com/stretchr/testify/assert"
	"google.golang.org/protobuf/types/known/durationpb"
)

// pleaseCommand is a command like the ones Please makes: the package and name of the target are in the environment.
func pleaseCommand() *pb.Command {
	return &pb.Command{
		Arguments: []string{"/bin/bash", "-c", "make it"},
		EnvironmentVariables: []*pb.Command_EnvironmentVariable{
			{Name: "PKG", Value: "vault/core/ledger"},
			{Name: "NAME", Value: "hat_test"},
			{Name: "SANDBOX", Value: "true"},
		},
	}
}

func heavyAction() *pb.Action {
	return &pb.Action{
		Timeout: durationpb.New(10 * time.Minute),
		Platform: &pb.Platform{Properties: []*pb.Platform_Property{
			{Name: "OSFamily", Value: "linux"},
			{Name: "worker-type", Value: "heavy"},
		}},
	}
}

func TestTargetFromCommand(t *testing.T) {
	assert.Equal(t, "//vault/core/ledger:hat_test", targetFromCommand(pleaseCommand()))

	// A target in the root package.
	assert.Equal(t, "//:tool", targetFromCommand(&pb.Command{EnvironmentVariables: []*pb.Command_EnvironmentVariable{
		{Name: "PKG", Value: ""},
		{Name: "NAME", Value: "tool"},
	}}))

	// Commands from clients other than Please have neither.
	assert.Equal(t, "", targetFromCommand(&pb.Command{Arguments: []string{"gcc"}}))
	assert.Equal(t, "", targetFromCommand(&pb.Command{}))
	assert.Equal(t, "", targetFromCommand(nil))
}

func TestNewActionInfo(t *testing.T) {
	info := newActionInfo(heavyAction(), pleaseCommand())
	assert.Equal(t, &actionInfo{
		target:     "//vault/core/ledger:hat_test",
		argv0:      "/bin/bash",
		argc:       3,
		workerType: "heavy",
		timeout:    10 * time.Minute,
	}, info)

	// Nothing here is guaranteed to be set, and none of it may cause a panic.
	assert.Equal(t, &actionInfo{}, newActionInfo(nil, nil))
	assert.Equal(t, &actionInfo{}, newActionInfo(&pb.Action{}, &pb.Command{}))
}

func TestActionFields(t *testing.T) {
	w := &worker{
		name:         "worker-heavy-abc",
		browserURL:   "https://browser.example",
		instanceName: "mettle",
		actionDigest: &pb.Digest{Hash: "abc123", SizeBytes: 7},
		action:       newActionInfo(heavyAction(), pleaseCommand()),
	}
	assert.Equal(t, logrus.Fields{
		"worker":     "worker-heavy-abc",
		"actionURL":  "https://browser.example/action/mettle/abc123/7/",
		"target":     "//vault/core/ledger:hat_test",
		"workerType": "heavy",
		"argv0":      "/bin/bash",
		"argc":       3,
		"timeout":    "10m0s",
	}, w.actionFields())

	// Between actions, or with no browser configured, only what is known is returned.
	assert.Equal(t, logrus.Fields{"worker": "worker-heavy-abc"}, (&worker{name: "worker-heavy-abc"}).actionFields())

	// A command with no target leaves the target out rather than logging an empty one.
	w = &worker{name: "w", action: newActionInfo(nil, &pb.Command{Arguments: []string{"gcc"}})}
	fields := w.actionFields()
	assert.NotContains(t, fields, "target")
	assert.NotContains(t, fields, "workerType")
	assert.Equal(t, "gcc", fields["argv0"])
}
