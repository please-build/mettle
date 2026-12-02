package worker

import (
	"time"

	pb "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	"github.com/golang/protobuf/ptypes"
	"github.com/sirupsen/logrus"
)

// workerTypeProperty is the platform property that selects which queue (and so which kind of worker) runs an action.
// It is the same one the API routes on.
const workerTypeProperty = "worker-type"

// actionInfo describes the action a worker is currently running, for logging when it uses a lot of resources.
// The worker is only given the action's digest, so everything else is read from the action and command.
type actionInfo struct {
	// target is the label of the target that the action builds or tests, as far as it can be worked out. See
	// targetFromCommand.
	target     string
	argv0      string
	argc       int
	workerType string
	timeout    time.Duration
}

// newActionInfo describes an action from its proto and command.
func newActionInfo(action *pb.Action, command *pb.Command) *actionInfo {
	info := &actionInfo{target: targetFromCommand(command), argc: len(command.GetArguments())}
	if info.argc > 0 {
		info.argv0 = command.Arguments[0]
	}
	for _, prop := range action.GetPlatform().GetProperties() {
		if prop.Name == workerTypeProperty {
			info.workerType = prop.Value
		}
	}
	if action.GetTimeout() != nil {
		info.timeout, _ = ptypes.Duration(action.Timeout)
	}
	return info
}

// targetFromCommand returns the label of the target that a command was made for, or "" if it can't tell.
// Please puts the package and name of the target in the environment of both build and test commands as PKG and NAME,
// so this works for actions from Please and not for those of other clients. The label lacks any subrepo, which
// Please does not pass.
func targetFromCommand(command *pb.Command) string {
	if command == nil {
		return ""
	}
	name := getEnvVar(command, "NAME")
	if name == "" {
		return ""
	}
	return "//" + getEnvVar(command, "PKG") + ":" + name
}

// actionFields returns the log fields that describe the action being run, to add to a log entry about it.
// Fields it has no value for are left out.
func (w *worker) actionFields() logrus.Fields {
	fields := logrus.Fields{"worker": w.name}
	if url := w.actionURL(); url != "" {
		fields["actionURL"] = url
	}
	if info := w.action; info != nil {
		if info.target != "" {
			fields["target"] = info.target
		}
		if info.workerType != "" {
			fields["workerType"] = info.workerType
		}
		fields["argv0"] = info.argv0
		fields["argc"] = info.argc
		fields["timeout"] = info.timeout.String()
	}
	return fields
}
