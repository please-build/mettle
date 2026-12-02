package worker

import (
	"os/exec"
	"syscall"
	"testing"

	pb "github.com/bazelbuild/remote-apis/build/bazel/remote/execution/v2"
	"github.com/sirupsen/logrus"
	logrustest "github.com/sirupsen/logrus/hooks/test"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// captureLogs returns a hook that records everything logged to the global logger until the test ends.
func captureLogs(t *testing.T) *logrustest.Hook {
	t.Helper()
	hook := logrustest.NewGlobal()
	t.Cleanup(hook.Reset)
	t.Cleanup(func() { logrus.StandardLogger().ReplaceHooks(make(logrus.LevelHooks)) })
	return hook
}

// entryWithMessage returns the last entry logged with the given message, or nil.
func entryWithMessage(hook *logrustest.Hook, message string) *logrus.Entry {
	var found *logrus.Entry
	for _, e := range hook.AllEntries() {
		if e.Message == message {
			found = e
		}
	}
	return found
}

func TestTimevalSeconds(t *testing.T) {
	assert.Equal(t, 0.0, timevalSeconds(syscall.Timeval{}))
	assert.Equal(t, 1.5, timevalSeconds(syscall.Timeval{Sec: 1, Usec: 500000}))
	assert.Equal(t, 0.000001, timevalSeconds(syscall.Timeval{Usec: 1}))
}

func TestWarnIfMemoryOverLimit(t *testing.T) {
	sample := &cgroupMemSample{
		limitBytes:         32 * 1024 * mb,
		baselineWSBytes:    1100 * mb,
		peakWSBytes:        4500 * mb,
		baselineAnonShmem:  800 * mb,
		peakAnonShmemBytes: 3300 * mb,
	}
	newWorker := func(limit int64) *worker {
		return &worker{
			name:         "worker-abc",
			actionDigest: &pb.Digest{Hash: "abc123", SizeBytes: 1},
			action:       newActionInfo(heavyAction(), pleaseCommand()),
			warnMemory:   limit,
		}
	}

	t.Run("disabled", func(t *testing.T) {
		hook := captureLogs(t)
		newWorker(0).warnIfMemoryOverLimit(sample)
		assert.Nil(t, entryWithMessage(hook, "Action over memory limit"))
	})
	t.Run("under the limit", func(t *testing.T) {
		hook := captureLogs(t)
		newWorker(5000 * mb).warnIfMemoryOverLimit(sample)
		assert.Nil(t, entryWithMessage(hook, "Action over memory limit"))
	})
	t.Run("at the limit", func(t *testing.T) {
		hook := captureLogs(t)
		newWorker(4500 * mb).warnIfMemoryOverLimit(sample)
		assert.Nil(t, entryWithMessage(hook, "Action over memory limit"))
	})
	t.Run("over the limit", func(t *testing.T) {
		hook := captureLogs(t)
		newWorker(4096 * mb).warnIfMemoryOverLimit(sample)
		e := entryWithMessage(hook, "Action over memory limit")
		require.NotNil(t, e)
		assert.Equal(t, logrus.WarnLevel, e.Level)
		assert.Equal(t, "abc123", e.Data["hash"])
		assert.Equal(t, "memory_over_limit", e.Data["stage"])
		assert.Equal(t, int64(4500), e.Data["peakWSMB"])
		assert.Equal(t, int64(1100), e.Data["baselineWSMB"])
		assert.Equal(t, int64(2500), e.Data["memoryRiseMB"])
		assert.Equal(t, int64(32*1024), e.Data["limitMB"])
		assert.Equal(t, int64(4096), e.Data["warnMB"])
		// It also describes the action.
		assert.Equal(t, "//vault/core/ledger:hat_test", e.Data["target"])
		assert.Equal(t, "heavy", e.Data["workerType"])
		assert.Equal(t, "worker-abc", e.Data["worker"])
		assert.Equal(t, "/bin/bash", e.Data["argv0"])
		assert.Equal(t, 3, e.Data["argc"])
		assert.Equal(t, "10m0s", e.Data["timeout"])
	})
}

func TestWarnIfCPUOverLimit(t *testing.T) {
	newWorker := func(limit float64) *worker {
		return &worker{
			name:         "worker-abc",
			actionDigest: &pb.Digest{Hash: "abc123", SizeBytes: 1},
			action:       newActionInfo(heavyAction(), pleaseCommand()),
			warnCPU:      limit,
		}
	}

	t.Run("disabled", func(t *testing.T) {
		hook := captureLogs(t)
		newWorker(0).warnIfCPUOverLimit(30, 10, 10)
		assert.Nil(t, entryWithMessage(hook, "Action over CPU limit"))
	})
	t.Run("no execution time", func(t *testing.T) {
		hook := captureLogs(t)
		newWorker(1).warnIfCPUOverLimit(1, 1, 0)
		assert.Nil(t, entryWithMessage(hook, "Action over CPU limit"))
	})
	t.Run("under the limit", func(t *testing.T) {
		hook := captureLogs(t)
		newWorker(2).warnIfCPUOverLimit(5, 5, 10) // 1 core
		assert.Nil(t, entryWithMessage(hook, "Action over CPU limit"))
	})
	t.Run("at the limit", func(t *testing.T) {
		hook := captureLogs(t)
		newWorker(2).warnIfCPUOverLimit(15, 5, 10) // 2 cores
		assert.Nil(t, entryWithMessage(hook, "Action over CPU limit"))
	})
	t.Run("over the limit", func(t *testing.T) {
		hook := captureLogs(t)
		newWorker(2).warnIfCPUOverLimit(25, 5, 10) // 3 cores
		e := entryWithMessage(hook, "Action over CPU limit")
		require.NotNil(t, e)
		assert.Equal(t, logrus.WarnLevel, e.Level)
		assert.Equal(t, "abc123", e.Data["hash"])
		assert.Equal(t, "cpu_over_limit", e.Data["stage"])
		assert.Equal(t, 25.0, e.Data["userCPUSeconds"])
		assert.Equal(t, 5.0, e.Data["systemCPUSeconds"])
		assert.Equal(t, 10.0, e.Data["execSeconds"])
		assert.Equal(t, 3.0, e.Data["avgCores"])
		assert.Equal(t, 2.0, e.Data["warnCores"])
		// It also describes the action.
		assert.Equal(t, "//vault/core/ledger:hat_test", e.Data["target"])
		assert.Equal(t, "heavy", e.Data["workerType"])
		assert.Equal(t, "worker-abc", e.Data["worker"])
	})
}

// TestObserveSysUsageWarnsOnCPU runs a command that really uses CPU through observeSysUsage, with a duration short
// enough that it counts as using many cores.
func TestObserveSysUsageWarnsOnCPU(t *testing.T) {
	cmd := exec.Command("sh", "-c", "i=0; while [ $i -lt 20000 ]; do i=$((i+1)); done")
	require.NoError(t, cmd.Run())
	newWorker := func(limit float64) *worker {
		return &worker{
			actionDigest: &pb.Digest{Hash: "abc123", SizeBytes: 1},
			metadata:     &pb.ExecutedActionMetadata{},
			warnCPU:      limit,
		}
	}

	hook := captureLogs(t)
	w := newWorker(1)
	w.observeSysUsage(cmd, 0.001)
	e := entryWithMessage(hook, "Action over CPU limit")
	require.NotNil(t, e, "no warning for an action over the CPU limit")
	assert.Equal(t, "abc123", e.Data["hash"])
	assert.Greater(t, e.Data["avgCores"].(float64), 1.0)
	// The usage is still attached to the action's metadata.
	assert.Len(t, w.metadata.AuxiliaryMetadata, 1)

	// With no limit set nothing is logged, but the metadata is still attached.
	hook.Reset()
	w = newWorker(0)
	w.observeSysUsage(cmd, 0.001)
	assert.Nil(t, entryWithMessage(hook, "Action over CPU limit"))
	assert.Len(t, w.metadata.AuxiliaryMetadata, 1)
}
