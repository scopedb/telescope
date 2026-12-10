/*
 * Copyright 2026 ScopeDB, Inc.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package scopedbexporter

import (
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/config/configoptional"
	"go.opentelemetry.io/collector/exporter/exporterhelper"
)

func TestStatusRegistryTracksLifecycleAndWrites(t *testing.T) {
	registry := NewStatusRegistry()
	now := time.Date(2026, 8, 26, 10, 0, 0, 0, time.UTC)
	registry.now = func() time.Time { return now }
	logsStatus := registry.forExporter("scopedb", signalLogs)
	cfg := validTestConfig()

	logsStatus.configure(cfg)
	logsStatus.markReady()
	logsStatus.recordWrite(2, now.Add(-25*time.Millisecond), nil, false)
	logsStatus.recordProbeSuccess([]string{"probe-1", "probe-2"})

	status := registry.Snapshot().Signals[signalLogs]
	assert.True(t, status.Ready)
	assert.Equal(t, "test.logs", status.Table)
	assert.True(t, status.QueueEnabled)
	assert.Equal(t, int64(512<<20), status.QueueCapacity)
	assert.Equal(t, "bytes", status.QueueUnit)
	assert.Equal(t, now, status.LastWriteSuccess)
	assert.Equal(t, 25*time.Millisecond, status.LastWriteDuration)
	assert.Equal(t, uint64(2), status.ConfirmedWrittenRecords)
	assert.Empty(t, status.LastError)
	assert.Equal(t, []string{"probe-1", "probe-2"}, status.LastProbeIDs)
	assert.Equal(t, now, status.LastProbeSuccess)

	now = now.Add(time.Second)
	logsStatus.recordWrite(3, now.Add(-10*time.Millisecond), &mappingError{
		reason: mappingReasonUnsupportedMetricType,
		err:    errors.New("invalid payload"),
	}, true)
	status = registry.Snapshot().Signals[signalLogs]
	assert.Equal(t, now, status.LastWriteFailure)
	assert.Equal(t, "invalid payload", status.LastError)
	assert.Equal(t, uint64(3), status.PermanentFailedRecords)
	assert.Equal(t, map[string]uint64{mappingReasonUnsupportedMetricType: 1}, status.InvalidItemsByReason)

	logsStatus.markStopped()
	assert.False(t, registry.Snapshot().Signals[signalLogs].Ready)
}

func TestStatusRegistrySnapshotIsIndependent(t *testing.T) {
	registry := NewStatusRegistry()
	tracesStatus := registry.forExporter("scopedb", signalTraces)
	cfg := validTestConfig()
	tracesStatus.configure(cfg)
	tracesStatus.recordProbeSuccess([]string{"probe-1"})

	snapshot := registry.Snapshot()
	status := snapshot.Signals[signalTraces]
	status.Table = "changed"
	status.LastProbeIDs[0] = "changed"
	status.InvalidItemsByReason["changed"] = 1
	snapshot.Signals[signalTraces] = status

	require.Equal(t, "test.traces", registry.Snapshot().Signals[signalTraces].Table)
	require.Equal(t, []string{"probe-1"}, registry.Snapshot().Signals[signalTraces].LastProbeIDs)
	require.NotContains(t, registry.Snapshot().Signals[signalTraces].InvalidItemsByReason, "changed")
}

func TestStatusRegistryReconfigurePreservesRuntimeState(t *testing.T) {
	registry := NewStatusRegistry()
	logsStatus := registry.forExporter("scopedb", signalLogs)
	cfg := validTestConfig()
	logsStatus.configure(cfg)
	logsStatus.markReady()
	logsStatus.recordWrite(3, time.Now(), nil, false)
	logsStatus.recordProbeSuccess([]string{"probe-1"})

	cfg.Tables.Logs = "replacement.logs"
	cfg.SendingQueue = configoptional.None[exporterhelper.QueueBatchConfig]()
	logsStatus.configure(cfg)

	status := registry.Snapshot().Signals[signalLogs]
	assert.Equal(t, "replacement.logs", status.Table)
	assert.False(t, status.QueueEnabled)
	assert.Zero(t, status.QueueCapacity)
	assert.Empty(t, status.QueueUnit)
	assert.True(t, status.Ready)
	assert.Equal(t, uint64(3), status.ConfirmedWrittenRecords)
	assert.Equal(t, []string{"probe-1"}, status.LastProbeIDs)
}

func TestStatusRegistryIsolatesExportersAndMergesSnapshot(t *testing.T) {
	registry := NewStatusRegistry()
	now := time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC)
	registry.now = func() time.Time { return now }

	cfgA := validTestConfig()
	cfgA.Tables.Metrics = "a.metrics"
	cfgB := validTestConfig()
	cfgB.Tables.Metrics = "b.metrics"

	statusAMetrics := registry.forExporter("scopedb/metrics-a", signalMetrics)
	statusBMetrics := registry.forExporter("scopedb/metrics-b", signalMetrics)
	assert.Same(t, statusAMetrics, registry.forExporter("scopedb/metrics-a", signalMetrics))
	statusALogs := registry.forExporter("scopedb/metrics-a", signalLogs)
	statusBLogs := registry.forExporter("scopedb/metrics-b", signalLogs)
	assert.NotSame(t, statusAMetrics, statusALogs)
	statusAMetrics.configure(cfgA)
	statusBMetrics.configure(cfgB)
	statusAMetrics.recordWrite(5, now, nil, false)
	statusBMetrics.recordWrite(7, now, nil, false)

	assert.Equal(t, "a.metrics", statusAMetrics.snapshot().Table)
	assert.Equal(t, uint64(5), statusAMetrics.snapshot().ConfirmedWrittenRecords)
	assert.Equal(t, "b.metrics", statusBMetrics.snapshot().Table)
	assert.Equal(t, uint64(7), statusBMetrics.snapshot().ConfirmedWrittenRecords)

	merged := registry.Snapshot().Signals[signalMetrics]
	assert.Equal(t, uint64(12), merged.ConfirmedWrittenRecords)
	assert.Empty(t, merged.Table)

	statusALogs.configure(cfgA)
	statusBLogs.configure(cfgB)
	statusALogs.recordWrite(2, now, nil, false)
	statusBLogs.recordWrite(3, now, nil, false)
	mergedLogs := registry.Snapshot().Signals[signalLogs]
	assert.Equal(t, "test.logs", mergedLogs.Table)
	assert.Equal(t, uint64(5), mergedLogs.ConfirmedWrittenRecords)
}

func TestMergeSignalStatusesBoundaries(t *testing.T) {
	failedAt := time.Date(2026, 12, 9, 10, 0, 0, 0, time.UTC)
	recoveredAt := failedAt.Add(time.Second)
	recovered := SignalRuntimeStatus{
		Signal:                   signalMetrics,
		Table:                    "a.metrics",
		Ready:                    true,
		DestinationVerified:      true,
		QueueEnabled:             true,
		QueueCapacity:            100,
		QueueUnit:                "bytes",
		LastWriteAttempt:         recoveredAt,
		LastWriteDuration:        10 * time.Millisecond,
		LastWriteSuccess:         recoveredAt,
		LastWriteFailure:         recoveredAt,
		LastProbeSuccess:         failedAt,
		LastProbeIDs:             []string{"probe-a"},
		ConfirmedWrittenRecords:  2,
		AmbiguousRecords:         2,
		AmbiguousReplayAttempts:  1,
		AmbiguousReplayedRecords: 6,
		PermanentFailedRecords:   0,
		RetryExhaustedRecords:    8,
		EnqueueFailedRecords:     10,
		InvalidItemsByReason:     map[string]uint64{"unsupported": 1},
	}
	broken := SignalRuntimeStatus{
		Signal:                   signalMetrics,
		Table:                    "b.metrics",
		Ready:                    false,
		DestinationVerified:      false,
		QueueEnabled:             true,
		QueueCapacity:            200,
		QueueUnit:                "bytes",
		LastWriteAttempt:         failedAt,
		LastWriteDuration:        20 * time.Millisecond,
		LastWriteSuccess:         failedAt,
		LastWriteFailure:         failedAt,
		LastError:                "errB",
		LastProbeSuccess:         recoveredAt.Add(time.Second),
		LastProbeIDs:             []string{"probe-b"},
		ConfirmedWrittenRecords:  3,
		AmbiguousRecords:         3,
		AmbiguousReplayAttempts:  4,
		AmbiguousReplayedRecords: 7,
		PermanentFailedRecords:   12,
		RetryExhaustedRecords:    9,
		EnqueueFailedRecords:     11,
		InvalidItemsByReason:     map[string]uint64{"unsupported": 2, "other": 1},
	}

	merged := mergeSignalStatuses([]SignalRuntimeStatus{recovered, broken})
	assert.Equal(t, "errB", merged.LastError)
	assert.Equal(t, recoveredAt, merged.LastWriteFailure)
	assert.Equal(t, recoveredAt, merged.LastWriteSuccess)
	assert.Equal(t, recoveredAt, merged.LastWriteAttempt)
	assert.Equal(t, 10*time.Millisecond, merged.LastWriteDuration)
	assert.Equal(t, recoveredAt.Add(time.Second), merged.LastProbeSuccess)
	assert.Equal(t, []string{"probe-b"}, merged.LastProbeIDs)
	assert.False(t, merged.DestinationVerified)
	assert.False(t, merged.Ready)
	assert.Empty(t, merged.Table)
	assert.True(t, merged.QueueEnabled)
	assert.Equal(t, int64(300), merged.QueueCapacity)
	assert.Equal(t, "bytes", merged.QueueUnit)
	assert.Equal(t, uint64(5), merged.ConfirmedWrittenRecords)
	assert.Equal(t, uint64(5), merged.AmbiguousRecords)
	assert.Equal(t, uint64(5), merged.AmbiguousReplayAttempts)
	assert.Equal(t, uint64(13), merged.AmbiguousReplayedRecords)
	assert.Equal(t, uint64(12), merged.PermanentFailedRecords)
	assert.Equal(t, uint64(17), merged.RetryExhaustedRecords)
	assert.Equal(t, uint64(21), merged.EnqueueFailedRecords)
	assert.Equal(t, map[string]uint64{"unsupported": 3, "other": 1}, merged.InvalidItemsByReason)

	mixedUnits := mergeSignalStatuses([]SignalRuntimeStatus{
		{Signal: signalMetrics, QueueEnabled: true, QueueCapacity: 100, QueueUnit: "bytes"},
		{Signal: signalMetrics, QueueEnabled: true, QueueCapacity: 50, QueueUnit: "requests"},
	})
	assert.True(t, mixedUnits.QueueEnabled)
	assert.Zero(t, mixedUnits.QueueCapacity)
	assert.Empty(t, mixedUnits.QueueUnit)

	oneQueue := mergeSignalStatuses([]SignalRuntimeStatus{
		{Signal: signalMetrics, QueueEnabled: true, QueueCapacity: 100, QueueUnit: "bytes"},
		{Signal: signalMetrics},
	})
	assert.True(t, oneQueue.QueueEnabled)
	assert.Equal(t, int64(100), oneQueue.QueueCapacity)
	assert.Equal(t, "bytes", oneQueue.QueueUnit)

	single := SignalRuntimeStatus{Signal: signalLogs, Table: "only.logs", LastError: "boom"}
	assert.Equal(t, single, mergeSignalStatuses([]SignalRuntimeStatus{single}))
}
