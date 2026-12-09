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
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/config/configoptional"
	"go.opentelemetry.io/collector/exporter/exporterhelper"
	"go.opentelemetry.io/collector/exporter/exportertest"
)

func TestStatusRegistryTracksLifecycleAndWrites(t *testing.T) {
	registry := NewStatusRegistry()
	now := time.Date(2026, 8, 26, 10, 0, 0, 0, time.UTC)
	registry.now = func() time.Time { return now }
	cfg := validTestConfig()

	registry.configure(signalLogs, cfg)
	registry.markReady(signalLogs)
	registry.recordWrite(signalLogs, 2, now.Add(-25*time.Millisecond), nil, false)
	registry.recordProbeSuccess(signalLogs, []string{"probe-1", "probe-2"})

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
	registry.recordWrite(signalLogs, 3, now.Add(-10*time.Millisecond), &mappingError{
		reason: mappingReasonUnsupportedMetricType,
		err:    errors.New("invalid payload"),
	}, true)
	status = registry.Snapshot().Signals[signalLogs]
	assert.Equal(t, now, status.LastWriteFailure)
	assert.Equal(t, "invalid payload", status.LastError)
	assert.Equal(t, uint64(3), status.PermanentFailedRecords)
	assert.Equal(t, map[string]uint64{mappingReasonUnsupportedMetricType: 1}, status.InvalidItemsByReason)

	registry.markStopped(signalLogs)
	assert.False(t, registry.Snapshot().Signals[signalLogs].Ready)
}

func TestStatusRegistrySnapshotIsIndependent(t *testing.T) {
	registry := NewStatusRegistry()
	cfg := validTestConfig()
	registry.configure(signalTraces, cfg)
	registry.recordProbeSuccess(signalTraces, []string{"probe-1"})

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
	cfg := validTestConfig()
	registry.configure(signalLogs, cfg)
	registry.markReady(signalLogs)
	registry.recordWrite(signalLogs, 3, time.Now(), nil, false)
	registry.recordProbeSuccess(signalLogs, []string{"probe-1"})

	cfg.Tables.Logs = "replacement.logs"
	cfg.SendingQueue = configoptional.None[exporterhelper.QueueBatchConfig]()
	registry.configure(signalLogs, cfg)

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

	statusA := registry.forExporter("scopedb/metrics-a")
	statusB := registry.forExporter("scopedb/metrics-b")
	statusA.configure(signalMetrics, cfgA)
	statusB.configure(signalMetrics, cfgB)
	statusA.recordWrite(signalMetrics, 5, now, nil, false)
	statusB.recordWrite(signalMetrics, 7, now, nil, false)

	assert.Equal(t, "a.metrics", statusA.Snapshot().Signals[signalMetrics].Table)
	assert.Equal(t, uint64(5), statusA.Snapshot().Signals[signalMetrics].ConfirmedWrittenRecords)
	assert.Equal(t, "b.metrics", statusB.Snapshot().Signals[signalMetrics].Table)
	assert.Equal(t, uint64(7), statusB.Snapshot().Signals[signalMetrics].ConfirmedWrittenRecords)

	merged := registry.Snapshot().Signals[signalMetrics]
	assert.Equal(t, uint64(12), merged.ConfirmedWrittenRecords)
	assert.Empty(t, merged.Table)

	statusA.configure(signalLogs, cfgA)
	statusB.configure(signalLogs, cfgB)
	statusA.recordWrite(signalLogs, 2, now, nil, false)
	statusB.recordWrite(signalLogs, 3, now, nil, false)
	mergedLogs := registry.Snapshot().Signals[signalLogs]
	assert.Equal(t, "test.logs", mergedLogs.Table)
	assert.Equal(t, uint64(5), mergedLogs.ConfirmedWrittenRecords)
}

func TestFactoryIsolatesStatusPerExporterComponent(t *testing.T) {
	statuses := NewStatusRegistry()
	factory := NewFactoryWithRegistries(statuses, nil)
	create := func(name string, table string) *capturingLogsExporter {
		cfg := validTestConfig()
		cfg.Tables.Logs = table
		settings := exportertest.NewNopSettings(typeStr)
		settings.ID = component.NewIDWithName(typeStr, name)
		created, err := factory.CreateLogs(t.Context(), settings, cfg)
		require.NoError(t, err)
		return created.(*capturingLogsExporter)
	}

	first := create("logs-a", "a.logs")
	second := create("logs-b", "b.logs")
	now := time.Now()
	first.exp.statuses.recordWrite(signalLogs, 5, now, nil, false)
	second.exp.statuses.recordWrite(signalLogs, 7, now, nil, false)

	assert.Equal(t, "a.logs", first.exp.statuses.Snapshot().Signals[signalLogs].Table)
	assert.Equal(t, uint64(5), first.exp.statuses.Snapshot().Signals[signalLogs].ConfirmedWrittenRecords)
	assert.Equal(t, "b.logs", second.exp.statuses.Snapshot().Signals[signalLogs].Table)
	assert.Equal(t, uint64(7), second.exp.statuses.Snapshot().Signals[signalLogs].ConfirmedWrittenRecords)
	assert.Equal(t, uint64(12), statuses.Snapshot().Signals[signalLogs].ConfirmedWrittenRecords)
}
