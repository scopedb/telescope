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
	"maps"
	"slices"
	"sync"
	"time"
)

type StatusRegistry struct {
	mu       sync.RWMutex
	now      func() time.Time
	signals  map[string]SignalRuntimeStatus
	children map[string]*StatusRegistry
}

type StatusSnapshot struct {
	Signals map[string]SignalRuntimeStatus
}

type SignalRuntimeStatus struct {
	Signal                   string
	Table                    string
	QueueEnabled             bool
	QueueCapacity            int64
	QueueUnit                string
	Ready                    bool
	DestinationVerified      bool
	LastWriteAttempt         time.Time
	LastWriteSuccess         time.Time
	LastWriteFailure         time.Time
	LastWriteDuration        time.Duration
	LastError                string
	LastProbeIDs             []string
	LastProbeSuccess         time.Time
	ConfirmedWrittenRecords  uint64
	AmbiguousRecords         uint64
	AmbiguousReplayAttempts  uint64
	AmbiguousReplayedRecords uint64
	PermanentFailedRecords   uint64
	RetryExhaustedRecords    uint64
	EnqueueFailedRecords     uint64
	InvalidItemsByReason     map[string]uint64
}

func (r *StatusRegistry) recordAmbiguous(signal string, records int, started time.Time, err error) {
	r.recordWrite(signal, records, started, err, false)
	r.update(signal, func(status *SignalRuntimeStatus) { status.AmbiguousRecords += uint64(records) })
}

func NewStatusRegistry() *StatusRegistry {
	return &StatusRegistry{
		now:     func() time.Time { return time.Now().UTC() },
		signals: make(map[string]SignalRuntimeStatus, 3),
	}
}

func (r *StatusRegistry) configure(signal string, cfg *Config) {
	if r == nil || cfg == nil {
		return
	}

	r.mu.Lock()
	status := r.signals[signal]
	signalConfig, _ := cfg.signal(signal)
	status.Signal = signal
	status.Table = signalConfig.Table
	status.QueueEnabled = cfg.SendingQueue.HasValue()
	status.QueueCapacity = 0
	status.QueueUnit = ""
	if status.QueueEnabled {
		queue := cfg.SendingQueue.Get()
		status.QueueCapacity = queue.QueueSize
		status.QueueUnit = queue.Sizer.String()
	}
	if status.InvalidItemsByReason == nil {
		status.InvalidItemsByReason = make(map[string]uint64)
	}
	r.signals[signal] = status
	r.mu.Unlock()
}

func (r *StatusRegistry) markReady(signal string) {
	r.update(signal, func(status *SignalRuntimeStatus) {
		status.Ready = true
		status.DestinationVerified = true
		status.LastError = ""
	})
}

func (r *StatusRegistry) markStopped(signal string) {
	r.update(signal, func(status *SignalRuntimeStatus) {
		status.Ready = false
	})
}

func (r *StatusRegistry) recordProbeSuccess(signal string, probeIDs []string) {
	if len(probeIDs) == 0 {
		return
	}
	r.update(signal, func(status *SignalRuntimeStatus) {
		status.LastProbeIDs = append(status.LastProbeIDs[:0], probeIDs...)
		status.LastProbeSuccess = r.now()
	})
}

func (r *StatusRegistry) recordWrite(signal string, records int, started time.Time, err error, permanent bool) {
	if r == nil {
		return
	}
	finished := r.now()
	r.update(signal, func(status *SignalRuntimeStatus) {
		status.LastWriteAttempt = finished
		status.LastWriteDuration = finished.Sub(started)
		if err == nil {
			if records > 0 {
				status.ConfirmedWrittenRecords += uint64(records)
			}
			status.DestinationVerified = true
			status.LastWriteSuccess = finished
			status.LastError = ""
			return
		}
		status.LastWriteFailure = finished
		status.LastError = err.Error()
		if permanent && records > 0 {
			status.PermanentFailedRecords += uint64(records)
		}
		if reason, ok := mappingErrorReason(err); ok {
			if status.InvalidItemsByReason == nil {
				status.InvalidItemsByReason = make(map[string]uint64)
			}
			status.InvalidItemsByReason[reason]++
		}
	})
}

func (r *StatusRegistry) recordRetryExhausted(signal string, records int) {
	if r == nil || records <= 0 {
		return
	}
	r.update(signal, func(status *SignalRuntimeStatus) {
		status.RetryExhaustedRecords += uint64(records)
	})
}

func (r *StatusRegistry) update(signal string, apply func(*SignalRuntimeStatus)) {
	if r == nil {
		return
	}
	r.mu.Lock()
	status := r.signals[signal]
	status.Signal = signal
	apply(&status)
	r.signals[signal] = status
	r.mu.Unlock()
}

func (r *StatusRegistry) forExporter(exporterID string) *StatusRegistry {
	if r == nil {
		return NewStatusRegistry()
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.children == nil {
		r.children = make(map[string]*StatusRegistry)
	}
	if child, ok := r.children[exporterID]; ok {
		return child
	}
	child := &StatusRegistry{
		now:     r.now,
		signals: make(map[string]SignalRuntimeStatus, 3),
	}
	r.children[exporterID] = child
	return child
}

func (r *StatusRegistry) Snapshot() StatusSnapshot {
	snapshot := StatusSnapshot{Signals: make(map[string]SignalRuntimeStatus, 3)}
	if r == nil {
		return snapshot
	}
	entries := make(map[string][]SignalRuntimeStatus)
	for signal, status := range r.clonedSignals() {
		entries[signal] = append(entries[signal], status)
	}
	for _, child := range r.childRegistries() {
		for signal, status := range child.clonedSignals() {
			entries[signal] = append(entries[signal], status)
		}
	}
	for signal, signalEntries := range entries {
		snapshot.Signals[signal] = mergeSignalStatuses(signalEntries)
	}
	return snapshot
}

func (r *StatusRegistry) clonedSignals() map[string]SignalRuntimeStatus {
	r.mu.RLock()
	defer r.mu.RUnlock()
	cloned := make(map[string]SignalRuntimeStatus, len(r.signals))
	for signal, status := range r.signals {
		status.LastProbeIDs = slices.Clone(status.LastProbeIDs)
		status.InvalidItemsByReason = maps.Clone(status.InvalidItemsByReason)
		cloned[signal] = status
	}
	return cloned
}

func (r *StatusRegistry) childRegistries() []*StatusRegistry {
	r.mu.RLock()
	defer r.mu.RUnlock()
	children := make([]*StatusRegistry, 0, len(r.children))
	for _, exporterID := range slices.Sorted(maps.Keys(r.children)) {
		children = append(children, r.children[exporterID])
	}
	return children
}

func mergeSignalStatuses(entries []SignalRuntimeStatus) SignalRuntimeStatus {
	if len(entries) == 1 {
		return entries[0]
	}
	merged := SignalRuntimeStatus{Signal: entries[0].Signal, Ready: true, DestinationVerified: true}
	first := entries[0]
	sameTable := true
	queueUnit := ""
	queueSeen := false
	queueUnitsAgree := true
	var latestAttempt, latestProbe, activeError *SignalRuntimeStatus
	for i := range entries {
		entry := &entries[i]
		if entry.Table != first.Table {
			sameTable = false
		}
		if entry.QueueEnabled {
			if !queueSeen {
				queueUnit = entry.QueueUnit
				queueSeen = true
			} else if entry.QueueUnit != queueUnit {
				queueUnitsAgree = false
			}
			merged.QueueEnabled = true
			merged.QueueCapacity += entry.QueueCapacity
		}
		merged.Ready = merged.Ready && entry.Ready
		merged.DestinationVerified = merged.DestinationVerified && entry.DestinationVerified
		merged.ConfirmedWrittenRecords += entry.ConfirmedWrittenRecords
		merged.AmbiguousRecords += entry.AmbiguousRecords
		merged.AmbiguousReplayAttempts += entry.AmbiguousReplayAttempts
		merged.AmbiguousReplayedRecords += entry.AmbiguousReplayedRecords
		merged.PermanentFailedRecords += entry.PermanentFailedRecords
		merged.RetryExhaustedRecords += entry.RetryExhaustedRecords
		merged.EnqueueFailedRecords += entry.EnqueueFailedRecords
		if entry.LastWriteSuccess.After(merged.LastWriteSuccess) {
			merged.LastWriteSuccess = entry.LastWriteSuccess
		}
		if latestAttempt == nil || entry.LastWriteAttempt.After(latestAttempt.LastWriteAttempt) {
			latestAttempt = entry
		}
		if entry.LastWriteFailure.After(merged.LastWriteFailure) {
			merged.LastWriteFailure = entry.LastWriteFailure
		}
		if entry.LastError != "" && (activeError == nil || entry.LastWriteFailure.After(activeError.LastWriteFailure)) {
			activeError = entry
		}
		if latestProbe == nil || entry.LastProbeSuccess.After(latestProbe.LastProbeSuccess) {
			latestProbe = entry
		}
		if entry.InvalidItemsByReason != nil {
			if merged.InvalidItemsByReason == nil {
				merged.InvalidItemsByReason = make(map[string]uint64, len(entry.InvalidItemsByReason))
			}
			for reason, count := range entry.InvalidItemsByReason {
				merged.InvalidItemsByReason[reason] += count
			}
		}
	}
	if sameTable {
		merged.Table = first.Table
	}
	if queueSeen && queueUnitsAgree {
		merged.QueueUnit = queueUnit
	} else if queueSeen {
		merged.QueueCapacity = 0
		merged.QueueUnit = ""
	}
	if latestAttempt != nil {
		merged.LastWriteAttempt = latestAttempt.LastWriteAttempt
		merged.LastWriteDuration = latestAttempt.LastWriteDuration
	}
	if activeError != nil {
		merged.LastError = activeError.LastError
	}
	if latestProbe != nil {
		merged.LastProbeSuccess = latestProbe.LastProbeSuccess
		merged.LastProbeIDs = latestProbe.LastProbeIDs
	}
	return merged
}
