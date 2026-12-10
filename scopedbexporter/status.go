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
	"strings"
	"sync"
	"time"
)

type StatusRegistry struct {
	mu       sync.RWMutex
	now      func() time.Time
	statuses map[exporterSignalKey]*mutableSignalStatus
}

type exporterSignalKey struct {
	exporterID string
	signal     string
}

// mutableSignalStatus is the live, locked counterpart of SignalRuntimeStatus:
// exporters mutate the embedded value in place, while Snapshot exposes copies
// of it without the lock or clock.
type mutableSignalStatus struct {
	mu  sync.RWMutex
	now func() time.Time
	SignalRuntimeStatus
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

func NewStatusRegistry() *StatusRegistry {
	return &StatusRegistry{
		now:      func() time.Time { return time.Now().UTC() },
		statuses: make(map[exporterSignalKey]*mutableSignalStatus),
	}
}

func newMutableSignalStatus(signal string, now func() time.Time) *mutableSignalStatus {
	return &mutableSignalStatus{
		now:                 now,
		SignalRuntimeStatus: SignalRuntimeStatus{Signal: signal},
	}
}

func (r *StatusRegistry) forExporter(exporterID, signal string) *mutableSignalStatus {
	r.mu.Lock()
	defer r.mu.Unlock()
	key := exporterSignalKey{exporterID: exporterID, signal: signal}
	if status, ok := r.statuses[key]; ok {
		return status
	}
	status := newMutableSignalStatus(signal, r.now)
	r.statuses[key] = status
	return status
}

func (r *StatusRegistry) Snapshot() StatusSnapshot {
	snapshot := StatusSnapshot{Signals: make(map[string]SignalRuntimeStatus, 3)}
	if r == nil {
		return snapshot
	}
	r.mu.RLock()
	keys := slices.SortedFunc(maps.Keys(r.statuses), func(a, b exporterSignalKey) int {
		if byExporter := strings.Compare(a.exporterID, b.exporterID); byExporter != 0 {
			return byExporter
		}
		return strings.Compare(a.signal, b.signal)
	})
	statuses := make([]*mutableSignalStatus, 0, len(keys))
	for _, key := range keys {
		statuses = append(statuses, r.statuses[key])
	}
	r.mu.RUnlock()
	entries := make(map[string][]SignalRuntimeStatus)
	for _, status := range statuses {
		runtimeStatus := status.snapshot()
		entries[runtimeStatus.Signal] = append(entries[runtimeStatus.Signal], runtimeStatus)
	}
	for signal, signalEntries := range entries {
		snapshot.Signals[signal] = mergeSignalStatuses(signalEntries)
	}
	return snapshot
}

func (s *mutableSignalStatus) snapshot() SignalRuntimeStatus {
	s.mu.RLock()
	defer s.mu.RUnlock()
	status := s.SignalRuntimeStatus
	status.LastProbeIDs = slices.Clone(status.LastProbeIDs)
	status.InvalidItemsByReason = maps.Clone(status.InvalidItemsByReason)
	return status
}

func (s *mutableSignalStatus) configure(cfg *Config) {
	s.mu.Lock()
	defer s.mu.Unlock()
	signalConfig, _ := cfg.signal(s.Signal)
	s.Table = signalConfig.Table
	s.QueueEnabled = cfg.SendingQueue.HasValue()
	s.QueueCapacity = 0
	s.QueueUnit = ""
	if s.QueueEnabled {
		queue := cfg.SendingQueue.Get()
		s.QueueCapacity = queue.QueueSize
		s.QueueUnit = queue.Sizer.String()
	}
	if s.InvalidItemsByReason == nil {
		s.InvalidItemsByReason = make(map[string]uint64)
	}
}

func (s *mutableSignalStatus) markReady() {
	s.update(func(status *SignalRuntimeStatus) {
		status.Ready = true
		status.DestinationVerified = true
		status.LastError = ""
	})
}

func (s *mutableSignalStatus) markStopped() {
	s.update(func(status *SignalRuntimeStatus) {
		status.Ready = false
	})
}

func (s *mutableSignalStatus) recordProbeSuccess(probeIDs []string) {
	if len(probeIDs) == 0 {
		return
	}
	s.update(func(status *SignalRuntimeStatus) {
		status.LastProbeIDs = append(status.LastProbeIDs[:0], probeIDs...)
		status.LastProbeSuccess = s.now()
	})
}

func (s *mutableSignalStatus) recordWrite(records int, started time.Time, err error, permanent bool) {
	finished := s.now()
	s.update(func(status *SignalRuntimeStatus) {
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

func (s *mutableSignalStatus) recordAmbiguous(records int, started time.Time, err error) {
	s.recordWrite(records, started, err, false)
	s.update(func(status *SignalRuntimeStatus) { status.AmbiguousRecords += uint64(records) })
}

func (s *mutableSignalStatus) recordRetryExhausted(records int) {
	if records <= 0 {
		return
	}
	s.update(func(status *SignalRuntimeStatus) {
		status.RetryExhaustedRecords += uint64(records)
	})
}

func (s *mutableSignalStatus) update(apply func(*SignalRuntimeStatus)) {
	s.mu.Lock()
	apply(&s.SignalRuntimeStatus)
	s.mu.Unlock()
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
