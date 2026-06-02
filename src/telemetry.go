package main

import (
	"encoding/csv"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
)

// TelemetryEvent captures a rich timeline performance ticket
type TelemetryEvent struct {
	Timestamp     float64
	RealTime      time.Time
	EventType     string
	TxnID         string
	RootTxnID     string // Stable logical txn id across retry attempts; blank for migration events
	Attempt       int    // Submit/deliver attempt (0 = first try); -1 when not applicable
	WorkloadIndex int    // Workload CSV row index; -1 when not applicable
	IsRetry       *bool  // Pointer to represent nil (blank) vs true/false
	Objects       []string
	DestGroups    []int32
	Reason        string
	ObjID         string
	SrcGroup      int32 // -1 represents empty
	DstGroup      int32 // -1 represents empty
}

// Telemetry maintains thread-safe buffers for continuous memory telemetry logging
type Telemetry struct {
	mu        sync.Mutex
	StartTime time.Time
	Events    []TelemetryEvent
	Filename  string
}

// NewTelemetry instantiates a thread-safe telemetry recorder with pre-allocated buffer
func NewTelemetry(filename string) *Telemetry {
	return &Telemetry{
		StartTime: time.Now(),
		Events:    make([]TelemetryEvent, 0, 500_000), // Pre-allocated array slice to avoid runtime resizing overhead
		Filename:  filename,
	}
}

// Record thread-safely logs a metric event into memory.
func (t *Telemetry) Record(event TelemetryEvent) {
	if t == nil {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()

	event.RealTime = time.Now()
	event.Timestamp = event.RealTime.Sub(t.StartTime).Seconds()
	t.Events = append(t.Events, event)
}

// SaveToCSV flushes the in-memory array slice into a single-batch tabular CSV file
func (t *Telemetry) SaveToCSV() error {
	if t == nil || t.Filename == "" {
		return nil
	}
	t.mu.Lock()
	defer t.mu.Unlock()

	file, err := os.Create(t.Filename)
	if err != nil {
		return err
	}
	defer file.Close()

	writer := csv.NewWriter(file)
	defer writer.Flush()

	// Write CSV Headers
	headers := []string{
		"timestamp",
		"event_type",
		"txn_id",
		"root_txn_id",
		"attempt",
		"workload_index",
		"is_retry",
		"objects",
		"dest_groups",
		"reason",
		"obj_id",
		"src_group",
		"dst_group",
	}
	if err := writer.Write(headers); err != nil {
		return err
	}

	// Write Event Rows
	for _, event := range t.Events {
		isRetryStr := ""
		if event.IsRetry != nil {
			isRetryStr = strconv.FormatBool(*event.IsRetry)
		}

		destGroupsStr := ""
		if len(event.DestGroups) > 0 {
			var dStrs []string
			for _, g := range event.DestGroups {
				dStrs = append(dStrs, strconv.Itoa(int(g)))
			}
			destGroupsStr = strings.Join(dStrs, ",")
		}

		srcGroupStr := ""
		if event.SrcGroup >= 0 {
			srcGroupStr = strconv.Itoa(int(event.SrcGroup))
		}

		dstGroupStr := ""
		if event.DstGroup >= 0 {
			dstGroupStr = strconv.Itoa(int(event.DstGroup))
		}

		attemptStr := ""
		if event.Attempt >= 0 {
			attemptStr = strconv.Itoa(event.Attempt)
		}

		workloadIndexStr := ""
		if event.WorkloadIndex >= 0 {
			workloadIndexStr = strconv.Itoa(event.WorkloadIndex)
		}

		row := []string{
			strconv.FormatFloat(event.Timestamp, 'f', 6, 64),
			event.EventType,
			event.TxnID,
			event.RootTxnID,
			attemptStr,
			workloadIndexStr,
			isRetryStr,
			strings.Join(event.Objects, ","),
			destGroupsStr,
			event.Reason,
			event.ObjID,
			srcGroupStr,
			dstGroupStr,
		}

		if err := writer.Write(row); err != nil {
			return err
		}
	}

	return nil
}
