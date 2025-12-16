package main

import (
	"sort"
	"sync"
	"sync/atomic"
	"time"
)

// Metrics collects benchmark performance metrics with thread-safe atomic operations
type Metrics struct {
	StartTime    time.Time
	EndTime      time.Time
	TotalSent    atomic.Int64
	TotalSuccess atomic.Int64
	TotalFailed  atomic.Int64

	// Latency tracking with mutex protection
	latencies   []time.Duration
	latencyLock sync.Mutex
}

// NewMetrics creates a new Metrics instance
func NewMetrics() *Metrics {
	return &Metrics{
		latencies: make([]time.Duration, 0, 10000),
	}
}

// Start marks the benchmark start time
func (m *Metrics) Start() {
	m.StartTime = time.Now()
}

// Stop marks the benchmark end time
func (m *Metrics) Stop() {
	m.EndTime = time.Now()
}

// RecordSuccess increments the success counter atomically
func (m *Metrics) RecordSuccess() {
	m.TotalSent.Add(1)
	m.TotalSuccess.Add(1)
}

// RecordFailure increments the failure counter atomically
func (m *Metrics) RecordFailure() {
	m.TotalSent.Add(1)
	m.TotalFailed.Add(1)
}

// RecordLatency adds a latency measurement (thread-safe)
func (m *Metrics) RecordLatency(d time.Duration) {
	m.latencyLock.Lock()
	m.latencies = append(m.latencies, d)
	m.latencyLock.Unlock()
}

// Duration returns the total benchmark duration
func (m *Metrics) Duration() time.Duration {
	return m.EndTime.Sub(m.StartTime)
}

// ToolTPS calculates the tool's transaction sending rate
func (m *Metrics) ToolTPS() float64 {
	duration := m.Duration().Seconds()
	if duration == 0 {
		return 0
	}
	return float64(m.TotalSent.Load()) / duration
}

// LatencyPercentile returns the latency at a given percentile (0-100)
func (m *Metrics) LatencyPercentile(percentile float64) time.Duration {
	m.latencyLock.Lock()
	defer m.latencyLock.Unlock()

	if len(m.latencies) == 0 {
		return 0
	}

	// Sort latencies for percentile calculation
	sorted := make([]time.Duration, len(m.latencies))
	copy(sorted, m.latencies)
	sort.Slice(sorted, func(i, j int) bool {
		return sorted[i] < sorted[j]
	})

	index := int(float64(len(sorted)-1) * percentile / 100.0)
	return sorted[index]
}

// P50 returns the 50th percentile latency
func (m *Metrics) P50() time.Duration {
	return m.LatencyPercentile(50)
}

// P95 returns the 95th percentile latency
func (m *Metrics) P95() time.Duration {
	return m.LatencyPercentile(95)
}

// P99 returns the 99th percentile latency
func (m *Metrics) P99() time.Duration {
	return m.LatencyPercentile(99)
}

// GetSent returns total sent transactions
func (m *Metrics) GetSent() int64 {
	return m.TotalSent.Load()
}

// GetSuccess returns total successful transactions
func (m *Metrics) GetSuccess() int64 {
	return m.TotalSuccess.Load()
}

// GetFailed returns total failed transactions
func (m *Metrics) GetFailed() int64 {
	return m.TotalFailed.Load()
}

// SuccessRate returns the percentage of successful transactions
func (m *Metrics) SuccessRate() float64 {
	total := m.TotalSent.Load()
	if total == 0 {
		return 0
	}
	return float64(m.TotalSuccess.Load()) / float64(total) * 100.0
}
