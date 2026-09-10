package main

import (
	"encoding/json"
	"net/http"
	"os"
	"sync"
	"time"
)

// Summary is the snapshot served from /stats and written by --stats.
type Summary struct {
	Streams  int            `json:"streams"`
	Active   int            `json:"active"`
	Events   int            `json:"events"`
	Errors   int            `json:"errors"`
	Bytes    int            `json:"bytes"`
	TotalMS  int64          `json:"total_ms"`
	MaxMS    int64          `json:"max_ms"`
	AvgMS    int64          `json:"avg_ms"`
	ByEvent  map[string]int `json:"by_event"`
	UptimeMS int64          `json:"uptime_ms"`
}

// Recorder keeps counters for every stream and event handled by the proxy.
type Recorder struct {
	mu      sync.Mutex
	started time.Time
	streams int
	active  int
	events  int
	errors  int
	bytes   int
	total   time.Duration
	max     time.Duration
	byEvent map[string]int
}

// NewRecorder returns a recorder with a fresh uptime clock.
func NewRecorder() *Recorder {
	return &Recorder{started: time.Now(), byEvent: make(map[string]int)}
}

// StreamOpened marks the start of one relayed stream.
func (r *Recorder) StreamOpened() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.streams++
	r.active++
}

// StreamClosed marks the end of one relayed stream.
func (r *Recorder) StreamClosed() {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.active > 0 {
		r.active--
	}
}

// StreamFailed counts an upstream connection that never produced a stream.
func (r *Recorder) StreamFailed() {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.errors++
}

// Event records one completed frame with its payload size and elapsed time.
func (r *Recorder) Event(name string, size int, d time.Duration) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.events++
	r.bytes += size
	r.total += d
	if d > r.max {
		r.max = d
	}
	if name == "" {
		name = "message"
	}
	r.byEvent[name]++
}

// Snapshot copies the current counters into a plain struct.
func (r *Recorder) Snapshot() Summary {
	r.mu.Lock()
	defer r.mu.Unlock()

	total := r.total.Milliseconds()
	var avg int64
	if r.events > 0 {
		avg = total / int64(r.events)
	}
	byEvent := make(map[string]int, len(r.byEvent))
	for name, count := range r.byEvent {
		byEvent[name] = count
	}
	return Summary{
		Streams:  r.streams,
		Active:   r.active,
		Events:   r.events,
		Errors:   r.errors,
		Bytes:    r.bytes,
		TotalMS:  total,
		MaxMS:    r.max.Milliseconds(),
		AvgMS:    avg,
		ByEvent:  byEvent,
		UptimeMS: time.Since(r.started).Milliseconds(),
	}
}

// Handler serves the current counters as indented JSON.
func (r *Recorder) Handler(w http.ResponseWriter, req *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	if err := enc.Encode(r.Snapshot()); err != nil {
		http.Error(w, "encode failed", http.StatusInternalServerError)
	}
}

// WriteFile stores the current counters at path.
func (r *Recorder) WriteFile(path string) error {
	data, err := json.MarshalIndent(r.Snapshot(), "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, append(data, '\n'), 0o644)
}
