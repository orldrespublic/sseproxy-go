package main

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestEventFrameFeed(t *testing.T) {
	tests := []struct {
		name     string
		lines    []string
		wantEnd  bool
		wantName string
		wantData string
	}{
		{name: "data only", lines: []string{"data: hello", ""}, wantEnd: true, wantData: "hello"},
		{name: "named event", lines: []string{"event: tick", "data: 1", ""}, wantEnd: true, wantName: "tick", wantData: "1"},
		{name: "comment line", lines: []string{": keep-alive", "data: x"}, wantData: "x"},
		{name: "joined data", lines: []string{"data: a", "data: b", ""}, wantEnd: true, wantData: "a\nb"},
		{name: "empty data", lines: []string{"data:", ""}, wantEnd: true},
		{name: "id only", lines: []string{"id: 7", ""}, wantEnd: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			frame := &EventFrame{}
			ended := false
			for _, line := range tc.lines {
				if frame.Feed(line) {
					ended = true
				}
			}
			if ended != tc.wantEnd {
				t.Fatalf("ended = %v, want %v", ended, tc.wantEnd)
			}
			if frame.Event != tc.wantName {
				t.Fatalf("event = %q, want %q", frame.Event, tc.wantName)
			}
			if got := frame.Data.String(); got != tc.wantData {
				t.Fatalf("data = %q, want %q", got, tc.wantData)
			}
		})
	}
}

func TestEventFrameReset(t *testing.T) {
	frame := &EventFrame{}
	frame.Feed("event: tick")
	frame.Feed("data: 1")
	frame.Reset()
	if frame.Event != "" || frame.ID != "" || frame.Data.Len() != 0 {
		t.Fatalf("frame not cleared: %+v", frame)
	}
}

func TestNewProxyUpstream(t *testing.T) {
	tests := []struct {
		name    string
		raw     string
		wantErr bool
	}{
		{name: "http", raw: "http://localhost:9000/events"},
		{name: "https", raw: "https://localhost:9000/events"},
		{name: "missing scheme", raw: "localhost:9000", wantErr: true},
		{name: "bad scheme", raw: "ftp://localhost:9000", wantErr: true},
		{name: "no host", raw: "http://", wantErr: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			_, err := NewProxy(tc.raw, NewRecorder())
			if (err != nil) != tc.wantErr {
				t.Fatalf("err = %v, wantErr %v", err, tc.wantErr)
			}
		})
	}
}

func TestRecorderSnapshot(t *testing.T) {
	rec := NewRecorder()
	rec.StreamOpened()
	rec.Event("tick", 12, 40*time.Millisecond)
	rec.Event("", 4, 10*time.Millisecond)
	rec.StreamFailed()
	rec.StreamClosed()

	got := rec.Snapshot()
	if got.Streams != 1 || got.Active != 0 {
		t.Fatalf("streams = %d active = %d", got.Streams, got.Active)
	}
	if got.Events != 2 || got.Bytes != 16 {
		t.Fatalf("events = %d bytes = %d", got.Events, got.Bytes)
	}
	if got.ByEvent["tick"] != 1 || got.ByEvent["message"] != 1 {
		t.Fatalf("by event = %v", got.ByEvent)
	}
	if got.MaxMS != 40 || got.AvgMS != 25 {
		t.Fatalf("max = %d avg = %d", got.MaxMS, got.AvgMS)
	}
	if got.Errors != 1 {
		t.Fatalf("errors = %d", got.Errors)
	}
}

func TestProxyRelaysStream(t *testing.T) {
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		fmt.Fprint(w, "event: tick\ndata: 1\n\n")
	}))
	defer upstream.Close()

	rec := NewRecorder()
	proxy, err := NewProxy(upstream.URL, rec)
	if err != nil {
		t.Fatalf("new proxy: %v", err)
	}

	req := httptest.NewRequest(http.MethodGet, "/events", nil)
	rr := httptest.NewRecorder()
	proxy.ServeHTTP(rr, req)

	if rr.Code != http.StatusOK {
		t.Fatalf("status = %d", rr.Code)
	}
	if !strings.Contains(rr.Body.String(), "data: 1") {
		t.Fatalf("body = %q", rr.Body.String())
	}

	snap := rec.Snapshot()
	if snap.Events != 1 || snap.ByEvent["tick"] != 1 {
		t.Fatalf("snapshot = %+v", snap)
	}
}
