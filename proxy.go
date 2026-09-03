package main

import (
	"bufio"
	"context"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// Proxy relays an upstream server-sent event stream to connected clients and
// records one sample for every completed frame.
type Proxy struct {
	upstream *url.URL
	client   *http.Client
	recorder *Recorder
}

// NewProxy validates the upstream URL and builds a proxy around it.
func NewProxy(raw string, rec *Recorder) (*Proxy, error) {
	u, err := url.Parse(raw)
	if err != nil {
		return nil, fmt.Errorf("parse upstream: %w", err)
	}
	if u.Scheme != "http" && u.Scheme != "https" {
		return nil, fmt.Errorf("upstream scheme %q is not http or https", u.Scheme)
	}
	if u.Host == "" {
		return nil, fmt.Errorf("upstream host is empty")
	}
	return &Proxy{upstream: u, client: &http.Client{}, recorder: rec}, nil
}

// EventFrame accumulates the fields of a single SSE frame while it is relayed.
type EventFrame struct {
	Event string
	ID    string
	Data  strings.Builder
}

// Feed consumes one raw line from the upstream body. It reports true when the
// line closes the current frame, which happens on an empty line.
func (f *EventFrame) Feed(line string) bool {
	if line == "" {
		return true
	}
	if strings.HasPrefix(line, ":") {
		return false
	}
	field, value, _ := strings.Cut(line, ":")
	value = strings.TrimPrefix(value, " ")
	switch field {
	case "data":
		if f.Data.Len() > 0 {
			f.Data.WriteString("\n")
		}
		f.Data.WriteString(value)
	case "event":
		f.Event = value
	case "id":
		f.ID = value
	}
	return false
}

// Reset clears the frame so the next event can reuse the same value.
func (f *EventFrame) Reset() {
	f.Event = ""
	f.ID = ""
	f.Data.Reset()
}

// ServeHTTP opens the upstream stream and copies it to the client line by line.
func (p *Proxy) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", http.StatusInternalServerError)
		return
	}

	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, p.upstream.String(), nil)
	if err != nil {
		http.Error(w, "bad upstream request", http.StatusBadGateway)
		return
	}
	req.Header.Set("Accept", "text/event-stream")
	req.Header.Set("Cache-Control", "no-cache")

	resp, err := p.client.Do(req)
	if err != nil {
		p.recorder.StreamFailed()
		http.Error(w, "upstream unreachable", http.StatusBadGateway)
		return
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		p.recorder.StreamFailed()
		http.Error(w, fmt.Sprintf("upstream status %d", resp.StatusCode), http.StatusBadGateway)
		return
	}

	header := w.Header()
	header.Set("Content-Type", "text/event-stream")
	header.Set("Cache-Control", "no-cache")
	header.Set("Connection", "keep-alive")
	w.WriteHeader(http.StatusOK)
	flusher.Flush()

	p.recorder.StreamOpened()
	defer p.recorder.StreamClosed()

	frame := &EventFrame{}
	started := time.Now()
	scanner := bufio.NewScanner(resp.Body)
	scanner.Buffer(make([]byte, 0, 32*1024), 1<<20)

	for scanner.Scan() {
		line := scanner.Text()
		if _, err := fmt.Fprintf(w, "%s\n", line); err != nil {
			return
		}
		if frame.Feed(line) {
			p.recorder.Event(frame.Event, frame.Data.Len(), time.Since(started))
			frame.Reset()
			started = time.Now()
			flusher.Flush()
		}
	}
}
