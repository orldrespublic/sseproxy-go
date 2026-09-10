package main

import (
	"context"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"
)

func main() {
	listen := flag.String("listen", ":8080", "address to listen on")
	upstream := flag.String("upstream", "", "upstream event stream URL")
	statsPath := flag.String("stats", "", "write a stats snapshot to this file on shutdown")
	flag.Parse()

	if *upstream == "" {
		log.Fatal("missing required flag --upstream")
	}

	recorder := NewRecorder()
	proxy, err := NewProxy(*upstream, recorder)
	if err != nil {
		log.Fatalf("upstream: %v", err)
	}

	mux := http.NewServeMux()
	mux.Handle("/events", proxy)
	mux.HandleFunc("/stats", recorder.Handler)

	srv := &http.Server{
		Addr:              *listen,
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)

	go func() {
		log.Printf("listening on %s, upstream %s", *listen, *upstream)
		if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("serve: %v", err)
		}
	}()

	<-stop
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := srv.Shutdown(ctx); err != nil {
		log.Printf("shutdown: %v", err)
	}

	if *statsPath != "" {
		if err := recorder.WriteFile(*statsPath); err != nil {
			log.Printf("stats: %v", err)
		}
	}
}
