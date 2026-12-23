package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"
)

func env(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}
func main() {
	id := flag.String("id", env("NODE_ID", "n1"), "node identifier")
	peersArg := flag.String("peers", env("PEERS", "n1=http://localhost:8080"), "comma-separated id=URL peers")
	data := flag.String("data", env("DATA_PATH", "data/node.wal"), "local WAL path")
	listen := flag.String("listen", env("LISTEN", ":8080"), "HTTP listen address")
	replicas := flag.Int("replicas", 3, "replication factor, capped to peer count")
	flag.Parse()
	var peers []Peer
	for _, part := range strings.Split(*peersArg, ",") {
		p := strings.SplitN(part, "=", 2)
		if len(p) != 2 || !strings.HasPrefix(p[1], "http://") {
			log.Fatal("invalid peer list")
		}
		peers = append(peers, Peer{p[0], strings.TrimRight(p[1], "/")})
	}
	if *replicas > len(peers) {
		*replicas = len(peers)
	}
	if err := os.MkdirAll(filepath.Dir(*data), 0755); err != nil {
		log.Fatal(err)
	}
	store, err := OpenStore(*data)
	if err != nil {
		log.Fatal(err)
	}
	node, err := NewNode(*id, peers, store, *replicas)
	if err != nil {
		log.Fatal(err)
	}
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		ticker := time.NewTicker(5 * time.Second)
		defer ticker.Stop()
		for {
			for _, p := range peers {
				if p.ID != *id {
					if err := node.SyncFrom(p); err != nil {
						log.Printf("sync %s: %v", p.ID, err)
					}
				}
			}
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
			}
		}
	}()
	server := &http.Server{Addr: *listen, Handler: node, ReadHeaderTimeout: 5 * time.Second}
	go func() {
		<-ctx.Done()
		stop, stopCancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer stopCancel()
		_ = server.Shutdown(stop)
	}()
	log.Printf("node %s listening on %s", *id, *listen)
	if err = server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		log.Print(err)
	}
	cancel()
	<-done
	if err = store.Close(); err != nil {
		fmt.Fprintln(os.Stderr, err)
	}
}
