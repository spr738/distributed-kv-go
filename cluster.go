package main

import (
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

type Node struct {
	ID          string
	Peers       []Peer
	Ring        *Ring
	Store       *Store
	Replication int
	Client      *http.Client
}

func NewNode(id string, peers []Peer, store *Store, replication int) (*Node, error) {
	ring, err := NewRing(peers, 128)
	if err != nil {
		return nil, err
	}
	found := false
	for _, p := range peers {
		if p.ID == id {
			found = true
		}
	}
	if !found || replication < 1 || replication > len(peers) {
		return nil, fmt.Errorf("invalid node configuration")
	}
	return &Node{id, peers, ring, store, replication, &http.Client{Timeout: 2 * time.Second}}, nil
}
func (n *Node) rpc(peer Peer, path string, input any, output any) error {
	b, err := json.Marshal(input)
	if err != nil {
		return err
	}
	req, err := http.NewRequest("POST", peer.URL+path, bytes.NewReader(b))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := n.Client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		return fmt.Errorf("peer %s returned %d", peer.ID, resp.StatusCode)
	}
	return json.NewDecoder(io.LimitReader(resp.Body, 32<<20)).Decode(output)
}

type readResult struct {
	Record Record `json:"record"`
	Found  bool   `json:"found"`
}
type outcome struct {
	peer   Peer
	result readResult
	err    error
}

func (n *Node) readPeer(p Peer, key string) (readResult, error) {
	if p.ID == n.ID {
		r, ok := n.Store.Get(key)
		return readResult{r, ok}, nil
	}
	var out readResult
	err := n.rpc(p, "/internal/read", key, &out)
	return out, err
}
func (n *Node) writePeer(p Peer, r Record) error {
	if p.ID == n.ID {
		return n.Store.Put(r)
	}
	var out map[string]any
	return n.rpc(p, "/internal/write", r, &out)
}
func (n *Node) read(key string) (Record, bool, []outcome, error) {
	peers := n.Ring.Replicas(key, n.Replication)
	ch := make(chan outcome, len(peers))
	for _, p := range peers {
		go func(p Peer) { r, e := n.readPeer(p, key); ch <- outcome{p, r, e} }(p)
	}
	var best Record
	found := false
	ok := 0
	var results []outcome
	for range peers {
		x := <-ch
		results = append(results, x)
		if x.err == nil {
			ok++
			if x.result.Found && (!found || newer(x.result.Record.Version, best.Version)) {
				best = x.result.Record
				found = true
			}
		}
	}
	if ok < len(peers)/2+1 {
		return Record{}, false, results, fmt.Errorf("read quorum unavailable")
	}
	return best, found, results, nil
}
func (n *Node) Get(key string) (Record, bool, error) {
	best, found, results, err := n.read(key)
	if err != nil {
		return Record{}, false, err
	}
	if found {
		// Repair reachable stale replicas without delaying the client response.
		for _, x := range results {
			if x.err == nil && (!x.result.Found || newer(best.Version, x.result.Record.Version)) {
				go func(p Peer) { _ = n.writePeer(p, best) }(x.peer)
			}
		}
	}
	return best, found && !best.Deleted, nil
}
func (n *Node) Write(key, value string, deleted bool) (Record, error) {
	best, found, _, err := n.read(key)
	if err != nil {
		return Record{}, err
	}
	var counter uint64
	if found {
		counter = best.Version.Counter
	}
	if counter == ^uint64(0) {
		return Record{}, fmt.Errorf("version exhausted")
	}
	var random [12]byte
	if _, err = rand.Read(random[:]); err != nil {
		return Record{}, err
	}
	r := Record{Key: key, Value: value, Deleted: deleted, Version: Version{counter + 1, n.ID + "-" + hex.EncodeToString(random[:])}}
	peers := n.Ring.Replicas(key, n.Replication)
	ch := make(chan error, len(peers))
	for _, p := range peers {
		go func(p Peer) { ch <- n.writePeer(p, r) }(p)
	}
	success := 0
	for range peers {
		if <-ch == nil {
			success++
		}
	}
	if success < len(peers)/2+1 {
		return r, fmt.Errorf("write quorum unavailable; outcome may be partial")
	}
	return r, nil
}

// SyncFrom pulls records for this node's ranges from reachable peers.
func (n *Node) SyncFrom(p Peer) error {
	var records []Record
	if err := n.rpc(p, "/internal/snapshot", nil, &records); err != nil {
		return err
	}
	for _, r := range records {
		for _, owner := range n.Ring.Replicas(r.Key, n.Replication) {
			if owner.ID == n.ID {
				if err := n.Store.Put(r); err != nil {
					return err
				}
				break
			}
		}
	}
	return nil
}
func (n *Node) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	reply := func(status int, v any) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_ = json.NewEncoder(w).Encode(v)
	}
	decode := func(v any) bool { return json.NewDecoder(http.MaxBytesReader(w, r.Body, 2<<20)).Decode(v) == nil }
	if r.URL.Path == "/health" && r.Method == "GET" {
		reply(200, map[string]string{"node": n.ID, "status": "ok"})
		return
	}
	if strings.HasPrefix(r.URL.Path, "/internal/") && r.Method == "POST" {
		switch r.URL.Path {
		case "/internal/read":
			var key string
			if !decode(&key) {
				reply(400, "invalid key")
				return
			}
			rec, ok := n.Store.Get(key)
			reply(200, readResult{rec, ok})
		case "/internal/write":
			var rec Record
			if !decode(&rec) || rec.Key == "" {
				reply(400, "invalid record")
				return
			}
			if err := n.Store.Put(rec); err != nil {
				reply(500, err.Error())
				return
			}
			reply(200, map[string]bool{"ok": true})
		case "/internal/snapshot":
			reply(200, n.Store.Snapshot())
		default:
			reply(404, "not found")
		}
		return
	}
	if !strings.HasPrefix(r.URL.Path, "/v1/keys/") {
		reply(404, "not found")
		return
	}
	key := strings.TrimPrefix(r.URL.Path, "/v1/keys/")
	if key == "" || len(key) > 256 || strings.Contains(key, "/") {
		reply(400, "invalid key")
		return
	}
	switch r.Method {
	case "GET":
		rec, ok, err := n.Get(key)
		if err != nil {
			reply(503, err.Error())
			return
		}
		if !ok {
			reply(404, "not found")
			return
		}
		reply(200, rec)
	case "PUT", "DELETE":
		var body struct {
			Value string `json:"value"`
		}
		if r.Method == "PUT" && !decode(&body) {
			reply(400, "invalid body")
			return
		}
		rec, err := n.Write(key, body.Value, r.Method == "DELETE")
		if err != nil {
			reply(503, err.Error())
			return
		}
		reply(200, rec)
	default:
		reply(405, "method not allowed")
	}
}
