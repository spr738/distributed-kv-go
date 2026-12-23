package main

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
)

type testCluster struct {
	nodes   []*Node
	servers []*httptest.Server
	down    []*atomic.Bool
}

func cluster(t testing.TB) *testCluster {
	t.Helper()
	c := &testCluster{}
	var peers []Peer
	for i := 0; i < 3; i++ {
		down := &atomic.Bool{}
		c.down = append(c.down, down)
		server := httptest.NewUnstartedServer(nil)
		c.servers = append(c.servers, server)
		peers = append(peers, Peer{fmt.Sprintf("n%d", i), "http://" + server.Listener.Addr().String()})
	}
	for i := 0; i < 3; i++ {
		store, err := OpenStore(filepath.Join(t.TempDir(), fmt.Sprintf("n%d.wal", i)))
		if err != nil {
			t.Fatal(err)
		}
		n, err := NewNode(peers[i].ID, peers, store, 3)
		if err != nil {
			t.Fatal(err)
		}
		c.nodes = append(c.nodes, n)
		down := c.down[i]
		c.servers[i].Config.Handler = http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if down.Load() {
				http.Error(w, "offline", 503)
				return
			}
			n.ServeHTTP(w, r)
		})
		c.servers[i].Start()
	}
	t.Cleanup(func() {
		for _, s := range c.servers {
			s.Close()
		}
		for _, n := range c.nodes {
			n.Store.Close()
		}
	})
	return c
}
func TestRing(t *testing.T) {
	peers := []Peer{{"a", "http://a"}, {"b", "http://b"}, {"c", "http://c"}}
	r, err := NewRing(peers, 128)
	if err != nil {
		t.Fatal(err)
	}
	counts := map[string]int{}
	for i := 0; i < 1000; i++ {
		owners := r.Replicas(fmt.Sprint(i), 3)
		if len(owners) != 3 || owners[0].ID == owners[1].ID {
			t.Fatal(owners)
		}
		counts[owners[0].ID]++
	}
	if len(counts) != 3 {
		t.Fatal(counts)
	}
}
func TestQuorumAndRepair(t *testing.T) {
	c := cluster(t)
	if _, err := c.nodes[0].Write("item", "one", false); err != nil {
		t.Fatal(err)
	}
	c.down[2].Store(true)
	if _, err := c.nodes[0].Write("item", "two", false); err != nil {
		t.Fatal(err)
	}
	c.down[2].Store(false)
	if err := c.nodes[2].SyncFrom(c.nodes[0].Peers[0]); err != nil {
		t.Fatal(err)
	}
	r, ok := c.nodes[2].Store.Get("item")
	if !ok || r.Value != "two" {
		t.Fatal(r)
	}
	c.down[1].Store(true)
	c.down[2].Store(true)
	if _, err := c.nodes[0].Write("item", "three", false); err == nil {
		t.Fatal("expected quorum error")
	}
	if _, err := c.nodes[0].Write("item", "", true); err == nil {
		t.Fatal("expected quorum error")
	}
}
func TestTombstone(t *testing.T) {
	c := cluster(t)
	if _, err := c.nodes[0].Write("k", "v", false); err != nil {
		t.Fatal(err)
	}
	if _, err := c.nodes[1].Write("k", "", true); err != nil {
		t.Fatal(err)
	}
	if _, ok, err := c.nodes[2].Get("k"); err != nil || ok {
		t.Fatal("delete not observed", err)
	}
}
func TestStoreRecovery(t *testing.T) {
	p := filepath.Join(t.TempDir(), "data.wal")
	s, err := OpenStore(p)
	if err != nil {
		t.Fatal(err)
	}
	rec := Record{Key: "k", Value: "v", Version: Version{1, "n"}}
	if err = s.Put(rec); err != nil {
		t.Fatal(err)
	}
	s.Close()
	f, err := os.OpenFile(p, os.O_APPEND|os.O_WRONLY, 0600)
	if err != nil {
		t.Fatal(err)
	}
	f.Write([]byte{0, 0, 0})
	f.Close()
	s, err = OpenStore(p)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	if got, ok := s.Get("k"); !ok || got != rec {
		t.Fatal(got)
	}
	if err = s.Put(Record{Key: "k", Value: "old", Version: Version{0, "a"}}); err != nil {
		t.Fatal(err)
	}
	if got, _ := s.Get("k"); got.Value != "v" {
		t.Fatal(got)
	}
}
func BenchmarkQuorum(b *testing.B) {
	c := cluster(b)
	b.Run("write", func(b *testing.B) {
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if _, err := c.nodes[0].Write("bench", "value", false); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("read", func(b *testing.B) {
		if _, err := c.nodes[0].Write("bench", "value", false); err != nil {
			b.Fatal(err)
		}
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			if _, _, err := c.nodes[0].Get("bench"); err != nil {
				b.Fatal(err)
			}
		}
	})
}
