package main

import (
	"encoding/binary"
	"encoding/json"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"sync"
)

type Version struct {
	Counter uint64 `json:"counter"`
	Writer  string `json:"writer"`
}

func newer(a, b Version) bool {
	return a.Counter > b.Counter || a.Counter == b.Counter && a.Writer > b.Writer
}

type Record struct {
	Key     string  `json:"key"`
	Value   string  `json:"value,omitempty"`
	Deleted bool    `json:"deleted,omitempty"`
	Version Version `json:"version"`
}
type Store struct {
	mu     sync.RWMutex
	file   *os.File
	data   map[string]Record
	failed bool
}

func OpenStore(path string) (*Store, error) {
	f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return nil, err
	}
	s := &Store{file: f, data: map[string]Record{}}
	if err = s.recover(); err != nil {
		f.Close()
		return nil, err
	}
	return s, nil
}
func (s *Store) recover() error {
	var offset int64
	for {
		var h [8]byte
		_, err := io.ReadFull(s.file, h[:])
		if err == io.EOF {
			break
		}
		if err == io.ErrUnexpectedEOF {
			if err = s.file.Truncate(offset); err != nil {
				return err
			}
			break
		}
		if err != nil {
			return err
		}
		size := binary.BigEndian.Uint32(h[:4])
		if size == 0 || size > 4<<20 {
			return fmt.Errorf("invalid WAL frame at %d", offset)
		}
		b := make([]byte, size)
		if _, err = io.ReadFull(s.file, b); err == io.EOF || err == io.ErrUnexpectedEOF {
			if err = s.file.Truncate(offset); err != nil {
				return err
			}
			break
		} else if err != nil {
			return err
		}
		if crc32.ChecksumIEEE(b) != binary.BigEndian.Uint32(h[4:]) {
			return fmt.Errorf("WAL checksum mismatch at %d", offset)
		}
		var r Record
		if err = json.Unmarshal(b, &r); err != nil {
			return err
		}
		old, ok := s.data[r.Key]
		if !ok || newer(r.Version, old.Version) {
			s.data[r.Key] = r
		}
		offset += int64(8 + size)
	}
	_, err := s.file.Seek(0, io.SeekEnd)
	return err
}
func (s *Store) Get(key string) (Record, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	r, ok := s.data[key]
	return r, ok
}
func (s *Store) Snapshot() []Record {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]Record, 0, len(s.data))
	for _, r := range s.data {
		out = append(out, r)
	}
	return out
}
func (s *Store) Put(r Record) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.failed {
		return fmt.Errorf("WAL failed; restart node")
	}
	old, ok := s.data[r.Key]
	if ok && !newer(r.Version, old.Version) {
		return nil
	}
	b, err := json.Marshal(r)
	if err != nil {
		return err
	}
	if len(b) > 4<<20 {
		return fmt.Errorf("record too large")
	}
	frame := make([]byte, 8+len(b))
	binary.BigEndian.PutUint32(frame[:4], uint32(len(b)))
	binary.BigEndian.PutUint32(frame[4:8], crc32.ChecksumIEEE(b))
	copy(frame[8:], b)
	if _, err = s.file.Write(frame); err == nil {
		err = s.file.Sync()
	}
	if err != nil {
		s.failed = true
		return err
	}
	s.data[r.Key] = r
	return nil
}
func (s *Store) Close() error { s.mu.Lock(); defer s.mu.Unlock(); return s.file.Close() }
