package coord

import (
    "encoding/json"
    "errors"
    "os"
    "path/filepath"
    "sync"

    bolt "go.etcd.io/bbolt"
    "example.com/mariana/internal/api"
)

var (
    bucketTables = []byte("tables")
)

type metaStore struct {
    mu sync.Mutex
    db *bolt.DB
}

func openMetaStore(path string) (*metaStore, error) {
    if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil { return nil, err }
    db, err := bolt.Open(path, 0o644, nil)
    if err != nil { return nil, err }
    err = db.Update(func(tx *bolt.Tx) error {
        if _, err := tx.CreateBucketIfNotExists(bucketTables); err != nil { return err }
        return nil
    })
    if err != nil { _ = db.Close(); return nil, err }
    return &metaStore{db: db}, nil
}

func (s *metaStore) close() error { return s.db.Close() }

func (s *metaStore) saveTable(t api.TableSchema) error {
    s.mu.Lock(); defer s.mu.Unlock()
    return s.db.Update(func(tx *bolt.Tx) error {
        b := tx.Bucket(bucketTables)
        bs, err := json.Marshal(t)
        if err != nil { return err }
        return b.Put([]byte(t.Name), bs)
    })
}

func (s *metaStore) loadTables() (map[string]api.TableSchema, error) {
    out := map[string]api.TableSchema{}
    err := s.db.View(func(tx *bolt.Tx) error {
        b := tx.Bucket(bucketTables)
        if b == nil { return errors.New("tables bucket missing") }
        return b.ForEach(func(k, v []byte) error {
            var ts api.TableSchema
            if err := json.Unmarshal(v, &ts); err != nil { return err }
            out[string(k)] = ts
            return nil
        })
    })
    return out, err
}

