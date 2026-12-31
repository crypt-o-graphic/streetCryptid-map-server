// Package cache stores immutable, checksummed representations in a single-writer
// disk LRU. Each atomic file contains its own index record, so restart needs no
// separately committed index. Only the owning process may write this directory.
package cache

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// maxObjectBytes admits the largest stream: three SCB3 frames (SCB2 has two).
const maxObjectBytes = 3*(65*1024*1024+40) + 20
const maxEntries = 100000

// startupChecks is how many bundles New checks at once. The cache is a network
// volume, where one file at a time mostly waits for round trips. More than this
// was no faster there (tilesync's hashReads).
const startupChecks = 8

// readBufs hold what verify reads. Its reads are large for the same reason:
// most bundles then need one or two, not one per 32 KiB.
var readBufs = sync.Pool{New: func() any { b := make([]byte, 1<<20); return &b }}

var ErrDisabled = errors.New("cache: persistence disabled")
var ErrCorrupt = errors.New("cache: corrupt entry")
var ErrPinned = errors.New("cache: capacity is pinned by active readers")

type Cache struct {
	dir      string
	maxBytes int64
	mu       sync.Mutex
	entries  map[string]*entry
	total    int64
	pending  int64 // bytes reserved by writes that have not been indexed yet
	inflight map[string]*call
}

type entry struct {
	Key      string `json:"key"`
	Size     int64  `json:"size"`
	Hash     string `json:"sha256"`
	lastUsed time.Time
	offset   int64
	readers  int
}

type call struct {
	wg   sync.WaitGroup
	data []byte
	err  error
}

// Reader owns an open, verified file. Eviction cannot invalidate this handle.
type Reader struct {
	*io.SectionReader
	file      *os.File
	closeOnce sync.Once
	closeErr  error
	release   func()
}

func (r *Reader) Close() error {
	r.closeOnce.Do(func() {
		r.closeErr = r.file.Close()
		r.release()
	})
	return r.closeErr
}

func New(dir string, maxBytes int64) (*Cache, error) {
	c := &Cache{dir: dir, maxBytes: maxBytes, entries: make(map[string]*entry), inflight: make(map[string]*call)}
	if !c.enabled() {
		return c, nil
	}
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	files, err := os.ReadDir(dir)
	if err != nil {
		return nil, err
	}
	var names []string
	for _, file := range files {
		name := file.Name()
		if file.IsDir() {
			continue
		}
		// Discard only this cache's uncommitted files and legacy unindexed data.
		if strings.HasPrefix(name, ".bundle-") || strings.HasSuffix(name, ".scb1gz") {
			if err := os.Remove(filepath.Join(dir, name)); err != nil {
				return nil, err
			}
			continue
		}
		if strings.HasSuffix(name, ".bundle") {
			names = append(names, name)
		}
	}
	for i, r := range checkAll(dir, names) {
		name, e, err := names[i], r.entry, r.err
		if err != nil {
			if !errors.Is(err, ErrCorrupt) {
				return nil, err
			}
			slog.Warn("discarding corrupt bundle cache entry", "file", name, "err", err)
			if err := os.Remove(filepath.Join(dir, name)); err != nil {
				return nil, err
			}
			continue
		}
		c.entries[e.Key] = e
		c.total += e.Size
	}
	if err := c.evictLocked(0); err != nil {
		return nil, err
	}
	return c, nil
}

type checked struct {
	entry *entry
	err   error
}

// checkAll verifies the named files, startupChecks at a time, and returns the
// results in the order of names.
func checkAll(dir string, names []string) []checked {
	results := make([]checked, len(names))
	var next atomic.Int64
	var wg sync.WaitGroup
	for range min(startupChecks, len(names)) {
		wg.Go(func() {
			for i := int(next.Add(1)) - 1; i < len(names); i = int(next.Add(1)) - 1 {
				f, e, err := inspect(filepath.Join(dir, names[i]))
				if err == nil {
					err = f.Close()
				}
				results[i] = checked{e, err}
			}
		})
	}
	wg.Wait()
	return results
}

func (c *Cache) enabled() bool { return c.dir != "" && c.maxBytes > 0 }
func fileFor(key string) string {
	sum := sha256.Sum256([]byte(key))
	return hex.EncodeToString(sum[:]) + ".bundle"
}

func inspect(path string) (*os.File, *entry, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, nil, err
	}
	e, err := verify(f)
	if err != nil {
		f.Close()
		return nil, nil, err
	}
	if filepath.Base(path) != fileFor(e.Key) {
		f.Close()
		return nil, nil, ErrCorrupt
	}
	return f, e, nil
}

func verify(f *os.File) (*entry, error) {
	fi, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if !fi.Mode().IsRegular() {
		return nil, ErrCorrupt
	}
	var header [8]byte
	if _, err := io.ReadFull(f, header[:]); err != nil {
		return nil, fmt.Errorf("%w: header: %v", ErrCorrupt, err)
	}
	n := binary.BigEndian.Uint32(header[4:])
	if string(header[:4]) != "SCC1" || n == 0 || n > 4096 {
		return nil, ErrCorrupt
	}
	raw := make([]byte, n)
	if _, err := io.ReadFull(f, raw); err != nil {
		return nil, fmt.Errorf("%w: metadata: %v", ErrCorrupt, err)
	}
	var e entry
	if err := json.Unmarshal(raw, &e); err != nil {
		return nil, ErrCorrupt
	}
	e.offset = 8 + int64(n)
	if e.Key == "" || e.Size < 0 || e.Size > maxObjectBytes || fi.Size() != e.offset+e.Size {
		return nil, ErrCorrupt
	}
	h := sha256.New()
	buf := readBufs.Get().(*[]byte)
	defer readBufs.Put(buf)
	// Only the Reader: File.WriteTo would ignore buf and read 32 KiB at a time.
	if _, err := io.CopyBuffer(h, struct{ io.Reader }{f}, *buf); err != nil {
		return nil, err
	}
	if hex.EncodeToString(h.Sum(nil)) != e.Hash {
		return nil, ErrCorrupt
	}
	e.lastUsed = fi.ModTime()
	return &e, nil
}

// Open checks integrity before returning a seekable, payload-only file view.
// A missing key is os.ErrNotExist; corruption and IO failures are explicit.
func (c *Cache) Open(key string) (*Reader, error) {
	if !c.enabled() {
		return nil, os.ErrNotExist
	}
	c.mu.Lock()
	e := c.entries[key]
	if e == nil {
		c.mu.Unlock()
		return nil, os.ErrNotExist
	}
	// Pinned before the lock is dropped, so eviction cannot take the file while
	// it is hashed. The hash runs unlocked: it reads the whole object, and under
	// the lock every other hit and every write waited behind it.
	e.readers++
	c.mu.Unlock()
	unpin := func() {
		c.mu.Lock()
		defer c.mu.Unlock()
		e.readers--
	}
	path := filepath.Join(c.dir, fileFor(key))
	f, checked, err := inspect(path)
	if err != nil {
		c.mu.Lock()
		defer c.mu.Unlock()
		e.readers--
		if errors.Is(err, ErrCorrupt) || errors.Is(err, os.ErrNotExist) {
			// Another reader may have dropped the same entry already.
			if c.entries[key] == e {
				if removeErr := os.Remove(path); removeErr != nil && !errors.Is(removeErr, os.ErrNotExist) {
					return nil, removeErr
				}
				delete(c.entries, key)
				c.total -= e.Size
			}
		}
		return nil, err
	}
	now := time.Now()
	if err := os.Chtimes(path, now, now); err != nil {
		f.Close()
		unpin()
		return nil, err
	}
	c.mu.Lock()
	e.lastUsed = now
	c.mu.Unlock()
	return &Reader{SectionReader: io.NewSectionReader(f, checked.offset, checked.Size), file: f, release: unpin}, nil
}

// Get is for stage reuse; HTTP cache hits should use Open instead.
func (c *Cache) Get(key string) ([]byte, bool) {
	f, err := c.Open(key)
	if err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			slog.Error("bundle cache read failed", "err", err)
		}
		return nil, false
	}
	defer f.Close()
	data, err := io.ReadAll(f)
	if err != nil {
		slog.Error("bundle cache read failed", "err", err)
		return nil, false
	}
	return data, true
}

// Put commits a complete immutable value, syncing before the atomic rename.
// Oversized objects and disabled persistence are intentionally not stored.
func (c *Cache) Put(key string, data []byte) error {
	_, err := c.PutParts(key, [][]byte{data})
	return err
}

// PutParts is Put for a value held as consecutive pieces, so a caller need not
// join them. stored is false when the value was intentionally not stored.
//
// The file is written and synced without the lock: builds run in parallel, and
// one large write under the lock stalled every other write and every hit. Its
// bytes are reserved first, so writes in flight stay inside the byte budget.
func (c *Cache) PutParts(key string, parts [][]byte) (stored bool, err error) {
	var size int64
	for _, p := range parts {
		size += int64(len(p))
	}
	if !c.enabled() || size > c.maxBytes {
		return false, nil
	}
	if size > maxObjectBytes || key == "" {
		return false, errors.New("cache: invalid object")
	}
	h := sha256.New()
	for _, p := range parts {
		h.Write(p)
	}
	e := &entry{Key: key, Size: size, Hash: hex.EncodeToString(h.Sum(nil)), lastUsed: time.Now()}
	meta, err := json.Marshal(e)
	if err != nil {
		return false, err
	}
	if len(meta) > 4096 {
		return false, errors.New("cache: key too long")
	}
	// Same namespace always denotes the same bytes, never replace an open file.
	exists := func() (bool, error) {
		if old := c.entries[key]; old != nil {
			if old.Hash != e.Hash {
				return true, errors.New("cache: immutable key collision")
			}
			return true, nil
		}
		return false, nil
	}
	c.mu.Lock()
	if found, err := exists(); found {
		c.mu.Unlock()
		return err == nil, err
	}
	if err := c.evictLocked(e.Size); err != nil {
		c.mu.Unlock()
		return false, err
	}
	c.pending += e.Size
	c.mu.Unlock()
	reserved := true
	defer func() {
		if reserved {
			c.mu.Lock()
			c.pending -= e.Size
			c.mu.Unlock()
		}
	}()

	f, err := os.CreateTemp(c.dir, ".bundle-")
	if err != nil {
		return false, err
	}
	tmp := f.Name()
	defer func() {
		if err := os.Remove(tmp); err != nil && !errors.Is(err, os.ErrNotExist) {
			slog.Error("cache temporary cleanup failed", "err", err)
		}
	}()
	var header [8]byte
	copy(header[:], "SCC1")
	binary.BigEndian.PutUint32(header[4:], uint32(len(meta)))
	_, err = f.Write(header[:])
	if err == nil {
		_, err = f.Write(meta)
	}
	for _, p := range parts {
		if err == nil {
			_, err = f.Write(p)
		}
	}
	if err == nil {
		err = f.Sync()
	}
	closeErr := f.Close()
	if err != nil {
		return false, err
	}
	if closeErr != nil {
		return false, closeErr
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	c.pending -= e.Size
	reserved = false
	// The same value may have been written by another caller meanwhile.
	if found, err := exists(); found {
		return err == nil, err
	}
	if err := os.Rename(tmp, filepath.Join(c.dir, fileFor(key))); err != nil {
		return false, err
	}
	c.entries[key] = e
	c.total += e.Size
	return true, nil
}

func (c *Cache) evictLocked(incoming int64) error {
	all := make([]*entry, 0, len(c.entries))
	available := c.maxBytes - c.total - c.pending
	for _, e := range c.entries {
		if e.readers == 0 {
			all = append(all, e)
			available += e.Size
		}
	}
	if available < incoming || (len(c.entries) >= maxEntries && len(all) == 0) {
		return ErrPinned
	}
	sort.Slice(all, func(i, j int) bool { return all[i].lastUsed.Before(all[j].lastUsed) })
	for _, e := range all {
		if c.total+c.pending+incoming <= c.maxBytes && len(c.entries) < maxEntries {
			break
		}
		if err := os.Remove(filepath.Join(c.dir, fileFor(e.Key))); err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
		delete(c.entries, e.Key)
		c.total -= e.Size
	}
	return nil
}

func (c *Cache) Do(key string, build func() ([]byte, error)) ([]byte, error) {
	c.mu.Lock()
	if cl, ok := c.inflight[key]; ok {
		c.mu.Unlock()
		cl.wg.Wait()
		return cl.data, cl.err
	}
	cl := &call{}
	cl.wg.Add(1)
	c.inflight[key] = cl
	c.mu.Unlock()
	defer func() {
		panicked := recover()
		if panicked != nil {
			cl.err = errors.New("cache: build panicked")
		}
		c.mu.Lock()
		delete(c.inflight, key)
		c.mu.Unlock()
		cl.wg.Done()
		if panicked != nil {
			panic(panicked)
		}
	}()
	cl.data, cl.err = build()
	return cl.data, cl.err
}

func (c *Cache) Bytes() int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.total
}
