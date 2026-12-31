// Package cache stores immutable, checksummed representations in a disk LRU.
// Each atomic file contains its own index record, so restart needs no separately
// committed index.
//
// The pods of one node share a directory. It is the truth, and each process's
// index only a copy of it: a lookup the index cannot answer tries the file, a
// write first catches up with what the others stored and evicted, and an eviction
// asks the file when it was last used. They need no lock between them. A file
// appears complete, by rename; every read checks its hash; and one evicted while it
// is being read stays readable.
package cache

import (
	"container/heap"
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

// A value is written to a tempPrefix file first. One untouched for staleWrite
// belongs to a process that died, or to a request that has timed out since. A
// younger one may be another process's write, and counts against the budget.
const (
	tempPrefix = ".bundle-"
	staleWrite = 2 * time.Minute
)

// readBufs hold what verify reads. Its reads are large for the same reason:
// most bundles then need one or two, not one per 32 KiB.
var readBufs = sync.Pool{New: func() any { b := make([]byte, 1<<20); return &b }}

var ErrDisabled = errors.New("cache: persistence disabled")
var ErrCorrupt = errors.New("cache: corrupt entry")
var ErrPinned = errors.New("cache: capacity is pinned by active readers")

type Cache struct {
	dir      string
	maxBytes int64
	// writing is held to list the directory and to add files to it. mu guards what
	// follows, and is not held while the directory is read: on a network volume
	// that can take a while, and hits need mu. Whoever takes both takes writing
	// first.
	writing  sync.Mutex
	mu       sync.Mutex
	entries  map[string]*entry // by file name
	total    int64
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
		// Discard only legacy unindexed data here; sync drops the uncommitted
		// files that nobody is writing any more.
		if strings.HasSuffix(name, ".scb1gz") {
			if err := c.remove(name); err != nil {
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
		if errors.Is(err, os.ErrNotExist) {
			continue // another process evicted it since the listing
		}
		if err != nil {
			if !errors.Is(err, ErrCorrupt) {
				return nil, err
			}
			slog.Warn("discarding corrupt bundle cache entry", "file", name, "err", err)
			if err := c.remove(name); err != nil {
				return nil, err
			}
			continue
		}
		c.addLocked(name, e)
	}
	pending, err := c.sync()
	if err != nil {
		return nil, err
	}
	if err := c.evictLocked(pending); err != nil && !errors.Is(err, ErrPinned) {
		return nil, err
	}
	return c, nil
}

// sync brings the index in line with the directory, which other processes change
// too, and returns the bytes of the writes in flight, theirs and ours. The caller
// holds writing.
//
// It takes the names only: a full cache has tens of thousands of files, and a look
// at each one made every write take several times as long. When others last used a
// file is evictLocked's question, for the few it is about to remove.
func (c *Cache) sync() (pending int64, err error) {
	dir, err := os.Open(c.dir)
	if err != nil {
		return 0, err
	}
	files, err := dir.ReadDir(-1)
	dir.Close()
	if err != nil {
		return 0, err
	}
	present := make(map[string]bool, len(files))
	for _, file := range files {
		name := file.Name()
		if file.IsDir() {
			continue
		}
		if strings.HasSuffix(name, ".bundle") {
			present[name] = true
			continue
		}
		if !strings.HasPrefix(name, tempPrefix) {
			continue
		}
		info, err := file.Info()
		if err != nil {
			logUnreadable(name, err)
			continue
		}
		if time.Since(info.ModTime()) < staleWrite {
			pending += info.Size()
		} else if err := c.remove(name); err != nil {
			return 0, err
		}
	}

	var unknown []string
	c.mu.Lock()
	for name := range present {
		if c.entries[name] == nil {
			unknown = append(unknown, name)
		}
	}
	for name, e := range c.entries {
		// What a reader here still has open takes up space until it is closed.
		if !present[name] && e.readers == 0 {
			delete(c.entries, name)
			c.total -= e.Size
		}
	}
	c.mu.Unlock()
	for _, name := range unknown {
		e, err := c.peek(name)
		if err != nil {
			logUnreadable(name, err)
			continue
		}
		c.mu.Lock()
		c.addLocked(name, e)
		c.mu.Unlock()
	}
	return pending, nil
}

// logUnreadable reports a file that a write skips: another process's file must not
// make every write here fail. One that has just gone is no error, and peek has
// dealt with a corrupt one.
func logUnreadable(name string, err error) {
	if !errors.Is(err, os.ErrNotExist) && !errors.Is(err, ErrCorrupt) {
		slog.Error("cannot read a file in the bundle cache", "file", name, "err", err)
	}
}

// peek reads the index record of a file that another process stored. The payload
// is checked by Open.
func (c *Cache) peek(name string) (*entry, error) {
	f, err := os.Open(filepath.Join(c.dir, name))
	if err != nil {
		return nil, err
	}
	defer f.Close()
	e, err := readEntry(f)
	if err == nil && fileFor(e.Key) != name {
		err = ErrCorrupt
	}
	if errors.Is(err, ErrCorrupt) {
		slog.Warn("discarding corrupt bundle cache entry", "file", name, "err", err)
		if removeErr := c.remove(name); removeErr != nil {
			return nil, removeErr
		}
	}
	return e, err
}

// addLocked indexes e, unless the file is indexed already, and returns its entry.
func (c *Cache) addLocked(name string, e *entry) *entry {
	if old := c.entries[name]; old != nil {
		return old
	}
	c.entries[name] = e
	c.total += e.Size
	return e
}

// remove deletes a file that another process may have deleted already.
func (c *Cache) remove(name string) error {
	err := os.Remove(filepath.Join(c.dir, name))
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	return err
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

// readEntry reads a file's index record and leaves f at the payload.
func readEntry(f *os.File) (*entry, error) {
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
	e.lastUsed = fi.ModTime()
	return &e, nil
}

func verify(f *os.File) (*entry, error) {
	e, err := readEntry(f)
	if err != nil {
		return nil, err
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
	return e, nil
}

// Open checks integrity before returning a seekable, payload-only file view.
// A missing key is os.ErrNotExist; corruption and IO failures are explicit.
func (c *Cache) Open(key string) (*Reader, error) {
	if !c.enabled() {
		return nil, os.ErrNotExist
	}
	name := fileFor(key)
	c.mu.Lock()
	e := c.entries[name]
	if e == nil {
		// Another process may have stored it since the last write here.
		c.mu.Unlock()
		stored, err := c.peek(name)
		if err != nil {
			return nil, err
		}
		c.mu.Lock()
		e = c.addLocked(name, stored)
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
	path := filepath.Join(c.dir, name)
	f, checked, err := inspect(path)
	if err != nil {
		c.mu.Lock()
		defer c.mu.Unlock()
		e.readers--
		if errors.Is(err, ErrCorrupt) || errors.Is(err, os.ErrNotExist) {
			// Another reader may have dropped the same entry already.
			if c.entries[name] == e {
				if removeErr := c.remove(name); removeErr != nil {
					return nil, removeErr
				}
				delete(c.entries, name)
				c.total -= e.Size
			}
		}
		return nil, err
	}
	now := time.Now()
	// Evicted by another process since it was opened: f still reads it.
	if err := os.Chtimes(path, now, now); err != nil && !errors.Is(err, os.ErrNotExist) {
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
// bytes are reserved first, so writes in flight stay inside the byte budget. That
// holds between processes too, but for a write another one reserves at the same
// moment.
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
	name := fileFor(key)
	f, err := c.reserve(name, e)
	if f == nil {
		return err == nil, err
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

	c.writing.Lock()
	defer c.writing.Unlock()
	c.mu.Lock()
	defer c.mu.Unlock()
	// The same value may have been written by another caller meanwhile.
	if found, err := c.storedLocked(name, e); found {
		return err == nil, err
	}
	if err := os.Rename(tmp, filepath.Join(c.dir, name)); err != nil {
		return false, err
	}
	c.addLocked(name, e)
	return true, nil
}

// storedLocked reports whether e is stored already. The same key always denotes
// the same bytes: never replace an open file.
func (c *Cache) storedLocked(name string, e *entry) (bool, error) {
	old := c.entries[name]
	if old != nil && old.Hash != e.Hash {
		return true, errors.New("cache: immutable key collision")
	}
	return old != nil, nil
}

// reserve makes room for e, beside the writes in flight, and creates the temporary
// file for it. The file is given its size at once: that is the reservation, and
// every process sees it. If e is stored already, there is no file and no error.
func (c *Cache) reserve(name string, e *entry) (*os.File, error) {
	c.writing.Lock()
	defer c.writing.Unlock()
	pending, err := c.sync()
	if err != nil {
		return nil, err
	}
	c.mu.Lock()
	found, err := c.storedLocked(name, e)
	if !found {
		err = c.evictLocked(pending + e.Size)
	}
	c.mu.Unlock()
	if found || err != nil {
		return nil, err
	}
	f, err := os.CreateTemp(c.dir, tempPrefix)
	if err != nil {
		return nil, err
	}
	if err := f.Truncate(e.Size); err != nil {
		f.Close()
		os.Remove(f.Name())
		return nil, err
	}
	return f, nil
}

// evictLocked drops the least recently used entries until incoming more bytes
// fit the budget.
func (c *Cache) evictLocked(incoming int64) error {
	idle := make(byUse, 0, len(c.entries))
	available := c.maxBytes - c.total
	for _, e := range c.entries {
		if e.readers == 0 {
			idle = append(idle, e)
			available += e.Size
		}
	}
	if available < incoming || (len(c.entries) >= maxEntries && len(idle) == 0) {
		return ErrPinned
	}
	heap.Init(&idle)
	for len(idle) > 0 && (c.total+incoming > c.maxBytes || len(c.entries) >= maxEntries) {
		e := idle[0]
		name := fileFor(e.Key)
		// Every hit touches its file, and another process may have had one since.
		if info, err := os.Stat(filepath.Join(c.dir, name)); err == nil && info.ModTime().After(e.lastUsed) {
			e.lastUsed = info.ModTime()
			heap.Fix(&idle, 0)
			continue
		}
		if err := c.remove(name); err != nil {
			return err
		}
		heap.Pop(&idle)
		delete(c.entries, name)
		c.total -= e.Size
	}
	return nil
}

// byUse is a heap of entries with the least recently used one on top.
type byUse []*entry

func (h byUse) Len() int           { return len(h) }
func (h byUse) Less(i, j int) bool { return h[i].lastUsed.Before(h[j].lastUsed) }
func (h byUse) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *byUse) Push(e any)        { *h = append(*h, e.(*entry)) }
func (h *byUse) Pop() any {
	last := len(*h) - 1
	e := (*h)[last]
	*h = (*h)[:last]
	return e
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

// Bytes is the payload in the directory as of this process's last write or start.
func (c *Cache) Bytes() int64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.total
}
