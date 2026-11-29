package worker

import (
	"io"
	"os"
	"path"
	"path/filepath"
	"strings"
)

// A cache implements a filesystem-based blob cache.
// Since all the blobs are keyed by hash we don't have to worry about invalidation.
// Downloaded blobs are stored if their path matches a configured prefix or part; nothing is evicted.
// Files are always copied in and out (never linked) so actions cannot modify cache entries.
type cache struct {
	root     string
	prefixes []string
	parts    map[string]struct{}
}

// newCache returns a new cache instance.
func newCache(root string, prefixes, parts []string) *cache {
	c := &cache{
		root:     root,
		prefixes: prefixes,
		parts:    map[string]struct{}{},
	}
	for _, part := range parts {
		c.parts[part] = struct{}{}
	}
	return c
}

// Contains returns true if the cache has an entry for the given key.
func (c *cache) Contains(key string) bool {
	_, err := os.Stat(c.path(key))
	return err == nil
}

// Retrieve copies a blob from the cache to the given location.
func (c *cache) Retrieve(key, dest string, mode os.FileMode) error {
	return copyFile(c.path(key), dest, mode)
}

// RetrieveStream returns a file handle from the cache if it exists (or nil if not).
func (c *cache) RetrieveStream(key string) io.ReadCloser {
	f, err := os.Open(c.path(key))
	if err != nil {
		if !os.IsNotExist(err) {
			log.Warning("Failed to retrieve %s from cache: %s", key, err)
		}
		return nil
	}
	return f
}

// Store stores a blob into the cache if it matches any of the prefixes.
func (c *cache) Store(dir, src, key string) {
	if c.shouldStore(dir, src) {
		c.store(src, key)
	}
}

// StoreAny stores any one of the given files if they match any of the prefixes.
func (c *cache) StoreAny(dir string, files []fileNode, key string) {
	for _, file := range files {
		if c.shouldStore(dir, file.Name) {
			c.store(file.Name, key)
			return
		}
	}
}

// shouldStore returns true if the cache should store a file by this name.
func (c *cache) shouldStore(dir, src string) bool {
	if c == nil {
		return false
	}
	src = strings.TrimLeft(strings.TrimPrefix(src, dir), "/")
	for _, p := range c.prefixes {
		if strings.HasPrefix(src, p) {
			return true
		}
	}
	if len(c.parts) > 0 {
		for _, part := range strings.Split(src, string(filepath.Separator)) {
			if _, present := c.parts[part]; present {
				return true
			}
		}
	}
	return false
}

// store stores a single file into the cache.
func (c *cache) store(src, key string) {
	log.Debug("Storing blob %s (from %s) in local cache", key, src)
	dest := c.path(key)
	if _, err := os.Stat(dest); err == nil {
		log.Debug("Artifact %s already exists in cache, not storing", key)
		return
	}
	if err := c.storeAtomically(src, dest); err != nil {
		log.Warning("Failed to store %s in cache: %s", src, err)
	}
}

// storeAtomically copies src to a temporary file next to dest, then renames it into place
// so a partially written entry is never visible.
func (c *cache) storeAtomically(src, dest string) error {
	dir := path.Dir(dest)
	if err := os.MkdirAll(dir, os.ModeDir|0755); err != nil {
		return err
	}
	f, err := os.CreateTemp(dir, ".tmp-*")
	if err != nil {
		return err
	}
	defer f.Close()
	if err := copyInto(f, src, 0444); err != nil {
		os.Remove(f.Name())
		return err
	}
	if err := f.Close(); err != nil {
		os.Remove(f.Name())
		return err
	}
	if err := os.Rename(f.Name(), dest); err != nil {
		os.Remove(f.Name())
		return err
	}
	return nil
}

// copyFile copies src to dest, overwriting it if it exists, and sets the given mode on it.
func copyFile(src, dest string, mode os.FileMode) error {
	f, err := os.OpenFile(dest, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0644)
	if err != nil {
		return err
	}
	if err := copyInto(f, src, mode); err != nil {
		f.Close()
		return err
	}
	return f.Close()
}

// copyInto copies the contents of src into the already-open file and sets the given mode on it.
// The caller is responsible for closing the file.
func copyInto(f *os.File, src string, mode os.FileMode) error {
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	if _, err := io.Copy(f, in); err != nil {
		return err
	}
	return f.Chmod(mode)
}

// path returns the file path for a cache item
func (c *cache) path(key string) string {
	// Prepend an intermediate directory of a couple of chars to make it a bit more explorable
	return path.Join(c.root, string([]byte{key[0], key[1]}), key)
}
