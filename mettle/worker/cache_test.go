package worker

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const testCacheKey = "abcdef0123456789"

func TestCacheIsolatedFromStoredFile(t *testing.T) {
	work := t.TempDir()
	c := newCache(t.TempDir(), []string{"third_party/"}, nil)
	src := filepath.Join(work, "third_party", "blob")
	require.NoError(t, os.MkdirAll(filepath.Dir(src), 0755))
	require.NoError(t, os.WriteFile(src, []byte("original"), 0444))

	c.Store(work, src, testCacheKey)
	require.True(t, c.Contains(testCacheKey))

	// An action making its input writable and modifying it must not affect the cache.
	require.NoError(t, os.Chmod(src, 0644))
	require.NoError(t, os.WriteFile(src, []byte("tampered"), 0644))

	dest := filepath.Join(work, "out")
	require.NoError(t, c.Retrieve(testCacheKey, dest, 0444))
	b, err := os.ReadFile(dest)
	require.NoError(t, err)
	assert.Equal(t, "original", string(b))
}

func TestCacheIsolatedFromRetrievedFile(t *testing.T) {
	work := t.TempDir()
	c := newCache(t.TempDir(), []string{"third_party/"}, nil)
	src := filepath.Join(work, "third_party", "blob")
	require.NoError(t, os.MkdirAll(filepath.Dir(src), 0755))
	require.NoError(t, os.WriteFile(src, []byte("original"), 0444))
	c.Store(work, src, testCacheKey)

	first := filepath.Join(work, "first")
	require.NoError(t, c.Retrieve(testCacheKey, first, 0444))
	require.NoError(t, os.Chmod(first, 0644))
	require.NoError(t, os.WriteFile(first, []byte("tampered"), 0644))

	second := filepath.Join(work, "second")
	require.NoError(t, c.Retrieve(testCacheKey, second, 0444))
	b, err := os.ReadFile(second)
	require.NoError(t, err)
	assert.Equal(t, "original", string(b))
}

func TestCacheRetrieveAppliesMode(t *testing.T) {
	work := t.TempDir()
	c := newCache(t.TempDir(), []string{"third_party/"}, nil)
	src := filepath.Join(work, "third_party", "blob")
	require.NoError(t, os.MkdirAll(filepath.Dir(src), 0755))
	require.NoError(t, os.WriteFile(src, []byte("data"), 0444))
	c.Store(work, src, testCacheKey)

	for _, mode := range []os.FileMode{0555, 0444} {
		dest := filepath.Join(work, mode.String())
		require.NoError(t, c.Retrieve(testCacheKey, dest, mode))
		info, err := os.Stat(dest)
		require.NoError(t, err)
		assert.Equal(t, mode, info.Mode().Perm())
	}
}

func TestCacheRetrieveMissing(t *testing.T) {
	c := newCache(t.TempDir(), nil, nil)
	assert.False(t, c.Contains(testCacheKey))
	assert.True(t, os.IsNotExist(c.Retrieve(testCacheKey, filepath.Join(t.TempDir(), "x"), 0444)))
}

func TestCacheStoreSkipsUnmatchedPaths(t *testing.T) {
	work := t.TempDir()
	c := newCache(t.TempDir(), []string{"third_party/"}, nil)
	src := filepath.Join(work, "src", "blob")
	require.NoError(t, os.MkdirAll(filepath.Dir(src), 0755))
	require.NoError(t, os.WriteFile(src, []byte("data"), 0444))
	c.Store(work, src, testCacheKey)
	assert.False(t, c.Contains(testCacheKey))
}
