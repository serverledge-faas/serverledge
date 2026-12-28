//go:build linux

package main

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestExtract(t *testing.T) {
	var plain, compressed bytes.Buffer
	z := gzip.NewWriter(&compressed)
	w := tar.NewWriter(io.MultiWriter(&plain, z))
	for _, f := range []struct {
		tar.Header
		content string
	}{
		{tar.Header{Name: "./", Typeflag: tar.TypeDir, Mode: 0700}, ""},
		{tar.Header{Name: "./a.py", Mode: 0644}, "old"},
		{tar.Header{Name: "a.py", Mode: 0644}, "a"},
		{tar.Header{Name: "no/parent/run.sh", Mode: 0755}, "b"},
		{tar.Header{Name: "../../out", Mode: 0644}, "c"},
		{tar.Header{Name: "link", Typeflag: tar.TypeSymlink, Linkname: "a.py"}, ""},
		{tar.Header{Name: "hard", Typeflag: tar.TypeLink, Linkname: "a.py"}, ""},
	} {
		f.Size = int64(len(f.content))
		require.NoError(t, w.WriteHeader(&f.Header))
		_, err := io.WriteString(w, f.content)
		require.NoError(t, err)
	}
	require.NoError(t, w.Close())
	require.NoError(t, z.Close())

	for name, archive := range map[string][]byte{"plain": plain.Bytes(), "gzip": compressed.Bytes()} {
		t.Run(name, func(t *testing.T) {
			dir := t.TempDir()
			// as on a disk, zeros follow the archive
			disk := io.MultiReader(bytes.NewReader(archive), bytes.NewReader(make([]byte, 4096)))
			require.NoError(t, extract(disk, dir))
			for file, want := range map[string]string{"a.py": "a", "no/parent/run.sh": "b", "out": "c", "link": "a", "hard": "a"} {
				got, err := os.ReadFile(filepath.Join(dir, file))
				assert.NoError(t, err)
				assert.Equal(t, want, string(got), file)
			}
			info, err := os.Stat(filepath.Join(dir, "no/parent/run.sh"))
			require.NoError(t, err)
			assert.Equal(t, os.FileMode(0755), info.Mode())
		})
	}
}

func TestExtractEmptyDisk(t *testing.T) {
	assert.NoError(t, extract(bytes.NewReader(make([]byte, 512)), t.TempDir()))
}
