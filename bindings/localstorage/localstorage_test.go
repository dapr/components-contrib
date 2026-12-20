/*
Copyright 2021 The Dapr Authors
Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at
    http://www.apache.org/licenses/LICENSE-2.0
Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package localstorage

import (
	"encoding/json"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/dapr/components-contrib/bindings"
	"github.com/dapr/components-contrib/metadata"
	"github.com/dapr/kit/logger"
)

func TestParseMetadata(t *testing.T) {
	m := bindings.Metadata{}
	path := "/files"
	if runtime.GOOS == "windows" {
		path = "C:\\files"
	}
	m.Properties = map[string]string{"rootPath": path}
	localStorage := NewLocalStorage(logger.NewLogger("test")).(*LocalStorage)
	meta, err := localStorage.parseMetadata(m)
	require.NoError(t, err)
	assert.Equal(t, path, meta.RootPath)
}

func TestParseMetadataFromTemp(t *testing.T) {
	// Resolve symlinks in the temp dir (e.g. /var -> /private/var on macOS), as validateRootPath does
	tempDir, err := filepath.EvalSymlinks(os.TempDir())
	require.NoError(t, err)

	absPath := "/files"
	if runtime.GOOS == "windows" {
		absPath = "C:\\files"
	}

	tests := []struct {
		name     string
		props    map[string]string
		wantRes  string
		wantErr  string
		fromTemp bool
	}{
		{name: "fromTemp false keeps rootPath", props: map[string]string{"rootPath": absPath, "fromTemp": "false"}, wantRes: absPath},
		{name: "relative path", props: map[string]string{"rootPath": "dapr", "fromTemp": "true"}, wantRes: filepath.Join(tempDir, "dapr"), fromTemp: true},
		{name: "nested relative path", props: map[string]string{"rootPath": filepath.Join("dapr", "app"), "fromTemp": "true"}, wantRes: filepath.Join(tempDir, "dapr", "app"), fromTemp: true},
		{name: "empty rootPath", props: map[string]string{"rootPath": "", "fromTemp": "true"}, wantErr: "must not be empty"},
		{name: "missing rootPath", props: map[string]string{"fromTemp": "true"}, wantErr: "must not be empty"},
		{name: "absolute rootPath", props: map[string]string{"rootPath": absPath, "fromTemp": "true"}, wantErr: "must be a relative path"},
		{name: "rootPath escaping temp dir", props: map[string]string{"rootPath": filepath.Join("..", "dapr"), "fromTemp": "true"}, wantErr: "must be a relative path"},
		{name: "rootPath escaping temp dir after cleaning", props: map[string]string{"rootPath": filepath.Join("dapr", "..", "..", "dapr"), "fromTemp": "true"}, wantErr: "must be a relative path"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			localStorage := NewLocalStorage(logger.NewLogger("test")).(*LocalStorage)
			meta, err := localStorage.parseMetadata(bindings.Metadata{Base: metadata.Base{Properties: tt.props}})
			if tt.wantErr != "" {
				require.Error(t, err)
				require.ErrorContains(t, err, tt.wantErr)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.wantRes, meta.RootPath)
			assert.Equal(t, tt.fromTemp, meta.FromTemp)
		})
	}
}

func TestParseMetadataFromTempSymlink(t *testing.T) {
	// Use a custom temporary directory so the test controls what is inside it
	base := t.TempDir()
	tempDir := filepath.Join(base, "tmp")
	outsideDir := filepath.Join(base, "outside")
	require.NoError(t, os.MkdirAll(filepath.Join(tempDir, "inside"), 0o777))
	require.NoError(t, os.MkdirAll(outsideDir, 0o777))
	setTempDir(t, tempDir)

	// Symlinks require extra privileges on Windows
	if err := os.Symlink(outsideDir, filepath.Join(tempDir, "escape")); err != nil {
		t.Skipf("unable to create symlink: %v", err)
	}
	require.NoError(t, os.Symlink(filepath.Join(tempDir, "inside"), filepath.Join(tempDir, "internal")))

	realTempDir, err := filepath.EvalSymlinks(tempDir)
	require.NoError(t, err)

	localStorage := NewLocalStorage(logger.NewLogger("test")).(*LocalStorage)
	parse := func(rootPath string) (*Metadata, error) {
		return localStorage.parseMetadata(bindings.Metadata{Base: metadata.Base{Properties: map[string]string{"rootPath": rootPath, "fromTemp": "true"}}})
	}

	t.Run("symlink pointing outside the temp dir is rejected", func(t *testing.T) {
		_, err := parse("escape")
		require.ErrorContains(t, err, "must resolve to a path inside the temporary directory")
	})

	t.Run("subfolder of symlink pointing outside the temp dir is rejected", func(t *testing.T) {
		_, err := parse(filepath.Join("escape", "sub"))
		require.ErrorContains(t, err, "must resolve to a path inside the temporary directory")
	})

	t.Run("symlink pointing inside the temp dir is allowed", func(t *testing.T) {
		meta, err := parse("internal")
		require.NoError(t, err)
		assert.Equal(t, filepath.Join(realTempDir, "inside"), meta.RootPath)
	})
}

func TestFromTempTempDirResolution(t *testing.T) {
	t.Run("temp dir that does not exist yet", func(t *testing.T) {
		tempDir := filepath.Join(t.TempDir(), "does", "not", "exist")
		setTempDir(t, tempDir)

		ls := NewLocalStorage(logger.NewLogger("test")).(*LocalStorage)
		err := ls.Init(t.Context(), bindings.Metadata{Base: metadata.Base{Properties: map[string]string{"rootPath": "dapr", "fromTemp": "true"}}})
		require.NoError(t, err)
		assert.DirExists(t, filepath.Join(tempDir, "dapr"))
	})

	t.Run("relative temp dir", func(t *testing.T) {
		if runtime.GOOS == "windows" {
			t.Skip("os.TempDir always returns an absolute path on Windows")
		}
		cwd := t.TempDir()
		t.Chdir(cwd)
		setTempDir(t, "tmp")

		ls := NewLocalStorage(logger.NewLogger("test")).(*LocalStorage)
		err := ls.Init(t.Context(), bindings.Metadata{Base: metadata.Base{Properties: map[string]string{"rootPath": "dapr", "fromTemp": "true"}}})
		require.NoError(t, err)
		assert.DirExists(t, filepath.Join(cwd, "tmp", "dapr"))
	})
}

func TestFromTempConfinement(t *testing.T) {
	base := t.TempDir()
	tempDir := filepath.Join(base, "tmp")
	outsideDir := filepath.Join(base, "outside")
	require.NoError(t, os.MkdirAll(tempDir, 0o777))
	require.NoError(t, os.MkdirAll(outsideDir, 0o777))
	setTempDir(t, tempDir)

	newBinding := func(t *testing.T) *LocalStorage {
		t.Helper()
		ls := NewLocalStorage(logger.NewLogger("test")).(*LocalStorage)
		err := ls.Init(t.Context(), bindings.Metadata{Base: metadata.Base{Properties: map[string]string{"rootPath": filepath.Join("a", "b"), "fromTemp": "true"}}})
		require.NoError(t, err)
		return ls
	}
	invoke := func(ls *LocalStorage, op bindings.OperationKind) error {
		_, err := ls.Invoke(t.Context(), &bindings.InvokeRequest{
			Operation: op,
			Data:      []byte("data"),
			Metadata:  map[string]string{"fileName": "file.txt"},
		})
		return err
	}

	t.Run("init creates nested directories", func(t *testing.T) {
		newBinding(t)
		assert.DirExists(t, filepath.Join(tempDir, "a", "b"))
	})

	t.Run("create recreates a removed root", func(t *testing.T) {
		ls := newBinding(t)
		require.NoError(t, os.RemoveAll(filepath.Join(tempDir, "a")))
		require.NoError(t, invoke(ls, bindings.CreateOperation))
		assert.FileExists(t, filepath.Join(tempDir, "a", "b", "file.txt"))
		require.NoError(t, invoke(ls, bindings.GetOperation))
	})

	t.Run("operations do not follow a root replaced by a symlink that escapes the temp dir", func(t *testing.T) {
		ls := newBinding(t)

		// Simulates a path component replaced by a symlink after Init
		require.NoError(t, os.RemoveAll(filepath.Join(tempDir, "a")))
		if err := os.Symlink(outsideDir, filepath.Join(tempDir, "a")); err != nil {
			t.Skipf("unable to create symlink: %v", err)
		}
		require.NoError(t, os.MkdirAll(filepath.Join(outsideDir, "b"), 0o777))
		require.NoError(t, os.WriteFile(filepath.Join(outsideDir, "b", "file.txt"), []byte("outside"), 0o600))

		require.Error(t, invoke(ls, bindings.GetOperation))
		require.Error(t, invoke(ls, bindings.CreateOperation))
		require.Error(t, invoke(ls, bindings.DeleteOperation))
		raw, err := os.ReadFile(filepath.Join(outsideDir, "b", "file.txt"))
		require.NoError(t, err)
		assert.Equal(t, "outside", string(raw))
	})
}

// setTempDir makes os.TempDir return dir for the duration of the test.
func setTempDir(t *testing.T, dir string) {
	t.Setenv("TMPDIR", dir) // Unix
	t.Setenv("TMP", dir)    // Windows
	t.Setenv("TEMP", dir)   // Windows
}

func TestGetComponentMetadata(t *testing.T) {
	localStorage := NewLocalStorage(logger.NewLogger("test")).(*LocalStorage)
	md := localStorage.GetComponentMetadata()
	assert.Contains(t, md, "rootPath")
	assert.Contains(t, md, "fromTemp")
}

func TestValidateRootPath(t *testing.T) {
	// Get the current working directory
	cwd, err := os.Getwd()
	require.NoError(t, err)

	// Set up some things in the FS
	tmpDir := t.TempDir()
	require.NoError(t, os.MkdirAll(filepath.Join(tmpDir, "aaa/bbb"), 0o755))
	require.NoError(t, os.MkdirAll(filepath.Join(tmpDir, "aaa/ccc"), 0o755))
	require.NoError(t, os.MkdirAll(filepath.Join(tmpDir, "zzz/aaa"), 0o755))
	require.NoError(t, os.MkdirAll(filepath.Join(tmpDir, "notgood"), 0o755))
	require.NoError(t, os.Symlink(filepath.Join(tmpDir, "aaa/bbb"), filepath.Join(tmpDir, "zzz/link")))
	require.NoError(t, os.Symlink(filepath.Join(tmpDir, "notgood"), filepath.Join(tmpDir, "aaa/notgood")))
	f, err := os.Create(filepath.Join(tmpDir, "aaa/file"))
	require.NoError(t, err)
	require.NoError(t, f.Close())

	rootDir := "/"
	if runtime.GOOS == "windows" {
		rootDir = "C:\\"
	}

	// Set the list of disallowed paths to some locations that don't exist
	// This is because the list contains folders that otherwise are resolved as symlinks in some OS's (like macOS)
	oldDisallowedRootPaths := disallowedRootPaths
	disallowedRootPaths = []string{
		// Explicitly set both the Linux and Windows formats
		"/notgood",
		"C:\\notgood",
		filepath.Join(joinWithMustEvalSymlinks(tmpDir), "notgood"),
	}
	defer func() {
		disallowedRootPaths = oldDisallowedRootPaths
	}()

	tests := []struct {
		name     string
		rootPath string
		wantRes  string
		// String that will be matched in the error
		// If no error is expected, set this to an empty string
		wantErr string
	}{
		{name: "empty", rootPath: "", wantErr: "must not be empty"},
		{name: "relative path 1", rootPath: "path", wantRes: filepath.Join(cwd, "path")},
		{name: "relative path 2", rootPath: filepath.Clean("../path"), wantRes: filepath.Join(cwd, "..", "path")},
		{name: "existing path 1", rootPath: filepath.Join(tmpDir, "aaa/bbb"), wantRes: joinWithMustEvalSymlinks(tmpDir, "aaa/bbb")},
		{name: "existing path 2", rootPath: filepath.Join(tmpDir, "zzz/aaa"), wantRes: joinWithMustEvalSymlinks(tmpDir, "zzz/aaa")},
		{name: "path does not exist 1", rootPath: filepath.Join(tmpDir, "zzz/foo"), wantRes: filepath.Join(joinWithMustEvalSymlinks(tmpDir, "zzz"), "foo")},
		{name: "path does not exist 1", rootPath: filepath.Join(tmpDir, "zzz/aaa/deep/deep"), wantRes: filepath.Join(joinWithMustEvalSymlinks(tmpDir, "zzz/aaa"), "deep/deep")},
		{name: "resolve symlinks", rootPath: filepath.Join(tmpDir, "zzz/link"), wantRes: joinWithMustEvalSymlinks(tmpDir, "aaa/bbb")},
		{name: "resolve symlinks subfolder", rootPath: filepath.Join(tmpDir, "zzz/link/sub"), wantRes: filepath.Join(joinWithMustEvalSymlinks(tmpDir, "aaa/bbb"), "sub")},
		{name: "file", rootPath: filepath.Join(tmpDir, "aaa/file"), wantErr: "not a directory"},
		{name: "file in higher level", rootPath: filepath.Join(tmpDir, "aaa/file/2"), wantErr: "not a directory"},
		{name: "disallowed path 1", rootPath: filepath.Join(rootDir, "notgood"), wantErr: "disallowed location"},
		{name: "disallowed path 1 subfolder", rootPath: filepath.Join(rootDir, "notgood", "foo"), wantErr: "disallowed location"},
		{name: "disallowed path 2", rootPath: filepath.Join(tmpDir, "notgood"), wantErr: "disallowed location"},
		{name: "disallowed path 2 subfolder", rootPath: filepath.Join(tmpDir, "notgood", "foo"), wantErr: "disallowed location"},
		{name: "symlink to disallowed path", rootPath: filepath.Join(tmpDir, "aaa/notgood"), wantErr: "disallowed location"},
		{name: "symlink to disallowed path subfolder", rootPath: filepath.Join(tmpDir, "aaa/notgood/foo"), wantErr: "disallowed location"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			res, err := validateRootPath(tt.rootPath)
			if tt.wantErr != "" {
				require.Error(t, err)
				require.ErrorContains(t, err, tt.wantErr)
			} else {
				require.NoError(t, err)
			}
			require.Equal(t, tt.wantRes, res)
		})
	}
}

func TestOperations(t *testing.T) {
	ls := newTestLocalStorage(t)
	rootPath := ls.metadata.RootPath

	// Names that point above the root, or are absolute, map to a path inside the root.
	type file struct {
		name string
		rel  string
	}
	files := []file{
		{name: "a.txt", rel: "a.txt"},
		{name: "nested/dir/b.txt", rel: filepath.Join("nested", "dir", "b.txt")},
		{name: "../c.txt", rel: "c.txt"},
		{name: "/d.txt", rel: "d.txt"},
		{name: "/../f.txt", rel: "f.txt"},
	}
	if runtime.GOOS == "windows" {
		files = append(files,
			file{name: `C:\e.txt`, rel: "e.txt"},
			file{name: `\..\..\g.txt`, rel: "g.txt"},
		)
	}
	want := make([]string, 0, len(files))
	for _, f := range files {
		res, err := invoke(t, ls, bindings.CreateOperation, f.name, []byte("data "+f.name))
		require.NoError(t, err)
		var created createResponse
		require.NoError(t, json.Unmarshal(res.Data, &created))
		assert.Equal(t, f.rel, created.FileName)

		b, err := os.ReadFile(filepath.Join(rootPath, f.rel))
		require.NoError(t, err)
		assert.Equal(t, "data "+f.name, string(b))

		res, err = invoke(t, ls, bindings.GetOperation, f.name, nil)
		require.NoError(t, err)
		assert.Equal(t, "data "+f.name, string(res.Data))

		want = append(want, filepath.Join(rootPath, f.rel))
	}

	res, err := invoke(t, ls, bindings.ListOperation, "", nil)
	require.NoError(t, err)
	var listed []string
	require.NoError(t, json.Unmarshal(res.Data, &listed))
	assert.ElementsMatch(t, want, listed)

	res, err = invoke(t, ls, bindings.ListOperation, "nested", nil)
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(res.Data, &listed))
	assert.Equal(t, []string{filepath.Join(rootPath, "nested", "dir", "b.txt")}, listed)

	for _, f := range files {
		_, err = invoke(t, ls, bindings.DeleteOperation, f.name, nil)
		require.NoError(t, err)
		assert.NoFileExists(t, filepath.Join(rootPath, f.rel))

		_, err = invoke(t, ls, bindings.GetOperation, f.name, nil)
		require.ErrorContains(t, err, "file not found")
	}

	// The root directory is created again if it is removed after Init.
	require.NoError(t, os.RemoveAll(rootPath))
	_, err = invoke(t, ls, bindings.CreateOperation, "a.txt", []byte("again"))
	require.NoError(t, err)
	assert.FileExists(t, filepath.Join(rootPath, "a.txt"))
}

func TestSymlinkOutsideRoot(t *testing.T) {
	outside := joinWithMustEvalSymlinks(t.TempDir())
	require.NoError(t, os.WriteFile(filepath.Join(outside, "file.txt"), []byte("outside"), 0o600))

	ls := newTestLocalStorage(t)
	rootPath := ls.metadata.RootPath
	rel, err := filepath.Rel(rootPath, outside)
	require.NoError(t, err)
	links := []struct{ name, target string }{
		{name: "abs", target: outside},
		{name: "rel", target: rel},
	}
	for _, l := range links {
		require.NoError(t, os.Symlink(l.target, filepath.Join(rootPath, l.name)))
	}

	for _, l := range links {
		_, err = invoke(t, ls, bindings.CreateOperation, l.name+"/new.txt", []byte("data"))
		require.Error(t, err, l.name)
		_, err = invoke(t, ls, bindings.GetOperation, l.name+"/file.txt", nil)
		require.Error(t, err, l.name)
		_, err = invoke(t, ls, bindings.DeleteOperation, l.name+"/file.txt", nil)
		require.Error(t, err, l.name)
		_, err = invoke(t, ls, bindings.ListOperation, l.name, nil)
		require.Error(t, err, l.name)
	}

	// Listing the root returns the links as entries without following them.
	res, err := invoke(t, ls, bindings.ListOperation, "", nil)
	require.NoError(t, err)
	var listed []string
	require.NoError(t, json.Unmarshal(res.Data, &listed))
	assert.Equal(t, []string{filepath.Join(rootPath, "abs"), filepath.Join(rootPath, "rel")}, listed)

	b, err := os.ReadFile(filepath.Join(outside, "file.txt"))
	require.NoError(t, err)
	assert.Equal(t, "outside", string(b))
	assert.NoFileExists(t, filepath.Join(outside, "new.txt"))
}

func TestListSkipsUnreadableDirectory(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("directory permission bits are not enforced on Windows")
	}
	if os.Geteuid() == 0 {
		t.Skip("root can read every directory")
	}

	ls := newTestLocalStorage(t)
	rootPath := ls.metadata.RootPath
	_, err := invoke(t, ls, bindings.CreateOperation, "a.txt", []byte("data"))
	require.NoError(t, err)
	// The directory is empty, so it can be removed without its own permissions.
	require.NoError(t, os.Mkdir(filepath.Join(rootPath, "locked"), 0))

	res, err := invoke(t, ls, bindings.ListOperation, "", nil)
	require.NoError(t, err)
	var listed []string
	require.NoError(t, json.Unmarshal(res.Data, &listed))
	assert.Equal(t, []string{filepath.Join(rootPath, "a.txt")}, listed)

	// Listing the unreadable directory itself still fails.
	_, err = invoke(t, ls, bindings.ListOperation, "locked", nil)
	require.ErrorIs(t, err, fs.ErrPermission)
}

func newTestLocalStorage(t *testing.T) *LocalStorage {
	t.Helper()
	ls := NewLocalStorage(logger.NewLogger("test")).(*LocalStorage)
	m := bindings.Metadata{}
	m.Properties = map[string]string{"rootPath": t.TempDir()}
	require.NoError(t, ls.Init(t.Context(), m))
	t.Cleanup(func() { assert.NoError(t, ls.Close()) })
	return ls
}

func invoke(t *testing.T, ls *LocalStorage, op bindings.OperationKind, fileName string, data []byte) (*bindings.InvokeResponse, error) {
	t.Helper()
	return ls.Invoke(t.Context(), &bindings.InvokeRequest{
		Operation: op,
		Data:      data,
		Metadata:  map[string]string{fileNameMetadataKey: fileName},
	})
}

func joinWithMustEvalSymlinks(v ...string) string {
	r, err := filepath.EvalSymlinks(filepath.Join(v...))
	if err != nil {
		panic(err)
	}
	return r
}
