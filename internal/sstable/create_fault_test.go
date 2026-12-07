package sstable

import (
	"errors"
	"io"
	"testing"
)

func TestCreateFaults(t *testing.T) {
	errInjected := errors.New("injected failure")

	tests := []struct {
		name           string
		configure      func(*faultFS)
		wantErr        error
		wantCorrupt    bool
		wantTemp       bool
		wantFinal      bool
		forbiddenCalls []string
	}{
		{
			name:           "stat directory",
			configure:      func(f *faultFS) { f.statErr = errInjected },
			wantErr:        errInjected,
			forbiddenCalls: []string{"create", "file.write", "rename", "syncdir"},
		},
		{
			name:           "create temporary file",
			configure:      func(f *faultFS) { f.createErr = errInjected },
			wantErr:        errInjected,
			forbiddenCalls: []string{"file.write", "rename", "syncdir"},
		},
		{
			name:           "write data",
			configure:      func(f *faultFS) { f.writeErr = errInjected },
			wantErr:        errInjected,
			wantTemp:       true,
			forbiddenCalls: []string{"file.sync", "open", "rename", "syncdir"},
		},
		{
			name:           "short write",
			configure:      func(f *faultFS) { f.shortWrite = true },
			wantErr:        io.ErrShortWrite,
			wantTemp:       true,
			forbiddenCalls: []string{"file.sync", "open", "rename", "syncdir"},
		},
		{
			name:           "write block length",
			configure:      func(f *faultFS) { f.writeAtErr = errInjected },
			wantErr:        errInjected,
			wantTemp:       true,
			forbiddenCalls: []string{"file.sync", "open", "rename", "syncdir"},
		},
		{
			name:           "short write block length",
			configure:      func(f *faultFS) { f.shortWriteAt = true },
			wantErr:        io.ErrShortWrite,
			wantTemp:       true,
			forbiddenCalls: []string{"file.sync", "open", "rename", "syncdir"},
		},
		{
			name:           "read block for checksum",
			configure:      func(f *faultFS) { f.readAtErr = errInjected },
			wantErr:        errInjected,
			wantTemp:       true,
			forbiddenCalls: []string{"file.sync", "open", "rename", "syncdir"},
		},
		{
			name:           "seek after block",
			configure:      func(f *faultFS) { f.seekErr = errInjected },
			wantErr:        errInjected,
			wantTemp:       true,
			forbiddenCalls: []string{"file.sync", "open", "rename", "syncdir"},
		},
		{
			name:           "sync temporary file",
			configure:      func(f *faultFS) { f.syncErr = errInjected },
			wantErr:        errInjected,
			wantTemp:       true,
			forbiddenCalls: []string{"open", "rename", "syncdir"},
		},
		{
			name:           "open for validation",
			configure:      func(f *faultFS) { f.openErr = errInjected },
			wantErr:        errInjected,
			wantTemp:       true,
			forbiddenCalls: []string{"rename", "syncdir"},
		},
		{
			name:           "read back validation",
			configure:      func(f *faultFS) { f.readAtErrOnRead = errInjected },
			wantCorrupt:    true,
			wantTemp:       true,
			forbiddenCalls: []string{"rename", "syncdir"},
		},
		{
			name:           "short read back validation",
			configure:      func(f *faultFS) { f.shortReadAtOnRead = true },
			wantCorrupt:    true,
			wantTemp:       true,
			forbiddenCalls: []string{"rename", "syncdir"},
		},
		{
			name:           "close validation handle",
			configure:      func(f *faultFS) { f.closeErr = errInjected },
			wantErr:        errInjected,
			wantTemp:       true,
			forbiddenCalls: []string{"rename", "syncdir"},
		},
		{
			name:           "close temporary write handle",
			configure:      func(f *faultFS) { f.writeCloseErr = errInjected },
			wantErr:        errInjected,
			wantTemp:       true,
			forbiddenCalls: []string{"rename", "syncdir"},
		},
		{
			name:           "rename",
			configure:      func(f *faultFS) { f.renameErr = errInjected },
			wantErr:        errInjected,
			wantTemp:       true,
			forbiddenCalls: []string{"syncdir"},
		},
		{
			name:        "sync directory",
			configure:   func(f *faultFS) { f.syncDirErr = errInjected },
			wantErr:     errInjected,
			wantFinal:   true,
			wantTemp:    false,
			wantCorrupt: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fsys, dir := newFaultTestFS(t)
			tt.configure(fsys)

			_, err := Create(
				fsys,
				dir,
				CreationOptions{ID: 17, SourceWALSegmentID: 3},
				sliceEntries([]Entry{putEntry(1, "a", "value")}),
			)
			if err == nil {
				t.Fatal("Create succeeded, want a failure")
			}
			if tt.wantErr != nil && !errors.Is(err, tt.wantErr) {
				t.Fatalf("Create error %v, want %v", err, tt.wantErr)
			}
			if tt.wantCorrupt && !errors.Is(err, ErrCorrupt) {
				t.Fatalf("Create error %v, want ErrCorrupt", err)
			}

			realFS := fsys.FS
			tempPath := tempTablePath(t, dir, 17)
			finalPath := finalTablePath(t, dir, 17)
			if tt.wantTemp {
				requireExists(t, realFS, tempPath)
			} else {
				requireNotExist(t, realFS, tempPath)
			}
			if tt.wantFinal {
				requireExists(t, realFS, finalPath)
			} else {
				requireNotExist(t, realFS, finalPath)
			}

			// Failed creation must never clean up its artifacts: the temporary
			// file or final-named orphan is diagnostic evidence.
			requireNoCall(t, fsys.calls, "remove")
			for _, call := range tt.forbiddenCalls {
				requireNoCall(t, fsys.calls, call)
			}

			if tt.name == "sync directory" {
				metadata, validateErr := ValidateFile(realFS, finalPath, nil)
				if validateErr != nil {
					t.Fatalf("ValidateFile after SyncDir failure: %v", validateErr)
				}
				if metadata.ID != 17 {
					t.Fatalf("validated ID %d, want 17", metadata.ID)
				}
			}
		})
	}
}

func TestCreateDurableCallOrder(t *testing.T) {
	fsys, dir := newFaultTestFS(t)

	metadata, err := Create(
		fsys,
		dir,
		CreationOptions{ID: 17, SourceWALSegmentID: 3},
		sliceEntries([]Entry{putEntry(1, "a", "value")}),
	)
	if err != nil {
		t.Fatalf("Create: %v", err)
	}

	// Directory authority must be established before the namespace change;
	// the namespace change must be durable before success is reported.
	requireCallOrder(t, fsys.calls, "stat", "create", "file.write", "file.sync", "open", "file.close", "rename", "syncdir")
	requireNoCall(t, fsys.calls, "remove")

	last := len(fsys.calls) - 1
	if fsys.calls[last] != "syncdir" {
		t.Fatalf("last filesystem call is %q, want syncdir", fsys.calls[last])
	}
	if fsys.calls[last-1] != "rename" {
		t.Fatalf("second-to-last filesystem call is %q, want rename", fsys.calls[last-1])
	}

	finalPath := finalTablePath(t, dir, 17)
	validated, err := ValidateFile(fsys.FS, finalPath, &metadata)
	if err != nil {
		t.Fatalf("ValidateFile after successful Create: %v", err)
	}
	if !validated.Equal(metadata) {
		t.Fatalf("validated metadata %+v does not equal created metadata %+v", validated, metadata)
	}
}

func TestCreateSyncDirFailureRetainsFinalOrphan(t *testing.T) {
	fsys, dir := newFaultTestFS(t)
	errInjected := errors.New("injected SyncDir failure")
	fsys.syncDirErr = errInjected

	_, err := Create(
		fsys,
		dir,
		CreationOptions{ID: 17, SourceWALSegmentID: 3},
		sliceEntries([]Entry{putEntry(1, "a", "value")}),
	)
	if !errors.Is(err, errInjected) {
		t.Fatalf("Create = %v, want %v", err, errInjected)
	}

	requireNotExist(t, fsys.FS, tempTablePath(t, dir, 17))
	finalPath := finalTablePath(t, dir, 17)
	requireExists(t, fsys.FS, finalPath)
	requireNoCall(t, fsys.calls, "remove")

	// The final-named file is a complete orphan even though publication
	// durability failed. A later recovery scan may validate and remove or
	// adopt it, but Create itself must not delete it.
	if _, err := ValidateFile(fsys.FS, finalPath, nil); err != nil {
		t.Fatalf("ValidateFile(orphan): %v", err)
	}
}
