// Package dbdir defines the Phase 1 database directory layout. Open prepares
// the layout for the Engine, which then recovers it. Initialize creates the
// layout only in a genuinely empty directory; tests use it to set up a fresh
// database.
package dbdir

import (
	"errors"
	"fmt"
	"io/fs"
	"path"
	"path/filepath"
	"slices"
	"strings"

	"github.com/vedantsahu06/raftkv/internal/filesystem"
	"github.com/vedantsahu06/raftkv/internal/kverr"
)

const (
	// WALDirName is the WAL segment directory under the database root.
	WALDirName = "wal"

	// SSTablesDirName is the SSTable directory under the database root.
	SSTablesDirName = "sst"

	// ManifestDirName is the Manifest directory under the database root.
	ManifestDirName = "manifest"
)

// Layout is the fixed Phase 1 database directory layout.
type Layout struct {
	Root     string
	WAL      string
	SSTables string
	Manifest string
}

// LayoutFor returns the layout rooted at root.
func LayoutFor(root string) Layout {
	root = filepath.Clean(root)
	return Layout{
		Root:     root,
		WAL:      filepath.Join(root, WALDirName),
		SSTables: filepath.Join(root, SSTablesDirName),
		Manifest: filepath.Join(root, ManifestDirName),
	}
}

// Directories returns the three component directories.
func (l Layout) Directories() []string {
	return []string{l.WAL, l.SSTables, l.Manifest}
}

// Artifact is one existing directory entry that is not part of an empty
// database. Path is slash-separated and relative to the database root.
type Artifact struct {
	Path  string
	IsDir bool
}

// Inventory is the set of existing artifacts under a database root.
type Inventory struct {
	Artifacts []Artifact
}

// Empty reports whether no artifacts were observed.
func (i Inventory) Empty() bool {
	return len(i.Artifacts) == 0
}

// ExistingArtifactsError reports that a database directory contains files that
// would require recovery. It unwraps to kverr.ErrRecoveryRequired.
type ExistingArtifactsError struct {
	Root      string
	Artifacts []Artifact
}

func (e *ExistingArtifactsError) Error() string {
	const displayLimit = 5
	names := make([]string, 0, min(len(e.Artifacts), displayLimit))
	for _, artifact := range e.Artifacts {
		if len(names) == displayLimit {
			break
		}
		names = append(names, artifact.Path)
	}
	if len(e.Artifacts) > displayLimit {
		names = append(names, fmt.Sprintf("... and %d more", len(e.Artifacts)-displayLimit))
	}
	return fmt.Sprintf(
		"raftkv: database directory %q contains existing artifacts (%s); recovery is not implemented",
		e.Root,
		strings.Join(names, ", "),
	)
}

// Unwrap returns kverr.ErrRecoveryRequired.
func (e *ExistingArtifactsError) Unwrap() error {
	return kverr.ErrRecoveryRequired
}

// Inspect reports the artifacts under root. A missing root is empty. A root that
// is not a directory is an invalid-argument error.
func Inspect(fsys filesystem.FS, root string) (Inventory, error) {
	root = filepath.Clean(root)
	var inventory Inventory

	info, err := fsys.Stat(root)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return inventory, nil
		}
		return inventory, fmt.Errorf("inspect database directory %q: %w", root, err)
	}
	if !info.IsDir() {
		return inventory, fmt.Errorf("%w: database path %q is not a directory", kverr.ErrInvalidArgument, root)
	}

	entries, err := fsys.ReadDir(root)
	if err != nil {
		return inventory, fmt.Errorf("read database directory %q: %w", root, err)
	}
	for _, entry := range entries {
		name := entry.Name()
		if isComponentDir(name) && entry.IsDir() {
			childEntries, err := fsys.ReadDir(filepath.Join(root, name))
			if err != nil {
				if errors.Is(err, fs.ErrNotExist) {
					continue
				}
				return inventory, fmt.Errorf("read %s directory: %w", name, err)
			}
			for _, child := range childEntries {
				inventory.Artifacts = append(inventory.Artifacts, Artifact{
					Path:  path.Join(name, child.Name()),
					IsDir: child.IsDir(),
				})
			}
			continue
		}
		inventory.Artifacts = append(inventory.Artifacts, Artifact{
			Path:  name,
			IsDir: entry.IsDir(),
		})
	}

	slices.SortFunc(inventory.Artifacts, func(a, b Artifact) int {
		return strings.Compare(a.Path, b.Path)
	})
	return inventory, nil
}

// Initialize creates the fixed database layout at root when root is genuinely
// empty. It refuses to initialize over existing artifacts and never deletes or
// renames anything.
func Initialize(fsys filesystem.FS, root string) (Layout, error) {
	if !filepath.IsAbs(root) {
		return Layout{}, fmt.Errorf("%w: database directory %q must be absolute", kverr.ErrInvalidArgument, root)
	}
	layout := LayoutFor(root)

	inventory, err := Inspect(fsys, layout.Root)
	if err != nil {
		return Layout{}, err
	}
	if !inventory.Empty() {
		return Layout{}, &ExistingArtifactsError{Root: layout.Root, Artifacts: inventory.Artifacts}
	}

	if err := durableMkdirAll(fsys, layout.Root); err != nil {
		return Layout{}, err
	}
	for _, dir := range layout.Directories() {
		if err := durableMkdirAll(fsys, dir); err != nil {
			return Layout{}, err
		}
	}

	// Re-inspect after creation so a concurrent creator cannot make Open
	// silently treat new artifacts as an initialized empty database.
	inventory, err = Inspect(fsys, layout.Root)
	if err != nil {
		return Layout{}, err
	}
	if !inventory.Empty() {
		return Layout{}, &ExistingArtifactsError{Root: layout.Root, Artifacts: inventory.Artifacts}
	}
	return layout, nil
}

// LockFileName is the ownership lock file in the database root. It is created
// by the first Open and never deleted.
const LockFileName = "LOCK"

// CreateRoot creates the database root directory and any missing ancestors,
// each one durably. It changes nothing when root already exists. The Engine
// needs the root before it can take the ownership lock inside it.
func CreateRoot(fsys filesystem.FS, root string) error {
	if !filepath.IsAbs(root) {
		return fmt.Errorf("%w: database directory %q must be absolute", kverr.ErrInvalidArgument, root)
	}
	return durableMkdirAll(fsys, filepath.Clean(root))
}

// CheckRoot reports whether root can hold a RaftKV database: it may contain
// only the three component directories and the lock file. It only reads, so
// the Engine calls it before creating the lock file in a directory that is not
// a database.
func CheckRoot(fsys filesystem.FS, root string) error {
	_, err := componentDirsPresent(fsys, filepath.Clean(root))
	return err
}

// Open returns the layout of the database at root. The caller must hold the
// ownership lock.
//
//   - An existing database (all three component directories present) is
//     returned unchanged, for recovery to read.
//   - A new database, or one whose creation was interrupted, gets its missing
//     component directories, each created durably. This is allowed only while
//     the directories that do exist are empty: missing directories next to
//     existing data mean lost data, and Open never builds an empty database on
//     top of that.
//
// Any other entry in root is rejected, and nothing is changed.
func Open(fsys filesystem.FS, root string) (Layout, error) {
	layout := LayoutFor(root)

	present, err := componentDirsPresent(fsys, layout.Root)
	if err != nil {
		return Layout{}, err
	}
	if len(present) == len(layout.Directories()) {
		return layout, nil
	}

	for name := range present {
		entries, err := fsys.ReadDir(filepath.Join(layout.Root, name))
		if err != nil {
			return Layout{}, fmt.Errorf("read %s directory: %w", name, err)
		}
		if len(entries) > 0 {
			return Layout{}, fmt.Errorf(
				"%w: database directory %q has data in %s but is missing other component directories",
				kverr.ErrInvalidArgument,
				layout.Root,
				name,
			)
		}
	}
	for _, dir := range layout.Directories() {
		if err := durableMkdirAll(fsys, dir); err != nil {
			return Layout{}, err
		}
	}
	return layout, nil
}

// componentDirsPresent lists the component directories in root and rejects
// every entry that is neither a component directory nor the lock file.
func componentDirsPresent(fsys filesystem.FS, root string) (map[string]bool, error) {
	info, err := fsys.Stat(root)
	if err != nil {
		return nil, fmt.Errorf("inspect database directory %q: %w", root, err)
	}
	if !info.IsDir() {
		return nil, fmt.Errorf("%w: database path %q is not a directory", kverr.ErrInvalidArgument, root)
	}
	entries, err := fsys.ReadDir(root)
	if err != nil {
		return nil, fmt.Errorf("read database directory %q: %w", root, err)
	}

	present := make(map[string]bool)
	var unexpected []string
	for _, entry := range entries {
		name := entry.Name()
		switch {
		case isComponentDir(name) && entry.IsDir():
			present[name] = true
		case name == LockFileName && !entry.IsDir():
		default:
			unexpected = append(unexpected, name)
		}
	}
	if len(unexpected) > 0 {
		slices.Sort(unexpected)
		return nil, fmt.Errorf("%w: database directory %q contains entries that do not belong to a RaftKV database: %q", kverr.ErrInvalidArgument, root, unexpected)
	}
	return present, nil
}

func isComponentDir(name string) bool {
	switch name {
	case WALDirName, SSTablesDirName, ManifestDirName:
		return true
	default:
		return false
	}
}

// durableMkdirAll creates dir and any missing ancestors, making each created
// directory entry durable in its parent before continuing.
func durableMkdirAll(fsys filesystem.FS, dir string) error {
	info, err := fsys.Stat(dir)
	if err == nil {
		if !info.IsDir() {
			return fmt.Errorf("%w: %q is not a directory", kverr.ErrInvalidArgument, dir)
		}
		return nil
	}
	if !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("stat %q: %w", dir, err)
	}

	var missing []string
	current := dir
	for {
		info, err := fsys.Stat(current)
		if err == nil {
			if !info.IsDir() {
				return fmt.Errorf("%w: %q is not a directory", kverr.ErrInvalidArgument, current)
			}
			break
		}
		if !errors.Is(err, fs.ErrNotExist) {
			return fmt.Errorf("stat %q: %w", current, err)
		}
		missing = append(missing, current)
		parent := filepath.Dir(current)
		if parent == current {
			return fmt.Errorf("cannot create %q: no existing ancestor", dir)
		}
		current = parent
	}

	for i := len(missing) - 1; i >= 0; i-- {
		target := missing[i]
		if err := fsys.Mkdir(target, 0o700); err != nil {
			if errors.Is(err, fs.ErrExist) {
				info, statErr := fsys.Stat(target)
				if statErr != nil {
					return fmt.Errorf("stat %q after concurrent creation: %w", target, statErr)
				}
				if !info.IsDir() {
					return fmt.Errorf("%w: %q is not a directory", kverr.ErrInvalidArgument, target)
				}
				continue
			}
			return fmt.Errorf("create directory %q: %w", target, err)
		}
		if err := fsys.SyncDir(filepath.Dir(target)); err != nil {
			return fmt.Errorf("make directory entry for %q durable: %w", target, err)
		}
	}
	return nil
}
