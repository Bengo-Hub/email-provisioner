package migrate

import (
	"embed"
	"io/fs"
	"log"

	atlasmigrate "ariga.io/atlas/sql/migrate"
)

//go:embed migrations/*.sql migrations/atlas.sum
var migrations embed.FS

// Dir is the versioned migration directory. It reads the files from disk when the service runs from
// the repository and falls back to the copy embedded in the binary inside the container, where the
// relative path does not exist (a nil Dir would silently fall back to Ent's auto-create).
var Dir atlasmigrate.Dir

func init() {
	var err error
	Dir, err = atlasmigrate.NewLocalDir("internal/ent/migrate/migrations")
	if err == nil {
		return
	}
	Dir, err = newEmbedDir(migrations, "migrations")
	if err != nil {
		log.Fatalf("failed to open migration directory from embedded FS: %v", err)
	}
}

func newEmbedDir(fsys embed.FS, path string) (*atlasmigrate.MemDir, error) {
	sub, err := fs.Sub(fsys, path)
	if err != nil {
		return nil, err
	}
	md := atlasmigrate.OpenMemDir(path)
	entries, err := fs.ReadDir(sub, ".")
	if err != nil {
		return nil, err
	}
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		data, err := fs.ReadFile(sub, e.Name())
		if err != nil {
			return nil, err
		}
		if err := md.WriteFile(e.Name(), data); err != nil {
			return nil, err
		}
	}
	return md, nil
}
