package manifest

import (
	"bytes"
	"testing"

	"github.com/vedantsahu06/raftkv/internal/sstable"
)

// FuzzDecode feeds arbitrary bytes to the Manifest decoder. It must never
// panic, and whatever it accepts must be exactly the canonical encoding of the
// decoded Manifest.
//
// Without -fuzz it runs only the seeds. To fuzz, run e.g.
//
//	go test ./internal/manifest -run '^$' -fuzz FuzzDecode -fuzztime 60s
func FuzzDecode(f *testing.F) {
	withTables := emptyManifest(3)
	withTables.SSTables = []sstable.Metadata{testMetadata(f, 1, 1, 5, 1), testMetadata(f, 2, 6, 9, 2)}
	withTables.FlushedThroughSeq = 9
	withTables.NextSSTableID = 3
	for _, m := range []Manifest{emptyManifest(1), withTables} {
		data, err := Encode(m)
		if err != nil {
			f.Fatalf("Encode seed: %v", err)
		}
		f.Add(data)
	}

	f.Fuzz(func(t *testing.T, data []byte) {
		m, err := Decode(data)
		if err != nil {
			return
		}
		encoded, err := Encode(m)
		if err != nil {
			t.Fatalf("Decode accepted a Manifest Encode rejects: %v", err)
		}
		if !bytes.Equal(encoded, data) {
			t.Fatalf("decode/encode round trip changed the bytes:\n got %x\nwant %x", encoded, data)
		}
	})
}
