package sstable

import (
	"bytes"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"testing"

	"github.com/vedantsahu06/raftkv/internal/types"
)

func rewriteHeaderCRC(header []byte) {
	checksum := crc32.Checksum(header[:headerCRCOffset], castagnoliTable)
	binary.LittleEndian.PutUint32(header[headerCRCOffset:], checksum)
}

func validMetadataBlock() metadataBlock {
	return metadataBlock{
		ID:                 17,
		SourceGenerationID: 3,
		SourceWALSegmentID: 3,
		EntryCount:         4,
		DataBlockCount:     2,
		IndexEntryCount:    2,
		SmallestSequence:   1,
		LargestSequence:    8,
		SmallestKey:        []byte("a"),
		LargestKey:         []byte("z"),
	}
}

func TestHeaderEncoding(t *testing.T) {
	headerBytes, err := encodeHeader(17, 3)
	if err != nil {
		t.Fatalf("encodeHeader: %v", err)
	}
	if len(headerBytes) != headerSize {
		t.Fatalf("header length %d, want %d", len(headerBytes), headerSize)
	}
	if string(headerBytes[headerMagicOffset:headerVersionOffset]) != headerMagic {
		t.Fatalf("header magic %q, want %q", headerBytes[headerMagicOffset:headerVersionOffset], headerMagic)
	}
	if got := binary.LittleEndian.Uint16(headerBytes[headerVersionOffset:headerFlagsOffset]); got != formatVersion {
		t.Fatalf("header version %d, want %d", got, formatVersion)
	}
	if got := binary.LittleEndian.Uint16(headerBytes[headerFlagsOffset:headerIDOffset]); got != 0 {
		t.Fatalf("header flags %#x, want 0", got)
	}
	if got := binary.LittleEndian.Uint64(headerBytes[headerIDOffset:headerSourceGenerationOffset]); got != 17 {
		t.Fatalf("header ID %d, want 17", got)
	}
	if got := binary.LittleEndian.Uint64(headerBytes[headerSourceGenerationOffset:headerSourceWALOffset]); got != 3 {
		t.Fatalf("header source generation %d, want 3", got)
	}
	if got := binary.LittleEndian.Uint64(headerBytes[headerSourceWALOffset:headerCRCOffset]); got != 3 {
		t.Fatalf("header source WAL %d, want 3", got)
	}
	wantChecksum := crc32.Checksum(headerBytes[:headerCRCOffset], castagnoliTable)
	if got := binary.LittleEndian.Uint32(headerBytes[headerCRCOffset:]); got != wantChecksum {
		t.Fatalf("header CRC %#08x, want %#08x", got, wantChecksum)
	}

	decoded, err := decodeHeader(headerBytes)
	if err != nil {
		t.Fatalf("decodeHeader: %v", err)
	}
	if decoded.ID != 17 || decoded.SourceGenerationID != 3 || decoded.SourceWALSegmentID != 3 {
		t.Fatalf("decoded header %+v", decoded)
	}

	tests := []struct {
		name   string
		mutate func([]byte)
	}{
		{name: "magic", mutate: func(b []byte) { b[0] = 'X' }},
		{name: "version", mutate: func(b []byte) { binary.LittleEndian.PutUint16(b[headerVersionOffset:], 2) }},
		{name: "flags", mutate: func(b []byte) { binary.LittleEndian.PutUint16(b[headerFlagsOffset:], 1) }},
		{name: "zero ID", mutate: func(b []byte) {
			binary.LittleEndian.PutUint64(b[headerIDOffset:], 0)
			rewriteHeaderCRC(b)
		}},
		{name: "zero source", mutate: func(b []byte) {
			binary.LittleEndian.PutUint64(b[headerSourceGenerationOffset:], 0)
			binary.LittleEndian.PutUint64(b[headerSourceWALOffset:], 0)
			rewriteHeaderCRC(b)
		}},
		{name: "source mismatch", mutate: func(b []byte) {
			binary.LittleEndian.PutUint64(b[headerSourceWALOffset:], 4)
			rewriteHeaderCRC(b)
		}},
		{name: "checksum", mutate: func(b []byte) { b[headerCRCOffset] ^= 0xff }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mutated := bytes.Clone(headerBytes)
			tt.mutate(mutated)
			if _, err := decodeHeader(mutated); !errors.Is(err, ErrCorrupt) {
				t.Fatalf("decodeHeader(%s) = %v, want ErrCorrupt", tt.name, err)
			}
		})
	}

	if _, err := decodeHeader(headerBytes[:headerSize-1]); !errors.Is(err, ErrCorrupt) {
		t.Fatalf("decodeHeader(short) = %v, want ErrCorrupt", err)
	}
}

func TestFooterEncoding(t *testing.T) {
	original := footerFields{
		IndexOffset:    100,
		IndexLength:    50,
		MetadataOffset: 150,
		MetadataLength: 80,
	}
	encoded, err := encodeFooter(original)
	if err != nil {
		t.Fatalf("encodeFooter: %v", err)
	}
	if len(encoded) != footerSize {
		t.Fatalf("footer length %d, want %d", len(encoded), footerSize)
	}
	if string(encoded[footerMagicOffset:footerVersionOffset]) != footerMagic {
		t.Fatalf("footer magic %q, want %q", encoded[footerMagicOffset:footerVersionOffset], footerMagic)
	}
	wantChecksum := crc32.Checksum(encoded[:footerCRCOffset], castagnoliTable)
	if got := binary.LittleEndian.Uint32(encoded[footerCRCOffset:]); got != wantChecksum {
		t.Fatalf("footer CRC %#08x, want %#08x", got, wantChecksum)
	}

	decoded, err := decodeFooter(encoded)
	if err != nil {
		t.Fatalf("decodeFooter: %v", err)
	}
	if decoded != original {
		t.Fatalf("decoded footer %+v, want %+v", decoded, original)
	}

	tests := []struct {
		name   string
		mutate func([]byte)
	}{
		{name: "magic", mutate: func(b []byte) { b[0] = 'X' }},
		{name: "version", mutate: func(b []byte) { binary.LittleEndian.PutUint16(b[footerVersionOffset:], 2) }},
		{name: "flags", mutate: func(b []byte) { binary.LittleEndian.PutUint16(b[footerFlagsOffset:], 1) }},
		{name: "reserved", mutate: func(b []byte) {
			binary.LittleEndian.PutUint32(b[footerReservedOffset:], 1)
			checksum := crc32.Checksum(b[:footerCRCOffset], castagnoliTable)
			binary.LittleEndian.PutUint32(b[footerCRCOffset:], checksum)
		}},
		{name: "checksum", mutate: func(b []byte) { b[footerCRCOffset] ^= 0xff }},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mutated := bytes.Clone(encoded)
			tt.mutate(mutated)
			if _, err := decodeFooter(mutated); !errors.Is(err, ErrCorrupt) {
				t.Fatalf("decodeFooter(%s) = %v, want ErrCorrupt", tt.name, err)
			}
		})
	}
}

func TestMetadataBlockEncoding(t *testing.T) {
	original := validMetadataBlock()
	payload, err := encodeMetadataPayload(original)
	if err != nil {
		t.Fatalf("encodeMetadataPayload: %v", err)
	}
	if len(payload) != metadataPrefixSize+1+1 {
		t.Fatalf("metadata payload length %d, want %d", len(payload), metadataPrefixSize+2)
	}
	if got := binary.LittleEndian.Uint16(payload[metadataVersionOffset:metadataFlagsOffset]); got != formatVersion {
		t.Fatalf("metadata version %d, want %d", got, formatVersion)
	}
	if got := binary.LittleEndian.Uint64(payload[metadataEntryCountOffset:metadataDataBlockCountOffset]); got != 4 {
		t.Fatalf("metadata entry count %d, want 4", got)
	}
	if got := binary.LittleEndian.Uint32(payload[metadataSmallestKeyLenOffset:metadataLargestKeyLenOffset]); got != 1 {
		t.Fatalf("metadata smallest key length %d, want 1", got)
	}

	decoded, err := decodeMetadataPayload(payload)
	if err != nil {
		t.Fatalf("decodeMetadataPayload: %v", err)
	}
	if decoded.ID != original.ID || decoded.EntryCount != original.EntryCount ||
		!bytes.Equal(decoded.SmallestKey, original.SmallestKey) ||
		!bytes.Equal(decoded.LargestKey, original.LargestKey) {
		t.Fatalf("decoded metadata %+v, want %+v", decoded, original)
	}

	invalidFields := []struct {
		name   string
		mutate func(*metadataBlock)
	}{
		{name: "ID zero", mutate: func(m *metadataBlock) { m.ID = 0 }},
		{name: "ID above maximum", mutate: func(m *metadataBlock) { m.ID = MaxID + 1 }},
		{name: "source zero", mutate: func(m *metadataBlock) { m.SourceGenerationID = 0; m.SourceWALSegmentID = 0 }},
		{name: "source mismatch", mutate: func(m *metadataBlock) { m.SourceWALSegmentID++ }},
		{name: "entry count zero", mutate: func(m *metadataBlock) { m.EntryCount = 0 }},
		{name: "block count zero", mutate: func(m *metadataBlock) { m.DataBlockCount = 0; m.IndexEntryCount = 0 }},
		{name: "index count mismatch", mutate: func(m *metadataBlock) { m.IndexEntryCount++ }},
		{name: "sequence zero", mutate: func(m *metadataBlock) { m.SmallestSequence = 0 }},
		{name: "sequence bounds", mutate: func(m *metadataBlock) { m.SmallestSequence = 9; m.LargestSequence = 8 }},
		{name: "empty smallest key", mutate: func(m *metadataBlock) { m.SmallestKey = nil }},
		{name: "empty largest key", mutate: func(m *metadataBlock) { m.LargestKey = nil }},
		{name: "key order", mutate: func(m *metadataBlock) { m.SmallestKey = []byte("z"); m.LargestKey = []byte("a") }},
		{name: "oversized key", mutate: func(m *metadataBlock) {
			m.SmallestKey = make([]byte, types.MaxKeySize+1)
			m.LargestKey = make([]byte, types.MaxKeySize+1)
		}},
	}
	for _, tt := range invalidFields {
		t.Run(tt.name, func(t *testing.T) {
			metadata := original
			tt.mutate(&metadata)
			if _, err := encodeMetadataPayload(metadata); err == nil {
				t.Fatalf("encodeMetadataPayload(%s) succeeded, want error", tt.name)
			}
		})
	}

	t.Run("payload version", func(t *testing.T) {
		mutated := bytes.Clone(payload)
		binary.LittleEndian.PutUint16(mutated[metadataVersionOffset:], 2)
		if _, err := decodeMetadataPayload(mutated); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("decodeMetadataPayload(version) = %v, want ErrCorrupt", err)
		}
	})
	t.Run("payload flags", func(t *testing.T) {
		mutated := bytes.Clone(payload)
		binary.LittleEndian.PutUint16(mutated[metadataFlagsOffset:], 1)
		if _, err := decodeMetadataPayload(mutated); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("decodeMetadataPayload(flags) = %v, want ErrCorrupt", err)
		}
	})
	t.Run("payload too short", func(t *testing.T) {
		if _, err := decodeMetadataPayload(payload[:metadataPrefixSize-1]); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("decodeMetadataPayload(short) = %v, want ErrCorrupt", err)
		}
	})
	t.Run("payload extra byte", func(t *testing.T) {
		extended := append(bytes.Clone(payload), 0)
		if _, err := decodeMetadataPayload(extended); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("decodeMetadataPayload(extra) = %v, want ErrCorrupt", err)
		}
	})
	t.Run("key length zero", func(t *testing.T) {
		mutated := bytes.Clone(payload)
		binary.LittleEndian.PutUint32(mutated[metadataSmallestKeyLenOffset:], 0)
		if _, err := decodeMetadataPayload(mutated); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("decodeMetadataPayload(key length) = %v, want ErrCorrupt", err)
		}
	})
	t.Run("oversized key length", func(t *testing.T) {
		mutated := bytes.Clone(payload)
		binary.LittleEndian.PutUint32(mutated[metadataLargestKeyLenOffset:], types.MaxKeySize+1)
		if _, err := decodeMetadataPayload(mutated); !errors.Is(err, ErrCorrupt) {
			t.Fatalf("decodeMetadataPayload(key length) = %v, want ErrCorrupt", err)
		}
	})
}

func TestFrameEncoding(t *testing.T) {
	payload := []byte("payload")
	frame, err := encodeFrame(payload)
	if err != nil {
		t.Fatalf("encodeFrame: %v", err)
	}
	if len(frame) != frameOverhead+len(payload) {
		t.Fatalf("frame length %d, want %d", len(frame), frameOverhead+len(payload))
	}
	if got := binary.LittleEndian.Uint32(frame[:frameLengthSize]); got != uint32(len(payload)) {
		t.Fatalf("frame payload length %d, want %d", got, len(payload))
	}
	wantChecksum := crc32.Checksum(frame[:frameLengthSize+len(payload)], castagnoliTable)
	if got := binary.LittleEndian.Uint32(frame[frameLengthSize+len(payload):]); got != wantChecksum {
		t.Fatalf("frame CRC %#08x, want %#08x", got, wantChecksum)
	}
}
