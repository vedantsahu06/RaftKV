package memtable

import (
	"runtime"
	"testing"

	"github.com/vedantsahu06/raftkv/internal/types"
)

func TestReservationCoversEveryNodeHeight(t *testing.T) {
	for _, dataLength := range []int{1, 15, 16, 100, 4096, 1 << 20, types.MaxRecordSize} {
		reserved := reservationSize(1, dataLength-1)
		for height := 1; height <= maxHeight; height++ {
			if accounted := accountedSize(dataLength, height); accounted > reserved {
				t.Fatalf("data %d bytes, height %d: accounted %d > reserved %d", dataLength, height, accounted, reserved)
			}
		}
	}
}

// TestAccountedUsageCoversMeasuredAllocations is the AQ-004 calibration check.
// It applies entries of several shapes and compares the Memtable's accounted
// usage with the bytes the Go runtime really allocated (runtime.MemStats
// TotalAlloc, which includes size-class rounding). Accounting must never be
// smaller than reality, or the hard limit would not protect memory.
func TestAccountedUsageCoversMeasuredAllocations(t *testing.T) {
	maxValueFor1KiBKey, _ := types.MaxValueSizeForKey(1024)

	tests := []struct {
		name        string
		keyLength   int
		valueLength int
		count       int
	}{
		{"tombstone-sized", 1, 0, 5_000},
		{"small", 16, 16, 5_000},
		{"medium", 32, 1_000, 2_000},
		{"large value", 64, 64 << 10, 100},
		{"maximum key", types.MaxKeySize, 0, 8},
		{"maximum record", 1024, maxValueFor1KiBKey, 2},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			m, err := New(1, 0, Config{SwitchThreshold: 1 << 40, HardLimit: 1 << 41})
			if err != nil {
				t.Fatal(err)
			}
			// Built before measuring, so only Memtable allocations are counted.
			key := make([]byte, tt.keyLength)
			value := make([]byte, tt.valueLength)

			var before, after runtime.MemStats
			runtime.GC()
			runtime.ReadMemStats(&before)
			for i := 1; i <= tt.count; i++ {
				reservation, err := m.Reserve(tt.keyLength, tt.valueLength)
				if err != nil {
					t.Fatalf("Reserve: %v", err)
				}
				entry := Entry{Type: types.EntryTypePut, Sequence: types.Sequence(i), Key: key, Value: value}
				if err := m.Apply(reservation, entry); err != nil {
					t.Fatalf("Apply: %v", err)
				}
			}
			runtime.ReadMemStats(&after)

			measured := int64(after.TotalAlloc - before.TotalAlloc)
			accounted, _ := m.Usage()
			if measured > accounted {
				t.Fatalf("Go allocated %d bytes but the Memtable accounted only %d", measured, accounted)
			}
			t.Logf("allocated %d bytes, accounted %d bytes (%.2fx)", measured, accounted, float64(accounted)/float64(measured))
		})
	}
}
