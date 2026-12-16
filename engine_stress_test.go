package raftkv

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

// TestEngineStress runs writers and readers together while generations switch
// and flush in the background, and closes and reopens the database between
// rounds.
//
// Each worker owns its keys, so it knows exactly what a read of its own key
// must return (its last acknowledged write). Reads of other workers' keys can
// only be checked loosely: the value must be one that key could have.
//
// For a long run with the race detector, use for example:
//
//	go test -race -run TestEngineStress -count 20 .
func TestEngineStress(t *testing.T) {
	const workers = 8
	rounds, opsPerRound := 4, 400
	if testing.Short() {
		rounds, opsPerRound = 2, 100
	}

	cfg := smallConfig(filepath.Join(t.TempDir(), "db"))
	// Larger than smallConfig, so a round has several switches and flushes
	// without spending most of its time in them.
	cfg.WAL.SegmentSize = 8 << 10
	// models[w] is worker w's own keys and their last acknowledged values;
	// a missing key is deleted or never written.
	models := make([]map[string]string, workers)
	for w := range models {
		models[w] = map[string]string{}
	}

	for round := range rounds {
		engine := openEngine(t, cfg)
		// Everything acknowledged in earlier rounds survived the reopen.
		for _, model := range models {
			for key, want := range model {
				requireValue(t, engine, key, want)
			}
		}

		var wg sync.WaitGroup
		errs := make(chan error, workers)
		for w := range workers {
			wg.Add(1)
			go func() {
				defer wg.Done()
				if err := stressWorker(engine, w, round, opsPerRound, models[w]); err != nil {
					errs <- fmt.Errorf("worker %d: %w", w, err)
				}
			}()
		}
		wg.Wait()
		close(errs)
		for err := range errs {
			t.Fatal(err)
		}

		if err := engine.Close(context.Background()); err != nil {
			t.Fatalf("Close() after round %d = %v", round, err)
		}
	}
}

// stressWorker runs ops random operations. Its own keys are w-<n>; values are
// "<key>=<round>.<op>" so any reader can tell which key a value belongs to.
func stressWorker(engine *Engine, w, round, ops int, model map[string]string) error {
	ctx := context.Background()
	random := rand.New(rand.NewPCG(uint64(w), uint64(round)))
	ownKey := func() string { return fmt.Sprintf("w%d-%d", w, random.IntN(50)) }

	for op := range ops {
		switch choice := random.IntN(10); {
		case choice < 5: // write one of its own keys
			key := ownKey()
			value := fmt.Sprintf("%s=%d.%d", key, round, op)
			if err := engine.Put(ctx, []byte(key), []byte(value)); err != nil {
				return fmt.Errorf("Put(%s): %w", key, err)
			}
			model[key] = value
		case choice < 6: // delete one of its own keys
			key := ownKey()
			if err := engine.Delete(ctx, []byte(key)); err != nil {
				return fmt.Errorf("Delete(%s): %w", key, err)
			}
			delete(model, key)
		case choice < 8: // read one of its own keys: must be exact
			key := ownKey()
			value, err := engine.Get(ctx, []byte(key))
			want, exists := model[key]
			switch {
			case exists && (err != nil || string(value) != want):
				return fmt.Errorf("Get(%s) = %q, %v; want %q", key, value, err, want)
			case !exists && !errors.Is(err, ErrNotFound):
				return fmt.Errorf("Get(%s) = %q, %v; want ErrNotFound", key, value, err)
			}
		default: // read another worker's key: must belong to that key
			key := fmt.Sprintf("w%d-%d", random.IntN(8), random.IntN(50))
			value, err := engine.Get(ctx, []byte(key))
			if err != nil && !errors.Is(err, ErrNotFound) {
				return fmt.Errorf("Get(%s) = %v", key, err)
			}
			if err == nil && !strings.HasPrefix(string(value), key+"=") {
				return fmt.Errorf("Get(%s) = %q, a value of another key", key, value)
			}
		}
	}
	return nil
}
