package main

import (
	"context"
	"fmt"
	"sync"
	"time"
)

// FlushRecord is one counter removed from the in-memory batch.
type FlushRecord struct {
	Key   string
	Value int64
}

var InMemoryCounter sync.Map
var flush chan FlushRecord

// do adds incrementValue to key. CompareAndSwap may lose a race with
// another goroutine, so it retries in a loop instead of recursively.
func do(key string, incrementValue int64, wg *sync.WaitGroup) {
	defer wg.Done()

	for {
		value, loaded := InMemoryCounter.LoadOrStore(key, incrementValue)
		if !loaded {
			return
		}

		newValue := value.(int64) + incrementValue
		if InMemoryCounter.CompareAndSwap(key, value, newValue) {
			return
		}
	}
}

// flushKeysLogic atomically removes every currently visible counter and sends
// it to the flush channel. Updates racing with a removal retry against a new
// map entry, so they are included in this flush or the next one.
func flushKeysLogic() {
	InMemoryCounter.Range(func(key, _ any) bool {
		value, loaded := InMemoryCounter.LoadAndDelete(key)
		if loaded {
			flush <- FlushRecord{
				Key:   key.(string),
				Value: value.(int64),
			}
		}
		return true
	})
}

func flushKeys(ctx context.Context, interval time.Duration) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()

	for {
		select {
		case <-ticker.C:
			fmt.Println("Flush job is triggered...")
			flushKeysLogic()
		case <-ctx.Done():
			flushKeysLogic()
			return
		}
	}
}

func main() {
	flush = make(chan FlushRecord, 16)
	ctx, cancel := context.WithCancel(context.Background())

	var flusherWG sync.WaitGroup
	flusherWG.Add(1)
	go func() {
		defer flusherWG.Done()
		flushKeys(ctx, 100*time.Millisecond)
	}()

	var consumerWG sync.WaitGroup
	consumerWG.Add(1)
	go func() {
		defer consumerWG.Done()
		for record := range flush {
			// Replace this with a database/API write in a real application.
			fmt.Printf("flushed key=%q value=%d\n", record.Key, record.Value)
		}
	}()

	var incrementWG sync.WaitGroup
	for i := 0; i < 1_000; i++ {
		incrementWG.Add(1)
		key := fmt.Sprintf("counter-%d", i%3)
		go do(key, 1, &incrementWG)
	}
	incrementWG.Wait()

	// Give the periodic job time to demonstrate a scheduled flush.
	time.Sleep(150 * time.Millisecond)
	cancel()
	flusherWG.Wait()
	close(flush)
	consumerWG.Wait()
}
