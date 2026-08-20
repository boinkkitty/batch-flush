package main

import (
	"context"
	"sync"
	"testing"
	"time"
)

func resetState() {
	InMemoryCounter.Range(func(key, _ any) bool {
		InMemoryCounter.Delete(key)
		return true
	})
}

func TestDoAccumulatesConcurrentIncrements(t *testing.T) {
	resetState()

	const increments = 1_000
	var wg sync.WaitGroup
	wg.Add(increments)

	for range increments {
		go do("requests", 1, &wg)
	}
	wg.Wait()

	got, ok := InMemoryCounter.Load("requests")
	if !ok {
		t.Fatal("requests counter was not stored")
	}
	if got != int64(increments) {
		t.Fatalf("requests counter = %v, want %d", got, increments)
	}
}

func TestFlushKeysLogicDrainsCounters(t *testing.T) {
	resetState()
	InMemoryCounter.Store("requests", int64(7))
	flush = make(chan FlushRecord, 1)

	flushKeysLogic()

	got := <-flush
	if got.Key != "requests" || got.Value != 7 {
		t.Fatalf("flush record = %+v, want {Key:requests Value:7}", got)
	}
	if _, ok := InMemoryCounter.Load("requests"); ok {
		t.Fatal("requests counter remained in memory after flush")
	}
}

func TestFlushKeysFlushesWhenContextIsCancelled(t *testing.T) {
	resetState()
	InMemoryCounter.Store("requests", int64(3))
	flush = make(chan FlushRecord, 1)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})

	go func() {
		flushKeys(ctx, time.Hour)
		close(done)
	}()
	cancel()

	select {
	case got := <-flush:
		if got.Key != "requests" || got.Value != 3 {
			t.Fatalf("flush record = %+v, want {Key:requests Value:3}", got)
		}
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for final flush")
	}

	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("flusher did not stop after cancellation")
	}
}
