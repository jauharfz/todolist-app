package store

import (
	"context"
	"sync"
	"testing"
)

func TestMemoryStoreConcurrent(t *testing.T) {
	ctx := context.Background()
	s := NewMemoryStore("test-pod-0")

	var wg sync.WaitGroup
	for i := 0; i < 20; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			it, err := s.Create(ctx, "kerjakan modul praktikum", "info", "test-pod-1")
			if err != nil {
				t.Errorf("create: %v", err)
				return
			}
			if _, err := s.UpdateDone(ctx, it.ID, nil); err != nil {
				t.Errorf("toggle done: %v", err)
			}
			_, _ = s.List(ctx)
			_ = s.Delete(ctx, it.ID)
		}()
	}
	wg.Wait()

	items, err := s.List(ctx)
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	if len(items) != 1 {
		t.Fatalf("expected 1 seed item remaining, got %d", len(items))
	}
}
