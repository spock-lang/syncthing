package semaphore

import (
	"context"
	"testing"
	"time"
)

func TestMultiSemaphoreTakeWithContextRollsBackOnCancel(t *testing.T) {
	s1 := New(10)
	s2 := New(10)
	// Exhaust s2 so the second semaphore blocks until ctx is canceled.
	s2.Take(10)
	defer s2.Give(10)

	ms := MultiSemaphore{s1, s2}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()

	err := ms.TakeWithContext(ctx, 6)
	if err == nil {
		t.Fatal("expected context deadline error, got nil")
	}

	// s1 was acquired before s2 failed; its capacity must be rolled back.
	if got := s1.Available(); got != 10 {
		t.Fatalf("s1.Available() = %d after failed MultiSemaphore.TakeWithContext, want 10 (leaked %d)", got, 10-got)
	}
}

func TestSemaphoreTakeWithContextNoLostWakeupDeadlock(t *testing.T) {
	s := New(10)
	s.Take(10) // keep exhausted so every TakeWithContext waits for cancellation
	defer s.Give(10)

	// Hold s.mut briefly while ctx cancels so TakeWithContext fires s.cond.Broadcast()
	// BEFORE takeInner acquires s.mut and enters s.cond.Wait() — deterministically
	// triggering the lost-wakeup deadlock in TakeWithContext.
	ctx, cancel := context.WithCancel(context.Background())

	s.mut.Lock()
	done := make(chan error, 1)
	go func() {
		done <- s.TakeWithContext(ctx, 5)
	}()

	// Wait briefly for takeInner to pass its initial unlocked ctx.Done() check
	// and block on s.mut.Lock().
	time.Sleep(20 * time.Millisecond)

	// Cancel ctx while s.mut is held: caller's unlocked s.cond.Broadcast() fires
	// into thin air before takeInner even enters s.cond.Wait().
	cancel()
	time.Sleep(20 * time.Millisecond)
	s.mut.Unlock()

	select {
	case err := <-done:
		if err == nil {
			t.Fatal("expected context.Canceled, got nil")
		}
	case <-time.After(500 * time.Millisecond):
		// Unblock leaked goroutine so test process can exit cleanly.
		s.cond.Broadcast()
		t.Fatal("TakeWithContext deadlocked due to lost wakeup on ctx cancellation")
	}
}
