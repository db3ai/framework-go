package queue

import (
	"math/rand/v2"
	"slices"
	"time"
)

// StartupDelays returns a randomly spread first-start schedule for a configured pool.
// Empty means the full capacity is available immediately.
func (pool WorkerPool) StartupDelays() []time.Duration {
	if !pool.Stagger {
		return nil
	}
	window := pool.Interval
	if window <= 0 {
		window = time.Second
	}
	delays := make([]time.Duration, max(1, pool.Concurrency))
	for index := range delays {
		delays[index] = rand.N(window)
	}
	slices.Sort(delays)
	return delays
}

// workerSlot tracks one executing or available lane and its consecutive attempts.
type workerSlot struct {
	active    bool
	batchWait bool
	completed int
	available time.Time
}

// admit flags the claimed lane and lets one parked sibling check for ready work.
// A sibling still in its startup spread keeps its original admission deadline.
func (slots workerSlots) admit(index int, now time.Time) {
	slots[index].active = true
	slots[index].batchWait = false
	var oldest *workerSlot
	for candidate := range slots {
		slot := &slots[candidate]
		if !slot.active && slot.batchWait && (oldest == nil || slot.available.Before(oldest.available)) {
			oldest = slot
		}
	}
	if oldest != nil {
		oldest.available = now
		oldest.batchWait = false
	}
}

// workerSlots keeps slot state in the supervisor, with one timer for the next admission.
type workerSlots []workerSlot

// startSlots starts independent batches and applies any configured startup spread.
func (pool WorkerPool) startSlots(now time.Time) workerSlots {
	slots := make(workerSlots, pool.Concurrency)
	for index, delay := range pool.StartupDelays() {
		slots[index].available = now.Add(delay)
	}
	return slots
}

// next returns a claimable slot, or the earliest startup or cooldown deadline.
func (slots workerSlots) next(now time.Time) (int, time.Time) {
	var next time.Time
	for index, slot := range slots {
		if slot.active {
			continue
		}
		if !slot.available.After(now) {
			return index, time.Time{}
		}
		if next.IsZero() || slot.available.Before(next) {
			next = slot.available
		}
	}
	return -1, next
}

// resetIdle ends partial batches after the shared queue selection is found empty.
func (slots workerSlots) resetIdle(now time.Time) {
	for index := range slots {
		slot := &slots[index]
		if !slot.active && !slot.available.After(now) {
			slot.completed = 0
		}
	}
}

// finish advances one slot's batch after its attempt settles and reports any full batch.
func (slot *workerSlot) finish(when time.Time, count int, cooldown time.Duration) bool {
	slot.active = false
	slot.completed++
	if slot.completed < count {
		return false
	}
	slot.completed = 0
	slot.available = when.Add(cooldown)
	slot.batchWait = true
	return true
}
