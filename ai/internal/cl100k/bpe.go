package cl100k

import "container/heap"

type pair struct {
	rank             uint32
	start, next, end int
}

type candidates []pair

// Len reports the number of pending adjacent merges.
func (queue candidates) Len() int { return len(queue) }

// Less chooses the lowest rank and preserves source order when ranks tie.
func (queue candidates) Less(first, second int) bool {
	a, b := queue[first], queue[second]
	return a.rank < b.rank || a.rank == b.rank && a.start < b.start
}

// Swap reorders two candidate entries in the heap.
func (queue candidates) Swap(first, second int) {
	queue[first], queue[second] = queue[second], queue[first]
}

// Push appends a newly adjacent pair for the heap to order.
func (queue *candidates) Push(value any) { *queue = append(*queue, value.(pair)) }

// Pop removes the ordered candidate from the back of the heap storage.
func (queue *candidates) Pop() any {
	last := len(*queue) - 1
	value := (*queue)[last]
	*queue = (*queue)[:last]
	return value
}

// countPiece counts ranked byte-pair merges without allocating any token substrings.
func (state vocabulary) countPiece(piece string) int {
	if _, exists := state.ranks[piece]; exists {
		return 1
	}
	length := len(piece)
	next := make([]int, length+1)
	previous := make([]int, length+1)
	queue := make(candidates, 0, length)
	for index := 0; index < length; index++ {
		next[index] = index + 1
		previous[index+1] = index
		if index+2 <= length {
			if rank, exists := state.ranks[piece[index:index+2]]; exists {
				queue = append(queue, pair{rank: rank, start: index, next: index + 1, end: index + 2})
			}
		}
	}
	heap.Init(&queue)
	count := length
	for len(queue) > 0 {
		candidate := heap.Pop(&queue).(pair)
		left, middle, right := candidate.start, candidate.next, candidate.end
		if next[left] != middle || next[middle] != right {
			continue
		}
		next[left], next[middle], previous[right] = right, -1, left
		count--
		if left > 0 {
			before := previous[left]
			if rank, exists := state.ranks[piece[before:right]]; exists {
				heap.Push(&queue, pair{rank: rank, start: before, next: left, end: right})
			}
		}
		if right < length {
			end := next[right]
			if rank, exists := state.ranks[piece[left:end]]; exists {
				heap.Push(&queue, pair{rank: rank, start: left, next: right, end: end})
			}
		}
	}
	return count
}
