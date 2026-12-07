package lsm

import (
	"bytes"
	"container/heap"
)

type iterator interface {
	valid() bool
	key() []byte
	value() []byte
	next()
	err() error
}

type source struct {
	it       iterator
	priority int
}

type sourceHeap []source

func (h sourceHeap) Len() int { return len(h) }
func (h sourceHeap) Less(i, j int) bool {
	if c := compareKeys(h[i].it.key(), h[j].it.key()); c != 0 {
		return c < 0
	}
	return h[i].priority < h[j].priority
}
func (h sourceHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *sourceHeap) Push(x any)   { *h = append(*h, x.(source)) }
func (h *sourceHeap) Pop() any {
	old := *h
	last := old[len(old)-1]
	*h = old[:len(old)-1]
	return last
}

type mergeIter struct {
	heap sourceHeap
	all  []iterator
}

func newMergeIter(iters []iterator) *mergeIter {
	m := &mergeIter{all: iters}
	for i, it := range iters {
		if it.valid() {
			m.heap = append(m.heap, source{it: it, priority: i})
		}
	}
	heap.Init(&m.heap)
	return m
}

func (m *mergeIter) valid() bool   { return len(m.heap) > 0 }
func (m *mergeIter) key() []byte   { return m.heap[0].it.key() }
func (m *mergeIter) value() []byte { return m.heap[0].it.value() }

func (m *mergeIter) next() {
	current := m.key()
	m.advance()
	for m.valid() && compareKeys(m.key(), current) == 0 {
		m.advance()
	}
}

func (m *mergeIter) advance() {
	m.heap[0].it.next()
	if m.heap[0].it.valid() {
		heap.Fix(&m.heap, 0)
		return
	}
	heap.Pop(&m.heap)
}

func (m *mergeIter) err() error {
	for _, it := range m.all {
		if err := it.err(); err != nil {
			return err
		}
	}
	return nil
}

func scanVisible(it iterator, end []byte, version uint64, fn func(key, value []byte, version uint64) bool) error {
	var decided []byte
	seen := false
	for ; it.valid(); it.next() {
		user, ver := splitKey(it.key())
		if end != nil && bytes.Compare(user, end) >= 0 {
			break
		}
		if ver > version || (seen && bytes.Equal(user, decided)) {
			continue
		}
		decided, seen = append(decided[:0], user...), true
		value := it.value()
		if value[0] == kindDelete {
			continue
		}
		if !fn(user, value[1:], ver) {
			break
		}
	}
	return it.err()
}
