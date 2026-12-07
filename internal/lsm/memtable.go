package lsm

import (
	"sync/atomic"
)

const maxHeight = 16

type node struct {
	key   []byte
	value []byte
	next  []atomic.Pointer[node]
}

type memtable struct {
	head   *node
	height atomic.Int32
	size   atomic.Int64
	seed   uint64
	wals   []uint64
}

func newMemtable() *memtable {
	m := &memtable{head: &node{next: make([]atomic.Pointer[node], maxHeight)}, seed: 0x9e3779b97f4a7c15}
	m.height.Store(1)
	return m
}

func (m *memtable) put(key, value []byte) {
	var prev [maxHeight]*node
	m.seek(key, &prev)
	height := m.randomHeight()
	current := int(m.height.Load())
	for level := current; level < height; level++ {
		prev[level] = m.head
	}
	n := &node{key: key, value: value, next: make([]atomic.Pointer[node], height)}
	for level := 0; level < height; level++ {
		n.next[level].Store(prev[level].next[level].Load())
		prev[level].next[level].Store(n)
	}
	if height > current {
		m.height.Store(int32(height))
	}
	m.size.Add(int64(len(key) + len(value) + 16*height))
}

func (m *memtable) seek(key []byte, prev *[maxHeight]*node) *node {
	x := m.head
	for level := int(m.height.Load()) - 1; level >= 0; level-- {
		for next := x.next[level].Load(); next != nil && compareKeys(next.key, key) < 0; next = x.next[level].Load() {
			x = next
		}
		if prev != nil {
			prev[level] = x
		}
	}
	return x.next[0].Load()
}

func (m *memtable) randomHeight() int {
	m.seed ^= m.seed << 13
	m.seed ^= m.seed >> 7
	m.seed ^= m.seed << 17
	height := 1
	for r := m.seed; height < maxHeight && r&3 == 0; r >>= 2 {
		height++
	}
	return height
}

func (m *memtable) iter(start []byte) iterator {
	return &memIter{n: m.seek(start, nil)}
}

type memIter struct {
	n *node
}

func (it *memIter) valid() bool   { return it.n != nil }
func (it *memIter) key() []byte   { return it.n.key }
func (it *memIter) value() []byte { return it.n.value }
func (it *memIter) next()         { it.n = it.n.next[0].Load() }
func (it *memIter) err() error    { return nil }
