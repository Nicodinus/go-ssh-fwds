package concurrent_map

import (
	"iter"
	"sync"
)

type ConcurrentMap[K comparable, V any] struct {
	mu   sync.RWMutex
	data map[K]V
}

func NewConcurrentMap[K comparable, V any]() *ConcurrentMap[K, V] {
	return &ConcurrentMap[K, V]{
		data: make(map[K]V),
	}
}

func (cm *ConcurrentMap[K, V]) Store(key K, value V) {
	cm.mu.Lock()
	defer cm.mu.Unlock()
	cm.data[key] = value
}

func (cm *ConcurrentMap[K, V]) Load(key K) (V, bool) {
	cm.mu.RLock()
	defer cm.mu.RUnlock()
	val, ok := cm.data[key]
	return val, ok
}

func (cm *ConcurrentMap[K, V]) Clear() {
	cm.mu.Lock()
	defer cm.mu.Unlock()
	clear(cm.data)
}

func (cm *ConcurrentMap[K, V]) Delete(key K) {
	cm.mu.Lock()
	defer cm.mu.Unlock()
	delete(cm.data, key)
}

func (cm *ConcurrentMap[K, V]) Iterator() iter.Seq2[K, V] {
	return func(yield func(key K, value V) bool) {
		cm.mu.RLock()
		defer cm.mu.RUnlock()
		for k, v := range cm.data {
			if !yield(k, v) {
				return
			}
		}
	}

}

func (cm *ConcurrentMap[K, V]) Range(f func(key K, value V) bool) {
	cm.mu.RLock()
	defer cm.mu.RUnlock()
	for k, v := range cm.data {
		if !f(k, v) {
			return
		}
	}
}
