package lsm

import (
	"encoding/binary"
	"hash/fnv"
)

type BloomFilter struct {
	bits []byte
	size uint64
}

func NewBloomFilter(size uint64) *BloomFilter {
	if size == 0 {
		size = 2048
	}
	return &BloomFilter{
		bits: make([]byte, size/8+1),
		size: size,
	}
}

func (b *BloomFilter) Add(value string) {
	for i := 0; i < 3; i++ {
		idx := b.hash(value, uint64(i)) % b.size
		b.bits[idx/8] |= 1 << (idx % 8)
	}
}

func (b *BloomFilter) MightContain(value string) bool {
	for i := 0; i < 3; i++ {
		idx := b.hash(value, uint64(i)) % b.size
		if b.bits[idx/8]&(1<<(idx%8)) == 0 {
			return false
		}
	}
	return true
}

func (b *BloomFilter) Bytes() []byte {
	return append([]byte(nil), b.bits...)
}

func LoadBloomFilter(data []byte) *BloomFilter {
	return &BloomFilter{bits: append([]byte(nil), data...), size: uint64(len(data) * 8)}
}

func (b *BloomFilter) hash(value string, seed uint64) uint64 {
	h := fnv.New64a()
	buf := make([]byte, 8)
	binary.BigEndian.PutUint64(buf, seed)
	_, _ = h.Write(buf)
	_, _ = h.Write([]byte(value))
	return h.Sum64()
}
