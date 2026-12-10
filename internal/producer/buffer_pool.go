package producer

import (
	"fmt"
	"kafkaG/internal/config"
	"sync"
)

// producer buffer pool , contains fixed sized buffer of 4KB ( default config )
// max size 8MB (default config)
type BufferPool struct {
	mu               sync.Mutex
	buffer           [][]byte
	currentBytesUsed int64
	maxBytesAllowed  int64
	bufferSize       int64
}

func NewBufferPool(cfg *config.ProducerStorageConfig) *BufferPool {
	return &BufferPool{
		currentBytesUsed: 0,
		maxBytesAllowed:  cfg.MaxBytesAllowed,
		bufferSize:       cfg.BufferSize,
	}
}

func (bp *BufferPool) GetBuffer(size int) []byte {
	if size > int(bp.maxBytesAllowed) {
		return nil
	}

	bp.mu.Lock()

	sz := len(bp.buffer)
	if sz == 0 {
		buffer := bp.allocateBuffer(size)
		if buffer == nil {
			return nil
		}
		return buffer
	}

	buffer := bp.buffer[sz-1]
	bp.buffer[sz-1] = nil
	bp.buffer = bp.buffer[:sz-1]
	bp.mu.Unlock()
	return buffer
}

func (bp *BufferPool) allocateBuffer(size int) []byte {

	if bp.currentBytesUsed+int64(size) > bp.maxBytesAllowed {
		bp.mu.Unlock()
		return nil
	}

	bp.currentBytesUsed += int64(size)
	bp.mu.Unlock()

	return make([]byte, bp.bufferSize)
}

func (bp *BufferPool) ReturnBuffer(buffer []byte) error {

	bufferCap := cap(buffer)
	if bufferCap != int(bp.bufferSize) {
		return fmt.Errorf("size not matched")
	}

	buffer = buffer[:bufferCap]

	bp.mu.Lock()
	bp.buffer = append(bp.buffer, buffer)
	bp.mu.Unlock()

	return nil
}
