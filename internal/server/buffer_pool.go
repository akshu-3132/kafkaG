package server

import (
	"fmt"
	"kafkaG/internal/config"
	"math/bits"
	"sync"
)

// It will contain buffer of different sizes in the power of 2
// it will have minimum baseline number of buffers for each size

// TODO add some baseline buffers to avoid warmups
type BufferPool struct {
	mu                   [20]sync.Mutex
	bytesmu              sync.Mutex
	Buffers              [20][][]byte
	currentBytesUsed     int64
	maxBytesAllowed      int64
	minBufferSize        int64
	powerOfMinBufferSize int64
}

func NewBufferPool(bufferConfig *config.BufferConfig) *BufferPool {
	return &BufferPool{
		currentBytesUsed:     0,
		maxBytesAllowed:      bufferConfig.MaxBytesAllowed,
		minBufferSize:        bufferConfig.MinBufferSize,
		powerOfMinBufferSize: int64(bits.TrailingZeros(uint(bufferConfig.MinBufferSize))),
	}
}

func (bp *BufferPool) GetBuffer(size int) []byte {

	if size > 16*1024*1024 || size <= 0 {
		return nil
	}

	var nearestPowerOfTwo, idx int

	if size <= int(bp.minBufferSize) {
		nearestPowerOfTwo = int(bp.minBufferSize)
		idx = 0
	} else {
		nearestPowerOfTwo = 1 << (bits.Len(uint(size - 1)))
		idx = bits.TrailingZeros(uint(nearestPowerOfTwo))
		idx = idx - int(bp.powerOfMinBufferSize)
	}

	bp.mu[idx].Lock()
	defer bp.mu[idx].Unlock()

	//TODO add functionality to check whether buffer can be allocated or not
	//! ie deleting the buffer from memory
	if len(bp.Buffers[idx]) == 0 {
		bp.mu[idx].Unlock()

		buffer := bp.allocateBuffer(nearestPowerOfTwo)
		if buffer == nil {
			return nil
		}
		return buffer[:size] // Return a slice of the requested size
	}

	lastIdx := len(bp.Buffers[idx]) - 1
	buffer := bp.Buffers[idx][lastIdx]

	bp.Buffers[idx][lastIdx] = nil
	bp.Buffers[idx] = bp.Buffers[idx][:lastIdx]

	return buffer[:size] // Return a slice of the requested size
}

func (bp *BufferPool) allocateBuffer(size int) []byte {
	if size < int(bp.minBufferSize) || size > 16*1024*1024 {
		return nil
	}

	bp.bytesmu.Lock()

	if bp.currentBytesUsed+int64(size) > bp.maxBytesAllowed {
		return nil
	}

	fmt.Println("becfore bytes used in KB ", bp.currentBytesUsed/1024)
	bp.currentBytesUsed += int64(size)

	bp.bytesmu.Unlock()

	fmt.Println("after bytes used : ", bp.currentBytesUsed/1024)
	return make([]byte, size)
}

func (bp *BufferPool) ReturnBuffer(buffer []byte) {
	bufferCap := cap(buffer)

	if bufferCap < int(bp.minBufferSize) || bufferCap > 16*1024*1024 {
		return
	}

	if bufferCap&(bufferCap-1) != 0 {
		return
	}

	idx := bits.TrailingZeros(uint(bufferCap))
	idx = idx - int(bp.powerOfMinBufferSize) // 4KB = 0

	buffer = buffer[:bufferCap] // Reset the slice to its full capacity

	bp.mu[idx].Lock()
	defer bp.mu[idx].Unlock()
	bp.Buffers[idx] = append(bp.Buffers[idx], buffer)
}
