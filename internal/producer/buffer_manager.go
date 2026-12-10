package producer

import (
	"encoding/binary"
	"kafkaG/internal/config"
	"sync"
)

type BufferManager struct {
	bufferPool         *BufferPool
	correlationID      int64
	readyQueue         chan []byte
	mu                 sync.Mutex
	activeBuffer       []byte
	currentDeltaOffset int64
	baseTimeStamp      int64
	recordHeaderSize   int64
}

func NewBufferManager(cfg *config.ProducerStorageConfig) *BufferManager {
	return &BufferManager{
		bufferPool:         NewBufferPool(cfg),
		correlationID:      0,
		readyQueue:         make(chan []byte, cfg.MaxBytesAllowed/cfg.BufferSize),
		activeBuffer:       nil,
		currentDeltaOffset: 0,
		recordHeaderSize:   12,
	}
}

// TODO currently only supports key have more field
func (bm *BufferManager) Append(key string, message string) error {
	// 4 Bytes for each record header
	//below is the format
	// 4B Length , 4B offset delta, 4B key length , XB key, 4B value length , YB value

	bm.mu.Lock()
	defer bm.mu.Unlock()

	//no allocation to save memory
	totalLength := int(bm.recordHeaderSize) + len(key) + len(message)

	if totalLength+4+len(bm.activeBuffer) > cap(bm.activeBuffer) {
		bm.getNewBuffer()
	}

	bm.activeBuffer = binary.BigEndian.AppendUint32(bm.activeBuffer, uint32(totalLength))
	bm.activeBuffer = binary.BigEndian.AppendUint32(bm.activeBuffer, uint32(bm.currentDeltaOffset))

	bm.currentDeltaOffset++

	bm.activeBuffer = binary.BigEndian.AppendUint32(bm.activeBuffer, uint32(len(key)))
	bm.activeBuffer = append(bm.activeBuffer, key...)
	bm.activeBuffer = binary.BigEndian.AppendUint32(bm.activeBuffer, uint32(len(message)))
	bm.activeBuffer = append(bm.activeBuffer, message...)

	// bm.mu.Unlock()
	return nil
}

func (bm *BufferManager) getNewBuffer() error {
	if len(bm.activeBuffer) > 0 {
		bm.readyQueue <- bm.activeBuffer
	}
	bm.currentDeltaOffset = 0
	bm.activeBuffer = bm.bufferPool.GetBuffer(4 * 1024)
	return nil
}

func (bm *BufferManager) Flush() error {

	bm.mu.Lock()
	defer bm.mu.Unlock()

	if len(bm.activeBuffer) == 0 {
		return nil
	}

	bm.readyQueue <- bm.activeBuffer
	bm.activeBuffer = nil
	return nil
}
