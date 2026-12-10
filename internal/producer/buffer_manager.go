package producer

import (
	"kafkaG/internal/config"
	"sync"
)

type BufferManager struct {
	bufferPool    *BufferPool
	correlationID int64
	readyQueue    chan []byte
	mu            sync.Mutex
	activeBuffer  []byte
}

func NewBufferManager(cfg *config.ProducerStorageConfig) *BufferManager {
	return &BufferManager{
		bufferPool:    NewBufferPool(cfg),
		correlationID: 0,
		readyQueue:    make(chan []byte, cfg.MaxBytesAllowed/cfg.BufferSize),
		activeBuffer:  nil,
	}
}
