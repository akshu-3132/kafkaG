package producer

import (
	"encoding/binary"
	"kafkaG/internal/config"
	"sync"
	"time"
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
	writePos           WritePositions
}

type WritePositions struct {
	batchSizePos       int
	batchLengthPos     int
	crcPos             int
	lastOffsetDeltaPos int
	recordCountPos     int
}

func NewBufferManager(cfg *config.ProducerStorageConfig) *BufferManager {
	return &BufferManager{
		bufferPool:         NewBufferPool(cfg),
		correlationID:      0,
		readyQueue:         make(chan []byte, cfg.MaxBytesAllowed/cfg.BufferSize),
		activeBuffer:       nil,
		currentDeltaOffset: 0,
		recordHeaderSize:   14,
	}
}

// TODO currently only supports key have more field
func (bm *BufferManager) Append(key string, message string) error {
	//below is the format
	// 4B Length ,4Btimestampdelta, 4B offset delta, 2B key length , XB key, 4B value length , YB value

	bm.mu.Lock()
	defer bm.mu.Unlock()

	//no allocation to save memory
	totalLength := int(bm.recordHeaderSize) + len(key) + len(message)

	if totalLength+4+len(bm.activeBuffer) > cap(bm.activeBuffer) {
		bm.getNewBuffer()
	}

	bm.activeBuffer = binary.BigEndian.AppendUint32(bm.activeBuffer, uint32(totalLength))

	timeStampDelta := uint32(time.Now().Unix() - bm.baseTimeStamp)

	bm.activeBuffer = binary.BigEndian.AppendUint32(bm.activeBuffer, timeStampDelta)
	bm.activeBuffer = binary.BigEndian.AppendUint32(bm.activeBuffer, uint32(bm.currentDeltaOffset))
	bm.currentDeltaOffset++

	bm.activeBuffer = binary.BigEndian.AppendUint16(bm.activeBuffer, uint16(len(key)))
	bm.activeBuffer = append(bm.activeBuffer, key...)
	bm.activeBuffer = binary.BigEndian.AppendUint32(bm.activeBuffer, uint32(len(message)))
	bm.activeBuffer = append(bm.activeBuffer, message...)

	// bm.mu.Unlock()
	return nil
}

// build the initial buffer
// place garbage value at fileds like CRC to allocate exact memory
func (bm *BufferManager) buildBuffer() error {

	//TODO take topic from config.. currently using temp topic and parition
	topic := "first"
	partition := 0

	// TCP header
	//message size
	bm.activeBuffer = binary.BigEndian.AppendUint32(bm.activeBuffer, 0)

	//ROUTING header
	// apikey,coorid, acks, topiclen,topic,partition,batchsize

	bm.activeBuffer = binary.BigEndian.AppendUint16(bm.activeBuffer, 1)
	bm.activeBuffer = binary.BigEndian.AppendUint32(bm.activeBuffer, uint32(bm.correlationID))

	bm.correlationID++

	bm.activeBuffer = binary.BigEndian.AppendUint16(bm.activeBuffer, 0)
	bm.activeBuffer = binary.BigEndian.AppendUint16(bm.activeBuffer, uint16(len(topic)))
	bm.activeBuffer = append(bm.activeBuffer, topic...)
	bm.activeBuffer = binary.BigEndian.AppendUint32(bm.activeBuffer, uint32(partition))

	//store batchsize pos
	bm.writePos.batchSizePos = len(bm.activeBuffer)
	bm.activeBuffer = binary.BigEndian.AppendUint32(bm.activeBuffer, 0)

	bm.activeBuffer = binary.BigEndian.AppendUint64(bm.activeBuffer, 0) //will be written by broker

	//store batchlength pos
	bm.writePos.batchLengthPos = len(bm.activeBuffer)
	bm.activeBuffer = binary.BigEndian.AppendUint32(bm.activeBuffer, 0)

	bm.activeBuffer = binary.BigEndian.AppendUint32(bm.activeBuffer, 0) // leaderepoch will be written by broker

	//crc pos
	bm.writePos.crcPos = len(bm.activeBuffer)
	bm.activeBuffer = binary.BigEndian.AppendUint32(bm.activeBuffer, 0)

	//Attributes to control replica currently set to 0 to one leader
	bm.activeBuffer = binary.BigEndian.AppendUint16(bm.activeBuffer, 0)

	//lastoffset delta pos
	bm.writePos.lastOffsetDeltaPos = len(bm.activeBuffer)
	bm.activeBuffer = binary.BigEndian.AppendUint32(bm.activeBuffer, 0)

	//timestamp filled
	bm.baseTimeStamp = time.Now().Unix()
	bm.activeBuffer = binary.BigEndian.AppendUint64(bm.activeBuffer, uint64(bm.baseTimeStamp))

	//recordscount pos
	bm.writePos.recordCountPos = len(bm.activeBuffer)
	bm.activeBuffer = binary.BigEndian.AppendUint32(bm.activeBuffer, 0)

	return nil
}

func (bm *BufferManager) processBuffer() error {
	//records count
	binary.BigEndian.PutUint32(bm.activeBuffer[bm.writePos.recordCountPos:bm.writePos.recordCountPos+4], uint32(bm.currentDeltaOffset))

	//lastoffset delta
	binary.BigEndian.PutUint32(bm.activeBuffer[bm.writePos.lastOffsetDeltaPos:bm.writePos.lastOffsetDeltaPos+4], uint32(bm.currentDeltaOffset-1))

	//batch length
	binary.BigEndian.PutUint32(bm.activeBuffer[bm.writePos.batchLengthPos:bm.writePos.batchLengthPos+4], uint32(len(bm.activeBuffer[bm.writePos.batchLengthPos+4:])))

	//TODO calculate CRC and put it

	//batch size
	binary.BigEndian.PutUint32(bm.activeBuffer[bm.writePos.batchSizePos:bm.writePos.batchSizePos+4], uint32(len(bm.activeBuffer[bm.writePos.batchSizePos+4:])))

	//message size
	binary.BigEndian.PutUint32(bm.activeBuffer[0:4], uint32(len(bm.activeBuffer[4:])))
	return nil
}

func (bm *BufferManager) getNewBuffer() error {
	if len(bm.activeBuffer) > 0 {
		bm.processBuffer()
		bm.readyQueue <- bm.activeBuffer
	}
	bm.currentDeltaOffset = 0
	bm.activeBuffer = bm.bufferPool.GetBuffer(4 * 1024)
	bm.buildBuffer()
	return nil
}

func (bm *BufferManager) Flush() error {

	bm.mu.Lock()
	defer bm.mu.Unlock()

	if len(bm.activeBuffer) == 0 {
		return nil
	}

	bm.processBuffer()

	select {
	case bm.readyQueue <- bm.activeBuffer:
		bm.activeBuffer = nil
		bm.currentDeltaOffset = 0
	default:

	}
	return nil
}
