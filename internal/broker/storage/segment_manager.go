package storage

import (
	"encoding/binary"
	"fmt"
	"kafkaG/internal/config"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
)

type SegmentManager struct {
	mu            sync.Mutex
	DirPath       string
	Segments      []*Segment
	StorageConfig *config.BrokerStorageConfig
}

// create a new segment manager
func NewSegmentManager(dirPath string, storageConfig *config.BrokerStorageConfig) (*SegmentManager, error) {
	//create segment with offset 0 for the first ime
	segment, err := NewSegment(storageConfig, 0)
	if err != nil {
		return nil, err
	}

	// fmt.Println("Max segment size : ", storageConfig.MaxSegmentSize)

	return &SegmentManager{
		DirPath:       dirPath,
		Segments:      []*Segment{segment},
		StorageConfig: storageConfig,
	}, nil
}

// create a new segmment
func (sm *SegmentManager) createSegment(offset int64) (*Segment, error) {
	segment, err := NewSegment(sm.StorageConfig, offset)
	if err != nil {
		return nil, err
	}
	// append to the correct list
	sm.Segments = append(sm.Segments, segment)
	return segment, nil
}

// writeRecord
func (sm *SegmentManager) WriteRecord(buffer []byte) (int64, error) {

	topicLength := binary.BigEndian.Uint16(buffer[8:10])
	topic := string(buffer[10 : 10+int(topicLength)])

	pos := 10 + int(topicLength)
	partition := binary.BigEndian.Uint32(buffer[pos : pos+4])
	batchSize := binary.BigEndian.Uint32(buffer[pos+4 : pos+8])
	pos = pos + 8
	routingEndPos := pos

	recordsCount := binary.BigEndian.Uint32(buffer[pos+34 : pos+38])

	fmt.Println(topic, partition, batchSize)

	// lock the write to ensure thread safety
	sm.mu.Lock()
	defer sm.mu.Unlock()

	//TODO get the segment based on topic and parition
	lastSegment := sm.Segments[len(sm.Segments)-1]
	if lastSegment.Log.ByteOffset+int64(batchSize) > sm.StorageConfig.MaxSegmentSize {
		newSegment, err := sm.createSegment(lastSegment.NextOffset)

		if err != nil {
			return -1, err
		}
		lastSegment = newSegment
	}

	//put baseoffset in the buffer
	binary.BigEndian.PutUint64(buffer[pos:pos+8], uint64(lastSegment.NextOffset))

	//TODO verify crc

	if lastSegment.Index.ShouldIndexEntry(lastSegment.Log.ByteOffset) {
		lastSegment.Index.AddEntry(lastSegment.NextOffset, lastSegment.Log.ByteOffset)
	}

	lastSegment.Log.Append(buffer[routingEndPos : routingEndPos+int(batchSize)])
	returnOffset := lastSegment.NextOffset

	fmt.Println("REQUEST RECEIVED WITH RECORDS COUNT : ", recordsCount)
	lastSegment.NextOffset += int64(recordsCount)
	return returnOffset, nil
}

// readRecords for the given offset
func (sm *SegmentManager) ReadRecord(targetOffset int64) (*Record, error) {
	//binary search to find the segment which contains the offset
	low := 0
	high := len(sm.Segments) - 1

	for low <= high {
		mid := low + (high-low)/2
		segment := sm.Segments[mid]
		if targetOffset >= segment.FirstOffset && targetOffset <= segment.NextOffset-1 {
			return segment.readRecord(targetOffset)
		} else if targetOffset < segment.FirstOffset {
			high = mid - 1
		} else {
			low = mid + 1
		}
	}
	return nil, fmt.Errorf("record with offset %d not found in any segment", targetOffset)
}

// when restart it will called
// look at the files in the directory and create the segments for each file
// also read the index and log file to get the first and last offset
func (sm *SegmentManager) RecoverSegments() error {
	entries, err := os.ReadDir(sm.DirPath)
	if err != nil {
		return fmt.Errorf("failed to read directory: %w", err)
	}

	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		if filepath.Ext(entry.Name()) == ".log" {

			offsetStr := strings.TrimSuffix(entry.Name(), ".log")
			offset, err := strconv.ParseInt(offsetStr, 10, 64)
			if err != nil {
				return fmt.Errorf("failed to parse offset from log file name: %w", err)
			}
			startingOffset := offset
			segment, err := RecoverSegment(filepath.Join(sm.DirPath, offsetStr), startingOffset, sm.StorageConfig.IndexInterval)

			if err != nil {
				return fmt.Errorf("failed to create segment: %w", err)
			}

			sm.Segments = append(sm.Segments, segment)
		}
	}
	return nil
}
