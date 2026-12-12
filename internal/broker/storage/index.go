package storage

import (
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
)

type Index struct {
	File                  *os.File
	LastIndexedByteOffset int64
	IndexInterval         int64
	EntryCount            int64
}

func OpenIndex(FilePath string, IndexInterval int64) (*Index, error) {
	dirPath := filepath.Dir(FilePath)
	if err := os.MkdirAll(dirPath, 0755); err != nil {
		return nil, fmt.Errorf("failed to create index directory: %w", err)
	}
	file, err := os.OpenFile(FilePath, os.O_APPEND|os.O_CREATE|os.O_RDWR, 0644)
	if err != nil {
		return nil, fmt.Errorf("failed to open index file: %w", err)
	}
	return &Index{
		File:                  file,
		LastIndexedByteOffset: 0,
		IndexInterval:         IndexInterval,
		EntryCount:            0,
	}, nil
}

func (idx *Index) ShouldIndexEntry(currentByteOffset int64) bool {
	if currentByteOffset-idx.LastIndexedByteOffset >= idx.IndexInterval {
		return true
	} else if idx.EntryCount == 0 {
		return true
	}
	return false
}

func (idx *Index) AddEntry(byteOffset int64) error {

	var buff [16]byte
	binary.BigEndian.PutUint64(buff[:9], uint64(byteOffset))
	binary.BigEndian.PutUint64(buff[9:16], uint64(idx.LastIndexedByteOffset))

	// TODO handle partial failure write here also, rollback ;)
	bytesToBeWritten := 16
	for bytesToBeWritten > 0 {
		bytesWritten, err := idx.File.Write(buff[len(buff)-bytesToBeWritten:])
		if err != nil {
			return fmt.Errorf("Error writing index entry to file: %v\n", err)
		}
		if bytesWritten == 0 {
			return fmt.Errorf("No bytes written to index file")
		}
		bytesToBeWritten -= bytesWritten
	}
	idx.EntryCount++
	idx.LastIndexedByteOffset = byteOffset
	return nil
}

func (idx *Index) ReadEntryAt(position int64) (*IndexEntry, error) {
	if position < 0 {
		return nil, fmt.Errorf("Invalid index entry position")
	}
	buffer := make([]byte, 16)
	_, err := idx.File.ReadAt(buffer, position*16)
	if err != nil {
		return nil, fmt.Errorf("Error reading index entry from file: %v\n", err)
	}
	IndexEntry, err := decodeIndexEntry(buffer)
	if err != nil {
		return nil, fmt.Errorf("Error decoding index entry: %v\n", err)
	}
	return IndexEntry, nil
}

// returnts the index entry for the given offset if it exists,
// otherwise returns the closest entry with a lower offset
func (idx *Index) GetEntry(offset int64) (*IndexEntry, bool) {
	low, high := int64(0), idx.EntryCount-1
	for low <= high {
		mid := low + (high-low)/2
		entry, err := idx.ReadEntryAt(mid)
		if err != nil {
			return nil, false
		}
		if entry.Offset == offset {
			return entry, true
		} else if entry.Offset < offset {
			low = mid + 1
		} else {
			high = mid - 1
		}
	}
	if high < 0 {
		return nil, false
	}
	closestEntry, err := idx.ReadEntryAt(high)
	if err != nil {
		return nil, false
	}
	return closestEntry, false
}

func (idx *Index) Close() error {
	if err := idx.File.Close(); err != nil {
		return fmt.Errorf("failed to close index file: %w", err)
	}
	return nil
}
