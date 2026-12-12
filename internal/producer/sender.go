package producer

import (
	"encoding/binary"
	"fmt"
	"io"
	"kafkaG/internal/protocol"
	"net"
	"time"
)

type Sender struct {
	bm   *BufferManager
	conn net.Conn
}

func NewSender(bm *BufferManager, addr string) *Sender {
	conn, err := net.Dial("tcp", addr)
	if err != nil {
		return nil
	}
	return &Sender{
		bm:   bm,
		conn: conn,
	}
}

func (s *Sender) Run() error {
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	var offsetBuf [9]byte
	var batch []byte
	for {
		select {
		case batch = <-s.bm.readyQueue:
			if err := protocol.Write(s.conn, batch); err != nil {
				return err
			}

			if _, err := io.ReadFull(s.conn, offsetBuf[:]); err != nil {
				return err
			}

			offset := int64(binary.BigEndian.Uint64(offsetBuf[1:]))
			fmt.Println("offset:", offset)

		case <-ticker.C:
			err := s.bm.Flush()
			if err != nil {
				return err
			}
		}
		if batch != nil {
			s.bm.bufferPool.ReturnBuffer(batch)
		}

	}
}
