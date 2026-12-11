package producer

import (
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
	ticker := time.NewTicker(5 * time.Millisecond)
	defer ticker.Stop()
	for {
		var batch []byte = nil
		select {
		case batch = <-s.bm.readyQueue:
			err := protocol.Write(s.conn, batch)
			if err != nil {
				return err
			}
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
