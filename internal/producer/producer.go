package producer

import (
	"fmt"
	"kafkaG/internal/config"
	"kafkaG/internal/protocol"
	"net"
)

type Producer struct {
	BufferPool    *BufferPool
	CorrelationID int64
	conn          net.Conn
}

func NewProducer(cfg config.ProducerConfig) *Producer {
	return &Producer{
		BufferPool:    NewBufferPool(&cfg.ProducerStorageCOnfig),
		CorrelationID: 0,
	}
}

func (p *Producer) Connect(addr string) error {

	conn, err := net.Dial("tcp", addr)
	if err != nil {
		return fmt.Errorf("Failed to connect to the server")
	}
	p.conn = conn
	return nil
}

func (p *Producer) closeConn(conn net.Conn) error {
	err := conn.Close()
	if err != nil {
		return err
	}
	return nil
}

func (p *Producer) Send(buffer []byte) error {
	err := protocol.Write(p.conn, buffer)
	if err != nil {
		return err
	}
	return err
}
