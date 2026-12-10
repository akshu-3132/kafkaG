package producer

import (
	"fmt"
	"kafkaG/internal/config"
	"net"
)

type Producer struct {
	BufferManager *BufferManager
	conn          net.Conn
}

func NewProducer(cfg config.ProducerConfig) *Producer {
	return &Producer{
		BufferManager: NewBufferManager(&cfg.ProducerStorageCOnfig),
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
	return nil
}
