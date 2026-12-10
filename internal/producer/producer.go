package producer

import (
	"kafkaG/internal/config"
)

type Producer struct {
	BufferManager *BufferManager
	Sender        *Sender
}

func NewProducer(cfg config.ProducerConfig) *Producer {
	bm := NewBufferManager(&cfg.ProducerStorageCOnfig)
	sender := NewSender(bm, "localhost:9092")

	return &Producer{
		BufferManager: bm,
		Sender:        sender,
	}
}

func (p *Producer) Send(buffer []byte) error {
	return nil
}
