package producer

import (
	"kafkaG/internal/config"
)

type Producer struct {
	bm     *BufferManager
	Sender *Sender
}

func NewProducer(cfg config.ProducerConfig) *Producer {
	bmr := NewBufferManager(&cfg.ProducerStorageCOnfig)
	sender := NewSender(bmr, "localhost:9092")

	go sender.Run()
	return &Producer{
		bm:     bmr,
		Sender: sender,
	}
}

func (p *Producer) Produce(key string, message string) error {
	return p.bm.Append(key, message)
}
