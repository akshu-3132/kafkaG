package main

import (
	"fmt"
	"kafkaG/internal/config"
	"kafkaG/internal/producer"
)

func main() {
	cfg, err := config.LoadConfig("/home/akshu/projects/kafkaG/configs/broker.yaml")
	if err != nil {
		fmt.Println("Error loading config:", err)
	}
	p := producer.NewProducer(cfg.ProducerConfig)
	//TODO hardcoded address
	p.Connect("localhost:9092")
	// p.TempSend("hello")
}
