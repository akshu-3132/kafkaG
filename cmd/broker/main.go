package main

import (
	"kafkaG/internal/broker"
)

func main() {
	srv := broker.New(":9092")
	if err := srv.Start(); err != nil {
		panic(err)
	}
}
