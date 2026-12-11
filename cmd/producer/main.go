package main

import (
	"bufio"
	"fmt"
	"kafkaG/internal/config"
	"kafkaG/internal/producer"
	"os"
	"strings"
)

func main() {
	cfg, err := config.LoadConfig("/home/akshu/projects/kafkaG/configs/broker.yaml")
	if err != nil {
		fmt.Println("config error:", err)
		return
	}

	p := producer.NewProducer(cfg.ProducerConfig)
	if p == nil {
		fmt.Println("failed to connect to broker")
		return
	}

	reader := bufio.NewReader(os.Stdin)

	for {
		fmt.Println("\nEnter 1 to append, 0 to exit:")
		choice, err := reader.ReadString('\n')
		if err != nil {
			fmt.Println("read error:", err)
			return
		}

		switch strings.TrimSpace(choice) {
		case "1":
			fmt.Print("Enter key: ")
			key, err := reader.ReadString('\n')
			if err != nil {
				fmt.Println("read error:", err)
				return
			}

			fmt.Print("Enter message: ")
			msg, err := reader.ReadString('\n')
			if err != nil {
				fmt.Println("read error:", err)
				return
			}

			if err := p.Produce(strings.TrimSpace(key), strings.TrimSpace(msg)); err != nil {
				fmt.Println("send error:", err)
			} else {
				fmt.Println("Appended!")
			}

		case "0":
			fmt.Println("Exiting...")
			return

		default:
			fmt.Println("Invalid choice, enter 1 or 0.")
		}
	}
}
