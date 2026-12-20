package main

import (
	"fmt"
	"log"
	"os"
	"os/signal"

	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/bootdotdev/learn-pub-sub-starter/internal/pubsub"
	"github.com/bootdotdev/learn-pub-sub-starter/internal/routing"
)

func main() {
	url := "amqp://guest:guest@localhost:5672/"
	conn, err := amqp.Dial(url)
	if err != nil {
		log.Fatalf("could not open the connection to RabbitMQ: %v\n", err)
	}
	defer conn.Close()
	fmt.Println("Peril: Connection successful!")

	ch, err := conn.Channel()
	if err != nil {
		log.Fatalf("could not open server channel: %v\n", err)
	}

	err = pubsub.PublishJSON(
		ch,
		routing.ExchangePerilDirect,
		routing.PauseKey,
		routing.PlayingState {
			IsPaused: true,
		},
	)
	if err != nil {
		log.Fatalf("could not publish: %v\n", err)
	}
	// wait for ctrl+c
	signalChan := make(chan os.Signal, 1)
	signal.Notify(signalChan, os.Interrupt)
	<-signalChan
	fmt.Println("Program is shutting down")
}
