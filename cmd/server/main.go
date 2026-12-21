package main

import (
	"fmt"
	"log"
	
	amqp "github.com/rabbitmq/amqp091-go"
	"github.com/bootdotdev/learn-pub-sub-starter/internal/gamelogic"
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

	
	gamelogic.PrintServerHelp()
	gameLoop:
	for {
		input := gamelogic.GetInput()
		if len(input) < 1 {
			continue
		}

		switch input[0] {
		case "pause": 
			fmt.Println("sending a pause message")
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
		case "resume":
			fmt.Println("sending a resume message")
			err = pubsub.PublishJSON(
				ch,
				routing.ExchangePerilDirect,
				routing.PauseKey,
				routing.PlayingState {
					IsPaused: false,
				},
			)
			if err != nil {
				log.Fatalf("could not publish: %v\n", err)
			}
		case "quit":
			fmt.Println("exiting")
			break gameLoop
		default:
			fmt.Printf("do not understand command '%s'\n", input[0])
		}
	}
	fmt.Println("Program is shutting down")
}
