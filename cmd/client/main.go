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

	username, err := gamelogic.ClientWelcome()

	if err != nil {
		log.Fatalf("could not get username: %v", err)
	}

	fmt.Println("Starting Peril client...")

	_, queue, err := pubsub.DeclareAndBind(
		conn,
		routing.ExchangePerilDirect,
		fmt.Sprintf("%s.%s", routing.PauseKey, username),
		routing.PauseKey,
		pubsub.Transient,
	) 
	
	if err != nil {
		log.Fatalf("could not subscribe: %v", err)
	}

	fmt.Printf("queue %v declared and bound!\n", queue.Name)
	
	gs := gamelogic.NewGameState(username)
	err = pubsub.SubscribeJSON(
		conn,
		routing.ExchangePerilDirect,
		fmt.Sprintf("%s.%s", routing.PauseKey, username),
		routing.PauseKey,
		pubsub.Transient,
		handlerPause(gs),
	)

	if err != nil {
		log.Fatalf("could not subscribe json: %v", err)
	}

	clientLoop:
	for {
		input := gamelogic.GetInput()
		if len(input) < 1 {
			continue
		}

		switch input[0] {
		case "spawn": 
			err = gs.CommandSpawn(input)
			if err != nil {
				log.Printf("could not spawn: %v", err)
				continue
			}
		case "move":
			_, err = gs.CommandMove(input)	
			if err != nil {
				log.Printf("could not publish: %v\n", err)
				continue
			}
		case "status":
			gs.CommandStatus()
		case "spam":
			fmt.Println("Spamming not allowed yet!")
		case "help":
			gamelogic.PrintClientHelp()
		case "quit":
			gamelogic.PrintQuit()
			break clientLoop
		default:
			fmt.Println("unknown command")
		}

	}
	fmt.Println("Client is shutting down")
}
