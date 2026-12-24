package main

import (
	"fmt"
	"log"
	"strconv"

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

	publishCh, err := conn.Channel()
	if err != nil {
		log.Fatalf("could not open client channel: %v\n", err)
	}

	username, err := gamelogic.ClientWelcome()

	if err != nil {
		log.Fatalf("could not get username: %v", err)
	}

	fmt.Println("Starting Peril client...")
	
	gs := gamelogic.NewGameState(username)
	// pause queue
	err = pubsub.SubscribeJSON(
		conn,
		routing.ExchangePerilDirect,
		fmt.Sprintf("%s.%s", routing.PauseKey, gs.GetUsername()),
		routing.PauseKey,
		pubsub.Transient,
		handlerPause(gs),
	)

	if err != nil {
		log.Fatalf("could not subscribe to pause: %v", err)
	}
	
	// move queue
	err = pubsub.SubscribeJSON(
		conn,
		routing.ExchangePerilTopic,
		fmt.Sprintf("%s.%s", routing.ArmyMovesPrefix, gs.GetUsername()),
		fmt.Sprintf("%s.%s", routing.ArmyMovesPrefix, "*"), // all players
		pubsub.Transient,
		handlerMove(gs, publishCh),
	)

	if err != nil {
		log.Fatalf("could not subscribe to army moves: %v", err)
	}
	
	// war consumer
	err = pubsub.SubscribeJSON(
		conn,
		routing.ExchangePerilTopic,
		routing.WarRecognitionsPrefix,
		fmt.Sprintf("%s.%s", routing.WarRecognitionsPrefix, "*"),
		pubsub.Durable,
		handlerWar(gs, publishCh),
	)

	if err != nil {
		log.Fatalf("could not subscribe to war declaration: %v", err)
	}

	err = pubsub.SubscribeBlob(
		conn,
		routing.ExchangePerilTopic,
		routing.GameLogSlug,
		fmt.Sprintf("%s.%s", routing.GameLogSlug, "*"),
		pubsub.Durable,
		handlerLog,
	)

	if err != nil {
		log.Fatalf("could not subscribe to logs: %v", err)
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
			move, err := gs.CommandMove(input)	
			if err != nil {
				log.Printf("could not move: %v\n", err)
				continue
			}
			err = pubsub.PublishJSON(
				publishCh,
				routing.ExchangePerilTopic,
				fmt.Sprintf("%s.%s", routing.ArmyMovesPrefix, move.Player.Username),
				move,
			)
			if err != nil {
				log.Printf("could not publish: %v\n", err)
				continue
			}
			log.Printf("moved to: %v\n", move)

		case "status":
			gs.CommandStatus()
		case "spam":
			if len(input) < 2 {
				fmt.Println("times parameter not found. Usage: \"spam <n times>\", e.g., \"spam 10\"")
				continue
			}
			n, err := strconv.Atoi(input[1])
			if err != nil {
				log.Printf("invalid integer: %v\n", err)
				continue
			}
			for _ = range n {
				maliciousLog := gamelogic.GetMaliciousLog()
				err := publishGameLog(
					publishCh,
					gs.GetUsername(),
					maliciousLog,
				) 
				if err != nil {
					log.Printf("could not publish JSON: %v\n", err)
					continue
				}
			}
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
