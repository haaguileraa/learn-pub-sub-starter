package pubsub

import (
	"context"
	"encoding/json"
	"fmt"

	amqp "github.com/rabbitmq/amqp091-go"
)

type AckType int

const (
	Ack AckType = iota
	NackRequeue
	NackDiscard
)

func PublishJSON[T any](ch *amqp.Channel, exchange, key string, val T) error {
	data, err := json.Marshal(val)
	if err != nil {
		return fmt.Errorf("could not marshal data: %w", err)
	}
	err = ch.PublishWithContext(
		context.Background(),
		exchange,
		key,
		false,
		false,
		amqp.Publishing {
			ContentType: "application/json",
			Body: data,
		},
	)
	if err != nil {
		return fmt.Errorf("could not send publishing: %w", err)
	}
	return nil
}

func SubscribeJSON[T any](
    conn *amqp.Connection,
    exchange,
    queueName,
    key string,
    queueType SimpleQueueType,
    handler func(T) AckType,
) error {
	ch, queue, err := DeclareAndBind(
		conn,
		exchange,
		queueName,
		key,
		queueType,
	)	
	if err != nil {
		return err
	}
	
	deliveryCh, err := ch.Consume(
		queue.Name, //queue
		"",         //consumer
		false,      // auto-ack
		false,      // exclusive
		false,      // no-local
		false,      // no-wait
		nil,        // args 
	)
	if err != nil {
		return fmt.Errorf("could not consume messages: %w", err)
	}
	go func() {
		defer ch.Close()
		for delivery := range deliveryCh {
			var msg T
			if err := json.Unmarshal(delivery.Body, &msg); err != nil {
				fmt.Printf("could not unmarshal message: %v\n", err)
				continue
			}
			ack := handler(msg)
			switch ack {
			case Ack:
				delivery.Ack(false)
				fmt.Println("ack")
			case NackRequeue:
				delivery.Nack(false, true)
				fmt.Println("NackRequeue")
			case NackDiscard:
				delivery.Nack(false, false)
				fmt.Println("NackDiscard")
			}
		}
	}()
	return nil
}
