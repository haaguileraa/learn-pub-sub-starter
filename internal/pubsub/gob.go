package pubsub

import (
	"context"
	"bytes"
	"encoding/gob"
	"fmt"

	amqp "github.com/rabbitmq/amqp091-go"
)

func PublishGob[T any](ch *amqp.Channel, exchange, key string, val T) error {
	var data bytes.Buffer
	encoder := gob.NewEncoder(&data)
	if err := encoder.Encode(val); err != nil {
		return fmt.Errorf("could not encode data: %w", err)
	}
	err := ch.PublishWithContext(
		context.Background(),
		exchange,
		key,
		false,
		false,
		amqp.Publishing {
			ContentType: "application/gob",
			Body: data.Bytes(),
		},
	)
	if err != nil {
		return fmt.Errorf("could not send publishing: %w", err)
	}
	return nil
}

func SubscribeBlob[T any](
    conn *amqp.Connection,
    exchange,
    queueName,
    key string,
    queueType SimpleQueueType,
    handler func(T) AckType,
) error {
	return subscribe(
		conn,
		exchange,
		queueName,
		key,
		queueType,
		handler,
		func(data []byte) (T, error) {
			dec := gob.NewDecoder(bytes.NewReader(data))
			var val T
			err := dec.Decode(&val)
			return val, err
		},
	)
}
