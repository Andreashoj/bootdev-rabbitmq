package pubsub

import (
	"context"
	"encoding/json"
	"fmt"

	amqp "github.com/rabbitmq/amqp091-go"
)

func PublishJSON[T any](ch *amqp.Channel, exchange, key string, val T) error {
	JSON, _ := json.Marshal(val)
	err := ch.PublishWithContext(context.Background(), exchange, key, false, false, amqp.Publishing{
		ContentType: "application/json",
		Body:        JSON,
	})

	if err != nil {
		return fmt.Errorf("failed publishing value: %s", err)
	}

	return nil
}

func SubscribeJSON[T any](
	conn *amqp.Connection,
	exchange,
	queueName,
	key string,
	queueType SimpleQueueType,
	handler func(T),
) error {
	ch, _, err := DeclareAndBind(conn, exchange, queueName, key, queueType)
	if err != nil {
		return fmt.Errorf("failed subcribing: %s", err)
	}

	deliveryCh, err := ch.Consume(queueName, "", false, false, false, false, nil)
	if err != nil {
		return fmt.Errorf("failed consuming queue: %s", err)
	}

	go func() {
		for delivery := range deliveryCh {
			var msg T
			err = json.Unmarshal(delivery.Body, &msg)
			if err != nil {
				fmt.Printf("failed decoding delivery body: %s", err)
			}

			handler(msg)
			err = delivery.Ack(false)
			if err != nil {
				fmt.Printf("failed acknowleding delivery: %s", err)
			}
		}
	}()

	return nil
}
