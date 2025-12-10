package pubsub

import (
	"fmt"

	amqp "github.com/rabbitmq/amqp091-go"
)

type SimpleQueueType string

const (
	SimpleQueueTypeDurable   SimpleQueueType = "durable"
	SimpleQueueTypeTransient SimpleQueueType = "transient"
)

func DeclareAndBind(
	conn *amqp.Connection,
	exchange,
	queueName,
	key string,
	queueType SimpleQueueType,
) (*amqp.Channel, amqp.Queue, error) {
	ch, _ := conn.Channel()
	durable := false
	autoDelete := false
	exclusive := false

	if queueType == SimpleQueueTypeDurable {
		durable = true
	}

	if queueType == SimpleQueueTypeTransient {
		autoDelete = true
		exclusive = true
	}

	queue, _ := ch.QueueDeclare(queueName, durable, autoDelete, exclusive, false, nil)
	err := ch.QueueBind(queueName, key, exchange, false, nil)
	if err != nil {
		fmt.Printf("failed binding the queue: %s", err)
	}

	return ch, queue, nil
}
