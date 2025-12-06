package pubsub

import (
	"encoding/json"
	amqp "github.com/rabbitmq/amqp091-go"
	"log"
	"context"
	"bytes"
	"encoding/gob"
)

type SimpleQueueType int

const (
	Durable SimpleQueueType = iota
	Transient
)

type Acktype int 

const (
	Ack Acktype = iota 
	NackRequeue
	NackDiscard
)

func PublishJSON[T any](ch *amqp.Channel, exchange, key string, val T) error {
	jsonBytes, err := json.Marshal(val)
	if err != nil {
		return err
	}
	
	err = ch.PublishWithContext(context.Background(), exchange, key, false, false,
				amqp.Publishing{
					ContentType: "application/json",
					Body: jsonBytes,
				})
	if err != nil {
		return err
	}
	return nil
}

func PublishGob[T any](ch *amqp.Channel, exchange, key string, val T) error {
	var buffer bytes.Buffer
	encoder := gob.NewEncoder(&buffer)
	err := encoder.Encode(val)
	if err != nil {
		return err
	}

	err = ch.PublishWithContext(context.Background(), exchange, key, false, false,
				amqp.Publishing{
					ContentType: "application/gob",
					Body: buffer.Bytes(),
				})
	if err != nil {
		return err
	}
	return nil
}

func SubscribeJSON[T any](conn *amqp.Connection, exchange, queueName, key string, queueType SimpleQueueType, handler func(T) Acktype) error {
	unmarshaller := func(data []byte) (T, error) {
		var val T
		if err := json.Unmarshal(data, &val); err != nil {
			return val, err
		}
		return val, nil
	}
	return subscribe(conn, exchange, queueName, key, queueType, handler, unmarshaller)
}

func SubscribeGob[T any](conn *amqp.Connection, exchange, queueName, key string,  queueType SimpleQueueType, handler func(T) Acktype) error {
	unmarshaller := func(data []byte) (T, error) {
		var val T
		buffer := bytes.NewReader(data)
		decoder := gob.NewDecoder(buffer)
		err := decoder.Decode(&val)
		if err != nil {
			return val, err
		}
		return val, nil
	}
	return subscribe(conn, exchange, queueName, key, queueType, handler, unmarshaller)
}

func subscribe[T any](conn *amqp.Connection, exchange, queueName, key string, queueType SimpleQueueType, handler func(T) Acktype, unmarshaller func([]byte) (T, error)) error {
	ch, _, err := DeclareAndBind(conn, exchange, queueName, key, queueType)
	if err != nil {
		return err
	}
	
	ch.Qos(10, 0, false)
	deliveryChan, err := ch.Consume(queueName, "", false, false, false, false, nil)
	if err != nil {
		return err
	}

	go func() {
		for delivery := range deliveryChan {
			state, err := unmarshaller(delivery.Body)
			if  err != nil {
				//fmt.Printf("Error unmarshalling message: %v", err)
				continue
			}
			switch handler(state) {
			case Ack:
				delivery.Ack(false)
				log.Println("Acked the response")
			case NackRequeue:
				delivery.Nack(false, true)
				log.Println("NackRequeued the response")
			case NackDiscard:
				delivery.Nack(false, false)
				log.Println("NackDiscarded the response")
			}
		}
	}()

	return nil
}

func DeclareAndBind(conn *amqp.Connection, exchange, queueName, key string, queueType SimpleQueueType) (*amqp.Channel, amqp.Queue, error) {
	ch, err := conn.Channel()
	if err != nil {
		return nil, amqp.Queue{}, err
	}
	var (
		durableArg bool = false
		autoDelete bool = false
		exclusive bool = false
	)

	switch queueType {
		case Durable:
			durableArg = true
		case Transient:
			autoDelete = true
			exclusive = true
	}

	queue, err := ch.QueueDeclare(queueName, durableArg, autoDelete, exclusive, false, 				amqp.Table{"x-dead-letter-exchange": "peril_dlx"})
	if err != nil {
		return nil, amqp.Queue{}, err
	}

	err = ch.QueueBind(queueName, key, exchange, false, nil)
	if err != nil {
		return nil, amqp.Queue{}, err
	}

	return ch, queue, nil
}
			
