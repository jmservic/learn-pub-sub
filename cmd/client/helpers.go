package main

import (
	"github.com/bootdotdev/learn-pub-sub-starter/internal/routing"
	"github.com/bootdotdev/learn-pub-sub-starter/internal/pubsub"
	amqp "github.com/rabbitmq/amqp091-go"
	"time"
)

func publishGameLog(ch *amqp.Channel, exchange, username, message string) error {
	gl := routing.GameLog{
		CurrentTime: time.Now(),
		Message: message,
		Username: username,
	} 

	return pubsub.PublishGob(ch, exchange, routing.GameLogSlug + "." + username, gl)
}
