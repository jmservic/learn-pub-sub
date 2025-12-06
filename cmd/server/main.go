package main

import (
	"fmt"
	amqp "github.com/rabbitmq/amqp091-go"
	//"os"
	//"os/signal"
	//"syscall"
	"log"
	"github.com/bootdotdev/learn-pub-sub-starter/internal/pubsub"
	"github.com/bootdotdev/learn-pub-sub-starter/internal/routing"
	"github.com/bootdotdev/learn-pub-sub-starter/internal/gamelogic"
)

func main() {
	fmt.Println("Starting Peril server...")
	const connStr = "amqp://guest:guest@localhost:5672/"
	amqpConn, err := amqp.Dial(connStr)
	if err != nil {
		log.Fatal(err)	
	}
	defer amqpConn.Close()
	fmt.Println("RabbitMQ connection was successful")

	amqpChan, err :=  amqpConn.Channel()
	if err != nil {
		log.Fatal(err)
	}

	err = pubsub.SubscribeGob(amqpConn, routing.ExchangePerilTopic, routing.GameLogSlug, routing.GameLogSlug + ".*", pubsub.Durable, handlerLog)  
	if err != nil {
		log.Fatal(err)
	}
	
	gamelogic.PrintServerHelp()

	for {
		input := gamelogic.GetInput()
		if len(input) == 0 {
			continue
		}
		switch input[0] {
			case "pause":
				fmt.Println("Sending pause message")
				pubsub.PublishJSON(amqpChan, routing.ExchangePerilDirect, routing.PauseKey,
					routing.PlayingState{ IsPaused: true })
			case "resume":
				fmt.Println("Sending resume message")
				pubsub.PublishJSON(amqpChan, routing.ExchangePerilDirect, routing.PauseKey,
					routing.PlayingState{ IsPaused: false })
			case "quit":
				fmt.Println("Peril server is shutting down...")
				return
			default:
				fmt.Println("I do not understand the command.")

		}
	}

//	signalChan := make(chan os.Signal, 1)
	// wait for ctrl+c
//	signal.Notify(signalChan, syscall.SIGINT, syscall.SIGTERM)
//	<-signalChan

}
