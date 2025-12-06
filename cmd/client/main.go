package main

import (
	"fmt"
	amqp "github.com/rabbitmq/amqp091-go"
	"log"
	"github.com/bootdotdev/learn-pub-sub-starter/internal/gamelogic"
	"github.com/bootdotdev/learn-pub-sub-starter/internal/pubsub"
	"github.com/bootdotdev/learn-pub-sub-starter/internal/routing"
	//"os"
	//"os/signal"
	"strconv"
)

func main() {
	fmt.Println("Starting Peril client...")
	const connStr = "amqp://guest:guest@localhost:5672/"
	amqpConn, err := amqp.Dial(connStr)
	if err != nil {
		log.Fatal(err)
	}
	defer amqpConn.Close()
	fmt.Println("RabbitMQ connection was successful")

	amqpChan, err := amqpConn.Channel()
	if err != nil {
		log.Fatal(err)
	}

	username, err := gamelogic.ClientWelcome()
	if err != nil {
		log.Fatal(err)
	}
	
	pauseQueueName := routing.PauseKey + "." + username
	moveQueueName := routing.ArmyMovesPrefix + "." + username
	
/*	ch, queue, err := pubsub.DeclareAndBind(amqpConn, routing.ExchangePerilDirect,
				pauseQueue, routing.PauseKey, pubsub.Transient) 
	if err != nil {
		log.Fatal(err)
	}
	_, _ = ch, queue */

	gamestate := gamelogic.NewGameState(username)
	
	err = pubsub.SubscribeJSON(amqpConn, routing.ExchangePerilDirect, pauseQueueName, routing.PauseKey, pubsub.Transient, handlerPause(gamestate)) 
	if err != nil {
		log.Fatal(err)
	}

	err = pubsub.SubscribeJSON(amqpConn, routing.ExchangePerilTopic, moveQueueName, routing.ArmyMovesPrefix + ".*", pubsub.Transient, handlerMove(gamestate, amqpChan))
	if err != nil {
		log.Fatal(err)
	}

	err = pubsub.SubscribeJSON(amqpConn, routing.ExchangePerilTopic, "war", "war.*", pubsub.Durable, handlerWar(gamestate, amqpChan))
	if err != nil {
		log.Fatal(err)
	}

	for {
		input := gamelogic.GetInput()
		if len(input) == 0 {
			continue
		}
		switch input[0] {
			case "spawn":
				err = gamestate.CommandSpawn(input)
				if err != nil {
					fmt.Printf("failed to spawn unit: %v\n", err)
				}
			case "move":
				mvRes, err := gamestate.CommandMove(input)
				if err != nil {
					fmt.Printf("failed to move unit: %v\n", err)
				} else {
					pubsub.PublishJSON(amqpChan, routing.ExchangePerilTopic, moveQueueName, mvRes) 
					fmt.Printf("Moved %v's units (%v) to %v\n", mvRes.Player.Username, mvRes.Units, mvRes.ToLocation)
				}
			case "status":
				gamestate.CommandStatus()
			case "help":
				gamelogic.PrintClientHelp()
			case "spam":
				if len(input) == 1 {
					fmt.Println("spam requires an amount.")
					continue
				}
				count, err := strconv.Atoi(input[1])
				if err != nil {
					fmt.Printf("error converting to int: %v", err)
				}
				for i:=0; i<count; i++ {
					message := gamelogic.GetMaliciousLog()
					publishGameLog(amqpChan, 
						routing.ExchangePerilTopic,
						username,
						message)
				}
			case "quit":
				fmt.Println("Peril client is shutting down...")
				return
			default:
				fmt.Println("I do not understand the command.")
		}
	}
	

	// wait for ctrl+c
//	signalChan := make(chan os.Signal, 1)
//	signal.Notify(signalChan, os.Interrupt)
//	<-signalChan
//	fmt.Println("Peril client is shutting down...")
}
