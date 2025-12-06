package main

import (
	"github.com/bootdotdev/learn-pub-sub-starter/internal/gamelogic"
	"github.com/bootdotdev/learn-pub-sub-starter/internal/routing"
	"github.com/bootdotdev/learn-pub-sub-starter/internal/pubsub"
	"fmt"
	amqp "github.com/rabbitmq/amqp091-go"
)

func handlerPause(gs *gamelogic.GameState) func(routing.PlayingState) pubsub.Acktype {
	return func(state routing.PlayingState) pubsub.Acktype {
		defer fmt.Print("> ")	
		gs.HandlePause(state)
		return pubsub.Ack
	}
}

func handlerMove(gs *gamelogic.GameState, ch *amqp.Channel) func(gamelogic.ArmyMove) pubsub.Acktype {
	return func(state gamelogic.ArmyMove) pubsub.Acktype {
		defer fmt.Print("> ")
		switch gs.HandleMove(state) {
		case gamelogic.MoveOutComeSafe:
			return pubsub.Ack
		case gamelogic.MoveOutcomeMakeWar:
			err := pubsub.PublishJSON(ch, routing.ExchangePerilTopic,
				routing.WarRecognitionsPrefix + "." + gs.Player.Username,
				gamelogic.RecognitionOfWar{
					Attacker: state.Player,
					Defender: gs.GetPlayerSnap(),
				})
			if err != nil {
				fmt.Printf("err :%s\n", err)
				return pubsub.NackRequeue
			}
			return pubsub.Ack
		case gamelogic.MoveOutcomeSamePlayer:
			return pubsub.NackDiscard
		default:
			fmt.Println("error: unknown move outcome")
			return pubsub.NackDiscard
		}
	}
}

func handlerWar(gs *gamelogic.GameState, ch *amqp.Channel) func(gamelogic.RecognitionOfWar) pubsub.Acktype {
	return func(state gamelogic.RecognitionOfWar) pubsub.Acktype {
		defer fmt.Print("> ")

		var message string

		outcome, winner, loser := gs.HandleWar(state)
		switch outcome {
		case gamelogic.WarOutcomeNotInvolved:
			return pubsub.NackRequeue
		case gamelogic.WarOutcomeNoUnits:
			return pubsub.NackDiscard
		case gamelogic.WarOutcomeOpponentWon, gamelogic.WarOutcomeYouWon:
			message = winner + " won a war against " + loser
		case gamelogic.WarOutcomeDraw:
			message = "A war between " + winner + " and " + loser + " resulted in a draw"
		default:
			fmt.Println("error: unknown war result.")
			return pubsub.NackDiscard
		}

		err := publishGameLog(ch, routing.ExchangePerilTopic, 
				state.Attacker.Username, message)
		if err != nil {
			fmt.Printf("error publishing the game log: %v\n", err)
			return pubsub.NackRequeue
		}

		return pubsub.Ack
	}
}
