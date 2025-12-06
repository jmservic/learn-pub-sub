package main

import (
	"fmt"
	//"os"
	//"os/signal"
	//"syscall"
	"github.com/bootdotdev/learn-pub-sub-starter/internal/pubsub"
	"github.com/bootdotdev/learn-pub-sub-starter/internal/routing"
	"github.com/bootdotdev/learn-pub-sub-starter/internal/gamelogic"
)

func handlerLog(gl routing.GameLog) pubsub.Acktype {
	defer fmt.Print("> ")
	err := gamelogic.WriteLog(gl)
	if err != nil {
		fmt.Println(err)
		return pubsub.NackRequeue
	}
	return pubsub.Ack
}
