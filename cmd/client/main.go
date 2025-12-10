package main

import (
	"fmt"

	"github.com/bootdotdev/learn-pub-sub-starter/internal/gamelogic"
	"github.com/bootdotdev/learn-pub-sub-starter/internal/pubsub"
	"github.com/bootdotdev/learn-pub-sub-starter/internal/routing"
	amqp "github.com/rabbitmq/amqp091-go"
)

func main() {
	fmt.Println("Starting Peril client...")

	conn := "amqp://guest:guest@localhost:61613/"
	client, err := amqp.Dial(conn)
	if err != nil {
		fmt.Printf("Something went wrong trying to connect to rabbitmq: %s", err)
		return
	}

	username, err := gamelogic.ClientWelcome()
	if err != nil {
		fmt.Printf("Failed getting username: %s", err)
		return
	}

	queueName := fmt.Sprintf("%s.%s", routing.PauseKey, username)
	ch, _, err := pubsub.DeclareAndBind(client, routing.ExchangePerilDirect, queueName, routing.PauseKey, pubsub.SimpleQueueTypeTransient)
	if err != nil {
		fmt.Printf("Failed declaring new queue: %s", err)
		return
	}

	gamelogic.PrintServerHelp()
	state := gamelogic.NewGameState(username)
	err = pubsub.SubscribeJSON(client, routing.ExchangePerilDirect, queueName, routing.PauseKey, pubsub.SimpleQueueTypeTransient, handlerPause(state))
	err = pubsub.SubscribeJSON(client, routing.ExchangePerilTopic, fmt.Sprintf("army_moves.%s", username), "army_moves.*", pubsub.SimpleQueueTypeTransient, handlerMove(state))
	if err != nil {
		fmt.Printf("failed subscribing to channel: %s", err)
		return
	}

	for {
		words := gamelogic.GetInput()

		if len(words) == 0 {
			continue
		}

		cmd := words[0]

		if cmd == "pause" {
			fmt.Println("Pausing")
			pubsub.PublishJSON(ch, routing.ExchangePerilDirect, routing.PauseKey, routing.PlayingState{IsPaused: true})
		} else if cmd == "resume" {
			fmt.Println("Resuming")
			pubsub.PublishJSON(ch, routing.ExchangePerilDirect, routing.PauseKey, routing.PlayingState{IsPaused: false})
		} else if cmd == "quit" {
			gamelogic.PrintQuit()
			break
		} else if cmd == "spawn" {
			if len(words) < 2 {
				fmt.Println("Must specify location and unit")
				return
			}
			state.CommandSpawn(words)
		} else if cmd == "move" {
			move, _ := state.CommandMove(words)
			err = pubsub.PublishJSON(ch, routing.ExchangePerilTopic, fmt.Sprintf("army_moves.%s", username), move)
			if err == nil {
				fmt.Println("Move was published successfully")
			}

		} else if cmd == "status" {
			state.CommandStatus()
		} else {
			fmt.Println("I don't know that command!")
		}
	}
}

func handlerPause(gs *gamelogic.GameState) func(state routing.PlayingState) {
	return func(state routing.PlayingState) {
		defer fmt.Printf("> ")
		gs.HandlePause(state)
	}
}

func handlerMove(gs *gamelogic.GameState) func(move gamelogic.ArmyMove) {
	return func(move gamelogic.ArmyMove) {
		defer fmt.Printf("> ")
		gs.HandleMove(move)
	}
}
