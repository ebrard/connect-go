package main

import (
	"flag"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"getyourguide.com/connect-go/client"
)

var clientID string

func main() {

	sigs := make(chan os.Signal, 1)
	signal.Notify(sigs, syscall.SIGINT, syscall.SIGTERM)

	slog.SetLogLoggerLevel(slog.LevelDebug)

	flag.StringVar(&clientID, "id", "default-client", "client ID of the group")
	flag.Parse()

	slog.Info("starting", "ID", clientID)
	client := client.NewClient(clientID, "test-go")

	go func() {
		<-sigs
		client.Close()
	}()

	if err := client.Start(); err != nil {
		panic(err)
	}

}
