package main

import (
	"flag"
	"log"

	"github.com/BhelPuriPanda/minikafka/internal/broker"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:9092", "listen address")
	flag.Parse()

	s := broker.NewServer()
	bound, err := s.Listen(*addr)
	if err != nil {
		log.Fatal(err)
	}
	log.Printf("minikafka broker listening on %s", bound)
	log.Fatal(s.Serve())
}
