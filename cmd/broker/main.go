package main

import (
	"flag"
	"log"

	"github.com/BhelPuriPanda/minikafka/internal/broker"
)

func main() {
	addr := flag.String("addr", "127.0.0.1:9092", "listen address")
	parts := flag.Int("partitions", 3, "partitions per topic (topics are created on first produce)")
	flag.Parse()
	if *parts < 1 {
		log.Fatal("-partitions must be >= 1")
	}

	s := broker.NewServer(*parts)
	bound, err := s.Listen(*addr)
	if err != nil {
		log.Fatal(err)
	}
	log.Printf("minikafka broker listening on %s (%d partitions per topic)", bound, *parts)
	log.Fatal(s.Serve())
}
