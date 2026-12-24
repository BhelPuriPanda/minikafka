// mkctl: a tiny command-line client for MiniKafka.
//
//	mkctl produce -topic t -key k "hello"
//	mkctl consume -topic t -partition 0 -offset 0
package main

import (
	"flag"
	"fmt"
	"os"
	"time"

	"github.com/BhelPuriPanda/minikafka/client"
)

func main() {
	if len(os.Args) < 2 {
		fmt.Fprintln(os.Stderr, "usage: mkctl produce|consume [flags]")
		os.Exit(2)
	}
	switch os.Args[1] {
	case "produce":
		produce(os.Args[2:])
	case "consume":
		consume(os.Args[2:])
	default:
		fmt.Fprintf(os.Stderr, "unknown command %q\n", os.Args[1])
		os.Exit(2)
	}
}

func produce(args []string) {
	fs := flag.NewFlagSet("produce", flag.ExitOnError)
	addr := fs.String("addr", "127.0.0.1:9092", "broker address")
	topic := fs.String("topic", "", "topic")
	key := fs.String("key", "", "record key (empty = round-robin)")
	fs.Parse(args)
	if *topic == "" || fs.NArg() != 1 {
		fmt.Fprintln(os.Stderr, "usage: mkctl produce -topic T [-key K] VALUE")
		os.Exit(2)
	}
	p, err := client.NewProducer(*addr)
	if err != nil {
		fatal(err)
	}
	defer p.Close()
	part, off, err := p.Send(*topic, []byte(*key), []byte(fs.Arg(0)))
	if err != nil {
		fatal(err)
	}
	fmt.Printf("ok partition=%d offset=%d\n", part, off)
}

func consume(args []string) {
	fs := flag.NewFlagSet("consume", flag.ExitOnError)
	addr := fs.String("addr", "127.0.0.1:9092", "broker address")
	topic := fs.String("topic", "", "topic")
	part := fs.Int("partition", 0, "partition")
	offset := fs.Uint64("offset", 0, "start offset")
	follow := fs.Bool("f", false, "keep polling for new records")
	fs.Parse(args)
	if *topic == "" {
		fmt.Fprintln(os.Stderr, "usage: mkctl consume -topic T [-partition N] [-offset N] [-f]")
		os.Exit(2)
	}
	c, err := client.NewConsumer(*addr, *topic, int32(*part), *offset)
	if err != nil {
		fatal(err)
	}
	defer c.Close()
	for {
		recs, err := c.Poll(1 << 20)
		if err != nil {
			fatal(err)
		}
		for _, r := range recs {
			fmt.Printf("offset=%d key=%q value=%q\n", r.Offset, r.Key, r.Value)
		}
		if len(recs) == 0 {
			if !*follow {
				return
			}
			time.Sleep(200 * time.Millisecond)
		}
	}
}

func fatal(err error) {
	fmt.Fprintln(os.Stderr, "error:", err)
	os.Exit(1)
}
