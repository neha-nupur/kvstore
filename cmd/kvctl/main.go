package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"strings"
	"time"

	"kvstore/internal/client"
)

func usage() {
	fmt.Fprintln(os.Stderr, "usage: kvctl -addrs host:port,host:port <command> [args]")
	fmt.Fprintln(os.Stderr, "commands:")
	fmt.Fprintln(os.Stderr, "  get <key>")
	fmt.Fprintln(os.Stderr, "  put <key> <value>")
	fmt.Fprintln(os.Stderr, "  del <key>")
	fmt.Fprintln(os.Stderr, "  status <host:port>")
	os.Exit(2)
}

func main() {
	addrsFlag := flag.String("addrs", "127.0.0.1:9000", "comma separated list of known cluster addresses")
	timeoutFlag := flag.Duration("timeout", 5*time.Second, "overall command timeout")
	flag.Parse()

	args := flag.Args()
	if len(args) < 1 {
		usage()
	}

	addrs := strings.Split(*addrsFlag, ",")
	c := client.New(addrs)
	ctx, cancel := context.WithTimeout(context.Background(), *timeoutFlag)
	defer cancel()

	switch args[0] {
	case "get":
		if len(args) != 2 {
			usage()
		}
		val, found, err := c.Get(ctx, args[1])
		if err != nil {
			log.Fatalf("get failed: %v", err)
		}
		if !found {
			fmt.Println("(not found)")
			return
		}
		fmt.Println(string(val))

	case "put":
		if len(args) != 3 {
			usage()
		}
		if err := c.Put(ctx, args[1], []byte(args[2])); err != nil {
			log.Fatalf("put failed: %v", err)
		}
		fmt.Println("OK")

	case "del":
		if len(args) != 2 {
			usage()
		}
		if err := c.Delete(ctx, args[1]); err != nil {
			log.Fatalf("delete failed: %v", err)
		}
		fmt.Println("OK")

	case "status":
		if len(args) != 2 {
			usage()
		}
		text, err := c.Status(ctx, args[1])
		if err != nil {
			log.Fatalf("status failed: %v", err)
		}
		fmt.Println(text)

	default:
		usage()
	}
}
