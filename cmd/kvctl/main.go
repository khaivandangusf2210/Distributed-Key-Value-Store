package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"os"
	"time"

	"distributedkv/pkg/client"
	pb "distributedkv/proto"
)

func main() {
	bootstrap := flag.String("bootstrap", "127.0.0.1:9001", "bootstrap admin address")
	flag.Parse()

	args := flag.Args()
	if len(args) == 0 {
		log.Fatal("usage: kvctl [status|put|get|delete|scan] ...")
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	cli := client.New(*bootstrap)
	switch args[0] {
	case "status":
		resp, err := cli.Status(ctx)
		if err != nil {
			log.Fatal(err)
		}
		fmt.Printf("node=%s shard=%s role=%s term=%d leader=%s\n", resp.NodeID, resp.ShardID, resp.Role, resp.Term, resp.LeaderID)
	case "put":
		if len(args) != 3 {
			log.Fatal("usage: kvctl put <key> <value>")
		}
		resp, err := cli.Put(ctx, args[1], []byte(args[2]))
		if err != nil {
			log.Fatal(err)
		}
		fmt.Printf("version=%d leader=%s\n", resp.Version, resp.LeaderHint)
	case "get":
		if len(args) != 2 {
			log.Fatal("usage: kvctl get <key>")
		}
		resp, err := cli.Get(ctx, args[1], pb.ConsistencyStrong)
		if err != nil {
			log.Fatal(err)
		}
		if !resp.Found {
			fmt.Println("not found")
			return
		}
		fmt.Printf("value=%s version=%d\n", string(resp.Value), resp.Version)
	case "delete":
		if len(args) != 2 {
			log.Fatal("usage: kvctl delete <key>")
		}
		resp, err := cli.Delete(ctx, args[1])
		if err != nil {
			log.Fatal(err)
		}
		fmt.Printf("deleted=%v leader=%s\n", resp.Deleted, resp.LeaderHint)
	case "scan":
		if len(args) < 3 || len(args) > 4 {
			log.Fatal("usage: kvctl scan <start> <end> [limit]")
		}
		limit := uint32(100)
		if len(args) == 4 {
			_, _ = fmt.Sscanf(args[3], "%d", &limit)
		}
		resp, err := cli.Scan(ctx, args[1], args[2], limit, pb.ConsistencyStaleOK)
		if err != nil {
			log.Fatal(err)
		}
		for _, item := range resp.Items {
			fmt.Printf("%s=%s version=%d\n", item.Key, string(item.Value), item.Version)
		}
	default:
		fmt.Fprintf(os.Stderr, "unknown command %q\n", args[0])
		os.Exit(1)
	}
}
