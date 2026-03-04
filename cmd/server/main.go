package main

import (
	"context"
	"flag"
	"log"

	"distributedkv/internal/config"
	"distributedkv/internal/server"
)

func main() {
	configPath := flag.String("config", "configs/cluster.yaml", "path to cluster config")
	nodeID := flag.String("node", "", "node id to run")
	flag.Parse()

	if *nodeID == "" {
		log.Fatal("missing required -node flag")
	}
	cluster, err := config.LoadCluster(*configPath)
	if err != nil {
		log.Fatalf("load config: %v", err)
	}
	node, err := cluster.Node(*nodeID)
	if err != nil {
		log.Fatalf("resolve node: %v", err)
	}
	instance, err := server.New(cluster, node)
	if err != nil {
		log.Fatalf("create server: %v", err)
	}
	if err := instance.Run(context.Background()); err != nil {
		log.Fatalf("run server: %v", err)
	}
}
