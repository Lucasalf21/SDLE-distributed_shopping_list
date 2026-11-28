package main

import (
	"sync"

	zmq "github.com/pebbe/zmq4"
)

// Dynamo configuration parameters
const (
	ReplicationFactor = 2   // N - number of replicas
	WriteQuorum       = 2   // W - write quorum
	ReadQuorum        = 1   // R - read quorum
	VirtualNodesCount = 150 // Virtual nodes per physical node
)

type CloudNode struct {
	nodeID     string
	host       string
	storage    *CloudStorage
	repSocket  *zmq.Socket
	pubSocket  *zmq.Socket
	port       int
	pubPort    int
	gossipPort int

	// Dynamo components
	gossipMgr       *GossipManager
	hashRing        *ConsistentHashRing
	replicaSockets  map[string]*zmq.Socket // nodeID -> REQ socket for replication
	replicaSocketMu sync.RWMutex
}

type CloudStorage struct {
	dataDir string
	lists   map[string]*ShoppingList
	mu      sync.RWMutex
}
