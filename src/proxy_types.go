package main

import (
	"sync"

	zmq "github.com/pebbe/zmq4"
)

// ProxyNode acts as a gateway between clients and cloud nodes
type ProxyNode struct {
	nodeID          string
	clientRepSocket *zmq.Socket // REP socket for client requests
	clientPubSocket *zmq.Socket // PUB socket for broadcasting to clients
	cloudSockets    map[string]*CloudConnection
	hashRing        *ConsistentHashRing
	clientRepPort   int
	clientPubPort   int
	mu              sync.RWMutex

	// Gossip for cloud discovery
	gossipMgr *GossipManager
}

// CloudConnection represents a connection to a backend cloud node
type CloudConnection struct {
	NodeID    string
	ReqSocket *zmq.Socket // REQ socket to cloud node
	SubSocket *zmq.Socket // SUB socket from cloud node
	RepAddr   string      // Cloud's REP address
	PubAddr   string      // Cloud's PUB address
	Healthy   bool
	mu        sync.RWMutex
	closed    bool
	stopChan  chan struct{} // Signal to stop the receive goroutine
}

// ConsistentHashRing implements consistent hashing with virtual nodes
type ConsistentHashRing struct {
	ring         map[uint32]string // hash -> nodeID
	sortedHashes []uint32
	virtualNodes int
	nodes        map[string]bool
	mu           sync.RWMutex
}
