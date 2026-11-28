package main

import (
	"encoding/json"
	"fmt"
	"log"
	"math/rand"
	"strings"
	"sync"
	"time"

	zmq "github.com/pebbe/zmq4"
)

// NodeStatus represents the health state of a node in the cluster
type NodeStatus string

const (
	StatusAlive     NodeStatus = "alive"
	StatusSuspected NodeStatus = "suspected"
	StatusDead      NodeStatus = "dead"
)

// NodeInfo contains metadata about a node in the cluster
type NodeInfo struct {
	NodeID     string     `json:"node_id"`
	Address    string     `json:"address"`     // REP address
	PubAddress string     `json:"pub_address"` // PUB address
	GossipAddr string     `json:"gossip_addr"` // Gossip address (for others to connect)
	Heartbeat  int64      `json:"heartbeat"`   // Logical clock
	Status     NodeStatus `json:"status"`
	LastSeen   int64      `json:"last_seen"` // Unix timestamp
}

// GossipMessage is exchanged between nodes to share cluster state
type GossipMessage struct {
	SenderID    string               `json:"sender_id"`
	Timestamp   int64                `json:"timestamp"`
	ClusterView map[string]*NodeInfo `json:"cluster_view"`
}

// GossipManager handles cluster membership via gossip protocol
type GossipManager struct {
	localNode   *NodeInfo
	clusterView map[string]*NodeInfo
	mu          sync.RWMutex
	gossipSock  *zmq.Socket // DEALER socket for gossip
	listenSock  *zmq.Socket // ROUTER socket for receiving gossip

	suspicionTimeout time.Duration
	deadTimeout      time.Duration
	gossipInterval   time.Duration
}

// NewGossipManager creates a new gossip manager for cluster membership
func NewGossipManager(nodeID, address, pubAddr, gossipPublicAddr string) (*GossipManager, error) {
	localNode := &NodeInfo{
		NodeID:     nodeID,
		Address:    address,
		PubAddress: pubAddr,
		GossipAddr: gossipPublicAddr, // Store the public address
		Heartbeat:  0,
		Status:     StatusAlive,
		LastSeen:   time.Now().Unix(),
	}

	gm := &GossipManager{
		localNode:        localNode,
		clusterView:      make(map[string]*NodeInfo),
		suspicionTimeout: 5 * time.Second,
		deadTimeout:      10 * time.Second,
		gossipInterval:   1 * time.Second,
	}

	// Add self to cluster view
	gm.clusterView[nodeID] = localNode

	return gm, nil
}

// Start initializes the gossip protocol
func (gm *GossipManager) Start(bindAddr string) error {
	var err error

	// Create ROUTER socket for receiving gossip messages
	gm.listenSock, err = zmq.NewSocket(zmq.ROUTER)
	if err != nil {
		return err
	}
	gm.listenSock.SetLinger(0)
	err = gm.listenSock.Bind(bindAddr)
	if err != nil {
		return err
	}

	// Create DEALER socket for sending gossip messages
	gm.gossipSock, err = zmq.NewSocket(zmq.DEALER)
	if err != nil {
		return err
	}
	gm.gossipSock.SetLinger(0)

	// Set identity for DEALER socket (important for routing)
	identity := fmt.Sprintf("gossip-%s", gm.localNode.NodeID)
	gm.gossipSock.SetIdentity(identity)

	//log.Printf("[Gossip] Started on %s (public: %s)", bindAddr, gm.localNode.GossipAddr)

	// Start gossip routines
	go gm.receiveGossip()
	go gm.receiveGossipReplies() // Receive replies from our DEALER socket
	go gm.periodicGossip()
	go gm.detectFailures()
	//go gm.logClusterStatus() // Periodic status logging

	return nil
}

// JoinCluster attempts to join an existing cluster via a seed node
// seedGossipAddr can be a single address or comma-separated list: "tcp://host1:7555,tcp://host2:7565"
func (gm *GossipManager) JoinCluster(seedGossipAddr string) error {
	if seedGossipAddr == "" {
		//log.Printf("[Gossip] No seed provided, starting new cluster")
		return nil
	}

	// Split by comma for multiple seeds
	seeds := strings.Split(seedGossipAddr, ",")
	//log.Printf("[Gossip] Attempting to join cluster via %d seed(s)", len(seeds))

	for _, seed := range seeds {
		seed = strings.TrimSpace(seed)
		//log.Printf("[Gossip] Trying seed: %s", seed)

		if gm.tryJoinSeed(seed) {
			//log.Printf("[Gossip] ✓ Successfully joined cluster via %s", seed)
			return nil
		}

		//log.Printf("[Gossip] ✗ Failed to join via %s, trying next seed...", seed)
	}

	//log.Printf("[Gossip] Warning: No response from any seed, will keep trying via periodic gossip")
	return nil // Don't fail - keep trying via periodic gossip
}

// tryJoinSeed attempts to join via a single seed address
func (gm *GossipManager) tryJoinSeed(seedGossipAddr string) bool {
	// Connect to seed node
	err := gm.gossipSock.Connect(seedGossipAddr)
	if err != nil {
		//log.Printf("[Gossip] Failed to connect to seed: %v", err)
		return false
	}

	//log.Printf("[Gossip] Connected to seed, sending initial gossip")

	// Send initial gossip to seed (retry a few times)
	maxRetries := 3
	for i := 0; i < maxRetries; i++ {
		gm.sendGossipTo(seedGossipAddr)

		// Wait a bit for reply
		time.Sleep(500 * time.Millisecond)

		// Check if we discovered any new nodes
		gm.mu.RLock()
		peerCount := len(gm.clusterView) - 1 // Exclude self
		gm.mu.RUnlock()

		if peerCount > 0 {
			//log.Printf("[Gossip] Successfully joined cluster, discovered %d peer(s)", peerCount)
			return true
		}

		//log.Printf("[Gossip] Join attempt %d/%d - no response yet", i+1, maxRetries)
	}

	return false
}

// periodicGossip sends gossip messages to random peers at regular intervals
func (gm *GossipManager) periodicGossip() {
	ticker := time.NewTicker(gm.gossipInterval)
	defer ticker.Stop()

	for range ticker.C {
		gm.mu.Lock()
		gm.localNode.Heartbeat++
		gm.localNode.LastSeen = time.Now().Unix()
		gm.mu.Unlock()

		gm.sendGossipToRandomPeers(2) // Gossip to 2 random peers
	}
}

// sendGossipToRandomPeers selects random alive peers and sends gossip
func (gm *GossipManager) sendGossipToRandomPeers(count int) {
	gm.mu.RLock()
	peers := make([]*NodeInfo, 0)
	for _, node := range gm.clusterView {
		if node.NodeID != gm.localNode.NodeID {
			peers = append(peers, node)
		}
	}
	gm.mu.RUnlock()

	if len(peers) == 0 {
		//log.Printf("[Gossip] No peers to gossip with")
		return
	}

	// Shuffle and pick random peers
	rand.Shuffle(len(peers), func(i, j int) {
		peers[i], peers[j] = peers[j], peers[i]
	})

	limit := count
	if len(peers) < limit {
		limit = len(peers)
	}

	//log.Printf("[Gossip] Gossiping to %d of %d peers", limit, len(peers))

	for i := 0; i < limit; i++ {
		//log.Printf("[Gossip] Attempting to send to %s at %s", peers[i].NodeID, peers[i].GossipAddr)
		gm.sendGossipTo(peers[i].GossipAddr)
	}
}

// sendGossipTo sends current cluster view to a specific peer
func (gm *GossipManager) sendGossipTo(addr string) {
	gm.mu.RLock()
	msg := &GossipMessage{
		SenderID:    gm.localNode.NodeID,
		Timestamp:   time.Now().UnixNano(),
		ClusterView: gm.clusterView,
	}
	gm.mu.RUnlock()

	data, err := json.Marshal(msg)
	if err != nil {
		//log.Printf("[Gossip] Failed to marshal: %v", err)
		return
	}

	// Try to connect if not already connected
	//log.Printf("[Gossip] Attempting to connect to %s", addr)
	err = gm.gossipSock.Connect(addr)
	if err != nil {
		//log.Printf("[Gossip] Failed to connect to %s: %v", addr, err)
		return
	}

	//log.Printf("[Gossip] Sending gossip to %s (empty frame + data)", addr)

	// DEALER sends: [empty, data]
	_, err = gm.gossipSock.Send("", zmq.SNDMORE)
	if err != nil {
		//log.Printf("[Gossip] Failed to send empty frame to %s: %v", addr, err)
		return
	}

	_, err = gm.gossipSock.Send(string(data), 0)
	if err != nil {
		//log.Printf("[Gossip] Failed to send data to %s: %v", addr, err)
	} else {
		//log.Printf("[Gossip] ✓ Sent gossip to %s with %d nodes", addr, len(msg.ClusterView))
	}
}

// receiveGossip listens for incoming gossip messages
func (gm *GossipManager) receiveGossip() {
	//log.Printf("[Gossip] Starting to listen for incoming gossip on ROUTER socket")
	for {
		msg, err := gm.listenSock.RecvMessage(0)
		if err != nil {
			//log.Printf("[Gossip] Receive error: %v", err)
			continue
		}

		/*log.Printf("[Gossip] Received raw message with %d frames", len(msg))
		for i, frame := range msg {
			if i < 2 {
				//log.Printf("[Gossip]   Frame %d: %s", i, frame)
			} else {
				//log.Printf("[Gossip]   Frame %d: (data, %d bytes)", i, len(frame))
			}
		}*/

		if len(msg) < 2 {
			//log.Printf("[Gossip] Invalid message: too few frames")
			continue
		}

		// msg[0] is identity frame, msg[1] is empty delimiter, msg[2] is data
		var gossipMsg GossipMessage
		dataIdx := 1
		if len(msg) > 2 {
			dataIdx = 2
		}

		err = json.Unmarshal([]byte(msg[dataIdx]), &gossipMsg)
		if err != nil {
			//log.Printf("[Gossip] Failed to unmarshal: %v", err)
			//log.Printf("[Gossip] Data was: %s", msg[dataIdx])
			continue
		}

		//log.Printf("[Gossip] Received gossip from %s with %d nodes", gossipMsg.SenderID, len(gossipMsg.ClusterView))

		gm.mergeClusterView(&gossipMsg)

		// Send back our view (anti-entropy)
		identity := msg[0]
		gm.sendGossipReply(identity)
	}
}

// receiveGossipReplies listens for replies on the DEALER socket
func (gm *GossipManager) receiveGossipReplies() {
	for {
		// DEALER receives: [empty, data]
		msg, err := gm.gossipSock.RecvMessage(0)
		if err != nil {
			//log.Printf("[Gossip] Reply receive error: %v", err)
			time.Sleep(100 * time.Millisecond)
			continue
		}

		if len(msg) < 2 {
			//log.Printf("[Gossip] Invalid reply format: %d frames", len(msg))
			continue
		}

		// Data is in the second frame (after empty frame)
		var gossipMsg GossipMessage
		err = json.Unmarshal([]byte(msg[1]), &gossipMsg)
		if err != nil {
			//log.Printf("[Gossip] Failed to unmarshal reply: %v", err)
			continue
		}

		//log.Printf("[Gossip] Received reply from %s with %d nodes", gossipMsg.SenderID, len(gossipMsg.ClusterView))

		gm.mergeClusterView(&gossipMsg)
	}
}

// sendGossipReply sends our cluster view back to the sender
func (gm *GossipManager) sendGossipReply(identity string) {
	gm.mu.RLock()
	msg := &GossipMessage{
		SenderID:    gm.localNode.NodeID,
		Timestamp:   time.Now().UnixNano(),
		ClusterView: gm.clusterView,
	}
	gm.mu.RUnlock()

	data, err := json.Marshal(msg)
	if err != nil {
		//log.Printf("[Gossip] Failed to marshal reply: %v", err)
		return
	}

	// ROUTER sends: [identity, empty, data]
	_, err = gm.listenSock.Send(identity, zmq.SNDMORE)
	if err != nil {
		//log.Printf("[Gossip] Failed to send identity frame: %v", err)
		return
	}

	_, err = gm.listenSock.Send("", zmq.SNDMORE)
	if err != nil {
		//log.Printf("[Gossip] Failed to send empty frame: %v", err)
		return
	}

	_, err = gm.listenSock.Send(string(data), 0)
	if err != nil {
		//log.Printf("[Gossip] Failed to send reply data: %v", err)
		return
	}

	//log.Printf("[Gossip] Sent reply to %s with %d nodes", identity, len(msg.ClusterView))
}

// mergeClusterView merges incoming cluster state with local state
func (gm *GossipManager) mergeClusterView(msg *GossipMessage) {
	gm.mu.Lock()
	defer gm.mu.Unlock()

	now := time.Now().Unix()

	for nodeID, remoteNode := range msg.ClusterView {
		if nodeID == gm.localNode.NodeID {
			continue // Skip self
		}

		localNode, exists := gm.clusterView[nodeID]

		if !exists {
			// New node discovered - create a copy
			nodeCopy := &NodeInfo{
				NodeID:     remoteNode.NodeID,
				Address:    remoteNode.Address,
				PubAddress: remoteNode.PubAddress,
				GossipAddr: remoteNode.GossipAddr,
				Heartbeat:  remoteNode.Heartbeat,
				Status:     StatusAlive, // Mark as alive when discovered
				LastSeen:   now,         // Set to now since we're hearing about it
			}
			//log.Printf("[Gossip] Discovered new node: %s at %s", nodeID, remoteNode.Address)
			gm.clusterView[nodeID] = nodeCopy

			// Connect gossip socket to new node
			err := gm.gossipSock.Connect(remoteNode.GossipAddr)
			if err != nil {
				//log.Printf("[Gossip] Failed to connect to %s: %v", remoteNode.GossipAddr, err)
			}
		} else {
			// Update if remote has newer heartbeat
			if remoteNode.Heartbeat > localNode.Heartbeat {
				//log.Printf("[Gossip] Node %s heartbeat increased: %d -> %d (via %s)",
				//nodeID, localNode.Heartbeat, remoteNode.Heartbeat, msg.SenderID)
				localNode.Heartbeat = remoteNode.Heartbeat

				// Only update LastSeen if this gossip is FROM that node directly
				if msg.SenderID == nodeID {
					localNode.LastSeen = now
					//log.Printf("[Gossip] Updated LastSeen for %s (direct message)", nodeID)
				}

				localNode.Status = StatusAlive
				localNode.Address = remoteNode.Address
				localNode.PubAddress = remoteNode.PubAddress
				localNode.GossipAddr = remoteNode.GossipAddr
			} else if remoteNode.Heartbeat == localNode.Heartbeat {
				// Same heartbeat - only update LastSeen if message is FROM that node
				if msg.SenderID == nodeID {
					localNode.LastSeen = now
					if localNode.Status != StatusAlive {
						//log.Printf("[Gossip] Node %s recovered (direct message)", nodeID)
						localNode.Status = StatusAlive
					}
				}
				// Otherwise, don't update LastSeen - this is just gossip about the node
			}
			// If remoteNode.Heartbeat < localNode.Heartbeat, ignore (stale info)
		}
	}
}

// detectFailures monitors node heartbeats and marks nodes as suspected/dead
func (gm *GossipManager) detectFailures() {
	ticker := time.NewTicker(1 * time.Second)
	defer ticker.Stop()

	for range ticker.C {
		gm.mu.Lock()
		now := time.Now().Unix()

		for nodeID, node := range gm.clusterView {
			if nodeID == gm.localNode.NodeID {
				continue
			}

			timeSinceLastSeen := time.Duration(now-node.LastSeen) * time.Second

			switch node.Status {
			case StatusAlive:
				if timeSinceLastSeen > gm.suspicionTimeout {
					//log.Printf("[Gossip] Node %s suspected (no heartbeat for %v, last seen: %d, now: %d)",
					//nodeID, timeSinceLastSeen, node.LastSeen, now)
					node.Status = StatusSuspected
				}

			case StatusSuspected:
				if timeSinceLastSeen > gm.deadTimeout {
					//log.Printf("[Gossip] Node %s marked as dead (no heartbeat for %v)", nodeID, timeSinceLastSeen)
					node.Status = StatusDead
				} else if timeSinceLastSeen <= gm.suspicionTimeout {
					// Recovered
					//log.Printf("[Gossip] Node %s recovered", nodeID)
					node.Status = StatusAlive
				}
			}
		}
		gm.mu.Unlock()
	}
}

// logClusterStatus periodically logs the cluster status for debugging
func (gm *GossipManager) logClusterStatus() {
	ticker := time.NewTicker(10 * time.Second)
	defer ticker.Stop()

	for range ticker.C {
		gm.mu.RLock()
		log.Printf("[Gossip] === Cluster Status ===")
		for nodeID, node := range gm.clusterView {
			if nodeID == gm.localNode.NodeID {
				log.Printf("[Gossip]   %s (self): heartbeat=%d, status=%s",
					nodeID, node.Heartbeat, node.Status)
			} else {
				now := time.Now().Unix()
				timeSince := now - node.LastSeen
				log.Printf("[Gossip]   %s: heartbeat=%d, status=%s, last_seen=%ds ago",
					nodeID, node.Heartbeat, node.Status, timeSince)
			}
		}

		log.Printf("[Gossip] ======================")
		gm.mu.RUnlock()
	}
}

// GetAliveNodes returns all nodes currently marked as alive
func (gm *GossipManager) GetAliveNodes() []*NodeInfo {
	gm.mu.RLock()
	defer gm.mu.RUnlock()

	alive := make([]*NodeInfo, 0)
	for _, node := range gm.clusterView {
		if node.Status == StatusAlive {
			alive = append(alive, node)
		}
	}
	return alive
}

// GetClusterView returns a copy of the current cluster view
func (gm *GossipManager) GetClusterView() map[string]*NodeInfo {
	gm.mu.RLock()
	defer gm.mu.RUnlock()

	view := make(map[string]*NodeInfo)
	for k, v := range gm.clusterView {
		view[k] = v
	}
	return view
}

// Close shuts down the gossip manager
func (gm *GossipManager) Close() {
	if gm.gossipSock != nil {
		gm.gossipSock.Close()
	}
	if gm.listenSock != nil {
		gm.listenSock.Close()
	}
}
