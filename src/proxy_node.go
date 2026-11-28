package main

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"log"
	"sort"
	"strings"
	"time"

	zmq "github.com/pebbe/zmq4"
)

func NewConsistentHashRing(virtualNodes int) *ConsistentHashRing {
	return &ConsistentHashRing{
		ring:         make(map[uint32]string),
		sortedHashes: make([]uint32, 0),
		virtualNodes: virtualNodes,
		nodes:        make(map[string]bool),
	}
}

func (chr *ConsistentHashRing) AddNode(nodeID string) {
	chr.mu.Lock()
	defer chr.mu.Unlock()

	if chr.nodes[nodeID] {
		return
	}

	chr.nodes[nodeID] = true

	for i := 0; i < chr.virtualNodes; i++ {
		virtualKey := fmt.Sprintf("%s#%d", nodeID, i)
		hash := chr.hash(virtualKey)
		chr.ring[hash] = nodeID
		chr.sortedHashes = append(chr.sortedHashes, hash)
	}

	sort.Slice(chr.sortedHashes, func(i, j int) bool {
		return chr.sortedHashes[i] < chr.sortedHashes[j]
	})

	log.Printf("[Proxy] Added node %s to hash ring with %d virtual nodes", nodeID, chr.virtualNodes)
}

func (chr *ConsistentHashRing) RemoveNode(nodeID string) {
	chr.mu.Lock()
	defer chr.mu.Unlock()

	if !chr.nodes[nodeID] {
		return
	}

	delete(chr.nodes, nodeID)

	newHashes := make([]uint32, 0)
	for _, hash := range chr.sortedHashes {
		if chr.ring[hash] != nodeID {
			newHashes = append(newHashes, hash)
		} else {
			delete(chr.ring, hash)
		}
	}

	chr.sortedHashes = newHashes
	log.Printf("[Proxy] Removed node %s from hash ring", nodeID)
}

func (chr *ConsistentHashRing) GetNode(key string) (string, error) {
	chr.mu.RLock()
	defer chr.mu.RUnlock()

	if len(chr.sortedHashes) == 0 {
		return "", fmt.Errorf("no nodes available in hash ring")
	}

	hash := chr.hash(key)

	idx := sort.Search(len(chr.sortedHashes), func(i int) bool {
		return chr.sortedHashes[i] >= hash
	})

	if idx == len(chr.sortedHashes) {
		idx = 0
	}

	return chr.ring[chr.sortedHashes[idx]], nil
}

func (chr *ConsistentHashRing) GetNodes(key string, n int) ([]string, error) {
	chr.mu.RLock()
	defer chr.mu.RUnlock()

	if len(chr.sortedHashes) == 0 {
		return nil, fmt.Errorf("no nodes available in hash ring")
	}

	// Can't return more nodes than we have
	if n > len(chr.nodes) {
		n = len(chr.nodes)
	}

	hash := chr.hash(key)

	// Find starting position
	idx := sort.Search(len(chr.sortedHashes), func(i int) bool {
		return chr.sortedHashes[i] >= hash
	})

	if idx == len(chr.sortedHashes) {
		idx = 0
	}

	// Walk clockwise and collect N unique physical nodes
	nodes := make([]string, 0, n)
	seen := make(map[string]bool)

	for i := 0; len(nodes) < n && i < len(chr.sortedHashes); i++ {
		nodeIdx := (idx + i) % len(chr.sortedHashes)
		nodeID := chr.ring[chr.sortedHashes[nodeIdx]]

		if !seen[nodeID] {
			nodes = append(nodes, nodeID)
			seen[nodeID] = true
		}
	}

	return nodes, nil
}

func (chr *ConsistentHashRing) hash(key string) uint32 {
	h := sha256.Sum256([]byte(key))
	return binary.BigEndian.Uint32(h[:4])
}

func (chr *ConsistentHashRing) GetAllNodes() []string {
	chr.mu.RLock()
	defer chr.mu.RUnlock()

	nodes := make([]string, 0, len(chr.nodes))
	for node := range chr.nodes {
		nodes = append(nodes, node)
	}
	return nodes
}

func NewProxyNode(nodeID string, clientRepPort, clientPubPort int) (*ProxyNode, error) {
	proxy := &ProxyNode{
		nodeID:        nodeID,
		cloudSockets:  make(map[string]*CloudConnection),
		hashRing:      NewConsistentHashRing(150),
		clientRepPort: clientRepPort,
		clientPubPort: clientPubPort,
	}

	return proxy, nil
}

// Start initializes the proxy and joins the cloud cluster via gossip
func (pn *ProxyNode) Start(seedGossipAddr string) error {
	var err error

	// Create REP socket for client requests
	pn.clientRepSocket, err = zmq.NewSocket(zmq.REP)
	if err != nil {
		return fmt.Errorf("failed to create client REP socket: %v", err)
	}
	pn.clientRepSocket.SetLinger(0)

	clientRepAddr := fmt.Sprintf("tcp://*:%d", pn.clientRepPort)
	err = pn.clientRepSocket.Bind(clientRepAddr)
	if err != nil {
		return fmt.Errorf("failed to bind client REP socket: %v", err)
	}

	// Create PUB socket for broadcasting to clients
	pn.clientPubSocket, err = zmq.NewSocket(zmq.PUB)
	if err != nil {
		return fmt.Errorf("failed to create client PUB socket: %v", err)
	}
	pn.clientPubSocket.SetLinger(0)

	clientPubAddr := fmt.Sprintf("tcp://*:%d", pn.clientPubPort)
	err = pn.clientPubSocket.Bind(clientPubAddr)
	if err != nil {
		return fmt.Errorf("failed to bind client PUB socket: %v", err)
	}

	// Initialize gossip manager
	gossipBindAddr := "tcp://127.0.0.1:7500"
	gossipPublicAddr := "tcp://127.0.0.1:7500"

	pn.gossipMgr, err = NewGossipManager(
		pn.nodeID,
		"",
		"",
		gossipPublicAddr,
	)
	if err != nil {
		return fmt.Errorf("failed to create gossip manager: %v", err)
	}

	err = pn.gossipMgr.Start(gossipBindAddr)
	if err != nil {
		return fmt.Errorf("failed to start gossip: %v", err)
	}

	// Join the cloud cluster via gossip
	if seedGossipAddr != "" {
		if strings.Contains(seedGossipAddr, ":6555") {
			seedGossipAddr = strings.Replace(seedGossipAddr, ":6555", ":7555", 1)
		}

		log.Printf("[Proxy] Joining cloud cluster via gossip seed: %s", seedGossipAddr)
		err = pn.gossipMgr.JoinCluster(seedGossipAddr)
		if err != nil {
			log.Printf("[Proxy] Warning: Failed to join cluster: %v", err)
		}
	}

	log.Printf("Proxy node %s started:", pn.nodeID)
	log.Printf("  Client REP port: %d", pn.clientRepPort)
	log.Printf("  Client PUB port: %d", pn.clientPubPort)
	log.Printf("  Gossip port: 7500")

	// Start handling client requests
	go pn.handleClientRequests()

	// Start monitoring cluster changes
	go pn.monitorCluster()

	return nil
}

// monitorCluster watches for cluster membership changes via gossip
func (pn *ProxyNode) monitorCluster() {
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()

	lastView := make(map[string]bool)

	for range ticker.C {
		currentView := pn.gossipMgr.GetClusterView()

		for nodeID, node := range currentView {
			if nodeID == pn.nodeID {
				continue
			}

			if node.Status == StatusAlive {
				if !lastView[nodeID] {
					log.Printf("[Proxy] Discovered new cloud node: %s", nodeID)

					if node.Address != "" && node.PubAddress != "" {
						err := pn.connectToCloudNode(nodeID, node.Address, node.PubAddress)
						if err != nil {
							log.Printf("[Proxy] Failed to connect to %s: %v", nodeID, err)
						} else {
							pn.hashRing.AddNode(nodeID)
							lastView[nodeID] = true
						}
					}
				}
			} else if lastView[nodeID] {
				log.Printf("[Proxy] Cloud node %s failed, removing", nodeID)
				pn.RemoveCloudNode(nodeID)
				delete(lastView, nodeID)
			}
		}

		for nodeID := range lastView {
			if _, exists := currentView[nodeID]; !exists {
				log.Printf("[Proxy] Cloud node %s left cluster", nodeID)
				pn.RemoveCloudNode(nodeID)
				delete(lastView, nodeID)
			}
		}
	}
}

// connectToCloudNode establishes connection to a cloud node
func (pn *ProxyNode) connectToCloudNode(nodeID, repAddr, pubAddr string) error {
	pn.mu.Lock()
	defer pn.mu.Unlock()

	if _, exists := pn.cloudSockets[nodeID]; exists {
		return nil
	}

	// Create REQ socket
	reqSocket, err := zmq.NewSocket(zmq.REQ)
	if err != nil {
		return fmt.Errorf("failed to create REQ socket: %v", err)
	}
	reqSocket.SetLinger(0)
	reqSocket.SetRcvtimeo(3 * time.Second)

	err = reqSocket.Connect(repAddr)
	if err != nil {
		reqSocket.Close()
		return fmt.Errorf("failed to connect REQ to %s: %v", repAddr, err)
	}

	// Create SUB socket
	subSocket, err := zmq.NewSocket(zmq.SUB)
	if err != nil {
		reqSocket.Close()
		return fmt.Errorf("failed to create SUB socket: %v", err)
	}
	subSocket.SetLinger(0)
	subSocket.SetSubscribe("")

	err = subSocket.Connect(pubAddr)
	if err != nil {
		reqSocket.Close()
		subSocket.Close()
		return fmt.Errorf("failed to connect SUB to %s: %v", pubAddr, err)
	}

	conn := &CloudConnection{
		NodeID:    nodeID,
		ReqSocket: reqSocket,
		SubSocket: subSocket,
		RepAddr:   repAddr,
		PubAddr:   pubAddr,
		Healthy:   true,
		closed:    false,
		stopChan:  make(chan struct{}),
	}

	pn.cloudSockets[nodeID] = conn

	go pn.receiveFromCloudNode(conn)

	log.Printf("[Proxy] Connected to cloud node %s (REP: %s, PUB: %s)", nodeID, repAddr, pubAddr)
	return nil
}

func (pn *ProxyNode) handleClientRequests() {
	log.Printf("[DEBUG-PROXY] Starting to handle client requests")
	for {
		msg, err := pn.clientRepSocket.Recv(0)
		if err != nil {
			log.Printf("[DEBUG-PROXY] Client receive error: %v", err)
			continue
		}

		log.Printf("[DEBUG-PROXY] Received request from client: %s", msg)

		var req CloudRequest
		err = json.Unmarshal([]byte(msg), &req)
		if err != nil {
			log.Printf("[DEBUG-PROXY] Failed to unmarshal: %v", err)
			pn.sendClientResponse(&CloudResponse{
				Success: false,
				Message: "Invalid request format",
			})
			continue
		}

		log.Printf("[DEBUG-PROXY] Request type: %s, ListID: %s", req.Type, req.ListID)

		response := pn.routeRequest(&req)

		log.Printf("[DEBUG-PROXY] Got response - Success: %v, Message: %s", response.Success, response.Message)

		pn.sendClientResponse(response)

		log.Printf("[DEBUG-PROXY] Response sent to client")
	}
}

func (pn *ProxyNode) routeRequest(req *CloudRequest) *CloudResponse {
	listID := req.ListID
	if listID == "" && req.Operation != nil {
		listID = req.Operation.ListID
	}

	log.Printf("[DEBUG-PROXY] Routing request for listID: %s", listID)

	if listID == "" {
		log.Printf("[DEBUG-PROXY] No list ID found in request")
		return &CloudResponse{
			Success: false,
			Message: "Cannot route request: no list ID provided",
		}
	}

	// Get all available cloud nodes
	allNodes := pn.hashRing.GetAllNodes()
	log.Printf("[DEBUG-PROXY] Available cloud nodes: %v", allNodes)

	if len(allNodes) == 0 {
		log.Printf("[DEBUG-PROXY] No cloud nodes available!")
		return &CloudResponse{
			Success: false,
			Message: "No cloud nodes available",
		}
	}

	// For both read and write operations, try replicas until one succeeds
	replicaNodes, err := pn.hashRing.GetNodes(listID, 2)
	if err != nil {
		log.Printf("[DEBUG-PROXY] Failed to get replica nodes: %v", err)
		return &CloudResponse{
			Success: false,
			Message: fmt.Sprintf("No cloud nodes available: %v", err),
		}
	}

	log.Printf("[DEBUG-PROXY] Request type %s - trying replicas: %v", req.Type, replicaNodes)

	var lastError error
	for _, nodeID := range replicaNodes {
		pn.mu.RLock()
		conn, exists := pn.cloudSockets[nodeID]
		pn.mu.RUnlock()

		if !exists {
			lastError = fmt.Errorf("cloud node %s not connected", nodeID)
			log.Printf("[DEBUG-PROXY] Node %s not connected", nodeID)
			continue
		}

		// Check if connection is healthy and not closed
		conn.mu.RLock()
		isHealthy := conn.Healthy && !conn.closed
		conn.mu.RUnlock()

		if !isHealthy {
			lastError = fmt.Errorf("cloud node %s not healthy or closed", nodeID)
			log.Printf("[DEBUG-PROXY] Node %s not healthy or closed", nodeID)
			continue
		}

		response := pn.forwardToCloudNode(conn, req)
		if response.Success {
			log.Printf("[DEBUG-PROXY] Request succeeded on %s", nodeID)
			return response
		}

		lastError = fmt.Errorf("request failed: %s", response.Message)
		log.Printf("[DEBUG-PROXY] Request failed on %s: %s", nodeID, response.Message)
	}

	return &CloudResponse{
		Success: false,
		Message: fmt.Sprintf("All replicas failed. Last error: %v", lastError),
	}
}

func (pn *ProxyNode) forwardToCloudNode(conn *CloudConnection, req *CloudRequest) *CloudResponse {
	log.Printf("[DEBUG-PROXY] Forwarding to cloud node %s", conn.NodeID)

	reqData, err := json.Marshal(req)
	if err != nil {
		log.Printf("[DEBUG-PROXY] Marshal error: %v", err)
		return &CloudResponse{
			Success: false,
			Message: fmt.Sprintf("Failed to marshal request: %v", err),
		}
	}

	log.Printf("[DEBUG-PROXY] Sending to cloud: %s", string(reqData))

	// Lock for socket operations
	conn.mu.Lock()

	// Check if connection is closed
	if conn.closed || conn.ReqSocket == nil {
		conn.mu.Unlock()
		return &CloudResponse{
			Success: false,
			Message: "Cloud node connection is closed",
		}
	}

	_, err = conn.ReqSocket.Send(string(reqData), 0)
	if err != nil {
		conn.Healthy = false
		conn.mu.Unlock()
		log.Printf("[DEBUG-PROXY] Send error: %v", err)
		return &CloudResponse{
			Success: false,
			Message: fmt.Sprintf("Failed to send to cloud node: %v", err),
		}
	}

	log.Printf("[DEBUG-PROXY] Waiting for response from cloud node %s", conn.NodeID)

	respMsg, err := conn.ReqSocket.Recv(0)

	if err != nil {
		conn.Healthy = false
		conn.mu.Unlock()
		log.Printf("[DEBUG-PROXY] Recv error: %v", err)
		return &CloudResponse{
			Success: false,
			Message: fmt.Sprintf("Failed to receive from cloud node: %v", err),
		}
	}

	conn.Healthy = true
	conn.mu.Unlock()

	log.Printf("[DEBUG-PROXY] Received from cloud: %s", respMsg)

	var resp CloudResponse
	err = json.Unmarshal([]byte(respMsg), &resp)
	if err != nil {
		log.Printf("[DEBUG-PROXY] Unmarshal response error: %v", err)
		return &CloudResponse{
			Success: false,
			Message: fmt.Sprintf("Failed to unmarshal cloud response: %v", err),
		}
	}

	log.Printf("[DEBUG-PROXY] Successfully forwarded request to %s", conn.NodeID)
	return &resp
}

func (pn *ProxyNode) receiveFromCloudNode(conn *CloudConnection) {
	log.Printf("[Proxy] Starting receive loop for cloud node %s", conn.NodeID)

	// Create a poller for non-blocking receives with timeout
	poller := zmq.NewPoller()

	conn.mu.RLock()
	subSocket := conn.SubSocket
	conn.mu.RUnlock()

	poller.Add(subSocket, zmq.POLLIN)

	for {
		// Check if we should stop
		select {
		case <-conn.stopChan:
			log.Printf("[Proxy-Recv-%s] Received stop signal, exiting receive loop", conn.NodeID)
			return
		default:
		}

		// Poll with 1 second timeout
		sockets, err := poller.Poll(1 * time.Second)
		if err != nil {
			log.Printf("[Proxy-Recv-%s] Poller error: %v, exiting", conn.NodeID, err)

			conn.mu.Lock()
			conn.Healthy = false
			conn.mu.Unlock()
			return
		}

		// Check if we got any events
		if len(sockets) == 0 {
			// Timeout - check if we should continue
			conn.mu.RLock()
			shouldStop := conn.closed
			conn.mu.RUnlock()

			if shouldStop {
				log.Printf("[Proxy-Recv-%s] Connection closed during poll timeout, exiting", conn.NodeID)
				return
			}
			continue
		}

		// We have a message - receive it
		conn.mu.RLock()
		if conn.closed || conn.SubSocket == nil {
			conn.mu.RUnlock()
			log.Printf("[Proxy-Recv-%s] Connection closed while processing event, exiting", conn.NodeID)
			return
		}
		socket := conn.SubSocket
		conn.mu.RUnlock()

		msg, err := socket.Recv(zmq.DONTWAIT) // Non-blocking receive
		if err != nil {
			log.Printf("[Proxy-Recv-%s] Recv error: %v, exiting", conn.NodeID, err)

			conn.mu.Lock()
			conn.Healthy = false
			conn.mu.Unlock()
			return
		}

		// Successfully received a message - broadcast it to clients
		_, err = pn.clientPubSocket.Send(msg, 0)
		if err != nil {
			log.Printf("[Proxy-Recv-%s] Error broadcasting to clients: %v", conn.NodeID, err)
		}
	}
}

func (pn *ProxyNode) sendClientResponse(resp *CloudResponse) {
	data, err := json.Marshal(resp)
	if err != nil {
		log.Printf("[DEBUG-PROXY] Failed to marshal response: %v", err)
		return
	}

	log.Printf("[DEBUG-PROXY] Sending response to client: %s", string(data))

	_, err = pn.clientRepSocket.Send(string(data), 0)
	if err != nil {
		log.Printf("[DEBUG-PROXY] Failed to send response: %v", err)
	}
}

func (pn *ProxyNode) Close() {
	log.Printf("Shutting down proxy node %s...", pn.nodeID)

	// Close client sockets
	if pn.clientRepSocket != nil {
		pn.clientRepSocket.SetLinger(0)
		pn.clientRepSocket.Close()
	}
	if pn.clientPubSocket != nil {
		pn.clientPubSocket.SetLinger(0)
		pn.clientPubSocket.Close()
	}

	// Get all cloud connections
	pn.mu.Lock()
	connections := make([]*CloudConnection, 0, len(pn.cloudSockets))
	for _, conn := range pn.cloudSockets {
		connections = append(connections, conn)
	}
	pn.cloudSockets = make(map[string]*CloudConnection)
	pn.mu.Unlock()

	// Signal all receive goroutines to stop
	for _, conn := range connections {
		conn.mu.Lock()
		if !conn.closed {
			conn.closed = true
			close(conn.stopChan)
		}
		conn.mu.Unlock()
	}

	// Give goroutines time to exit cleanly
	log.Printf("Waiting for receive goroutines to exit...")
	time.Sleep(2 * time.Second)

	// Close all cloud connections
	for _, conn := range connections {
		conn.mu.Lock()
		if conn.SubSocket != nil {
			conn.SubSocket.SetLinger(0)
			conn.SubSocket.Close()
			conn.SubSocket = nil
		}
		if conn.ReqSocket != nil {
			conn.ReqSocket.SetLinger(0)
			conn.ReqSocket.Close()
			conn.ReqSocket = nil
		}
		conn.mu.Unlock()
	}

	if pn.gossipMgr != nil {
		pn.gossipMgr.Close()
	}

	log.Printf("Proxy node %s shutdown complete", pn.nodeID)
}

func (pn *ProxyNode) RemoveCloudNode(nodeID string) {
	log.Printf("[Proxy-Remove] Starting removal of cloud node %s", nodeID)

	pn.hashRing.RemoveNode(nodeID)
	log.Printf("[Proxy-Remove] Removed %s from hash ring", nodeID)

	pn.mu.Lock()
	conn, exists := pn.cloudSockets[nodeID]
	if exists {
		delete(pn.cloudSockets, nodeID)
		log.Printf("[Proxy-Remove] Removed %s from cloudSockets map", nodeID)
	}
	pn.mu.Unlock()

	if !exists {
		log.Printf("[Proxy-Remove] Cloud node %s not in connections (already removed)", nodeID)
		return
	}

	log.Printf("[Proxy-Remove] Signaling receive goroutine for %s to stop", nodeID)

	// Signal the goroutine to stop FIRST
	conn.mu.Lock()
	if !conn.closed {
		conn.closed = true
		close(conn.stopChan)
		log.Printf("[Proxy-Remove] Stop signal sent to %s", nodeID)
	} else {
		log.Printf("[Proxy-Remove] %s already marked as closed", nodeID)
	}
	conn.mu.Unlock()

	// Give the goroutine time to exit cleanly
	log.Printf("[Proxy-Remove] Waiting for receive goroutine of %s to exit...", nodeID)
	time.Sleep(2 * time.Second)
	log.Printf("[Proxy-Remove] Wait complete for %s", nodeID)

	// Now close the sockets
	log.Printf("[Proxy-Remove] Closing sockets for %s", nodeID)
	conn.mu.Lock()

	if conn.SubSocket != nil {
		log.Printf("[Proxy-Remove] Closing SUB socket for %s", nodeID)
		conn.SubSocket.SetLinger(0)
		conn.SubSocket.Close()
		conn.SubSocket = nil
		log.Printf("[Proxy-Remove] SUB socket closed for %s", nodeID)
	}

	if conn.ReqSocket != nil {
		log.Printf("[Proxy-Remove] Closing REQ socket for %s", nodeID)
		conn.ReqSocket.SetLinger(0)
		conn.ReqSocket.Close()
		conn.ReqSocket = nil
		log.Printf("[Proxy-Remove] REQ socket closed for %s", nodeID)
	}

	conn.mu.Unlock()

	log.Printf("[Proxy-Remove] Successfully removed cloud node %s from proxy", nodeID)
}

func (pn *ProxyNode) GetCloudNodes() []string {
	return pn.hashRing.GetAllNodes()
}
