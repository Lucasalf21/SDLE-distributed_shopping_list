package main

import (
	"encoding/json"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strings"
	"time"

	zmq "github.com/pebbe/zmq4"
)

// NewCloudStorage creates a new cloud storage instance with the given data directory
func NewCloudStorage(dataDir string) (*CloudStorage, error) {
	err := os.MkdirAll(dataDir, 0755)
	if err != nil {
		return nil, err
	}

	storage := &CloudStorage{
		dataDir: dataDir,
		lists:   make(map[string]*ShoppingList),
	}

	storage.loadAllLists()
	return storage, nil
}

// SaveList stores a shopping list in cloud storage
func (cs *CloudStorage) SaveList(list *ShoppingList) error {
	cs.mu.Lock()
	defer cs.mu.Unlock()

	cs.lists[list.ID] = list

	data, err := json.MarshalIndent(list, "", "  ")
	if err != nil {
		return err
	}

	filename := filepath.Join(cs.dataDir, fmt.Sprintf("%s.json", list.ID))
	return os.WriteFile(filename, data, 0644)
}

// GetList retrieves a shopping list from cloud storage by ID
func (cs *CloudStorage) GetList(id string) (*ShoppingList, error) {
	cs.mu.RLock()
	defer cs.mu.RUnlock()

	if list, exists := cs.lists[id]; exists {
		return list, nil
	}

	return nil, fmt.Errorf("list not found: %s", id)
}

// GetAllLists returns all shopping lists stored in the cloud
func (cs *CloudStorage) GetAllLists() []*ShoppingList {
	cs.mu.RLock()
	defer cs.mu.RUnlock()

	lists := make([]*ShoppingList, 0, len(cs.lists))
	for _, list := range cs.lists {
		lists = append(lists, list)
	}
	return lists
}

// loadAllLists loads all persisted shopping lists from disk
func (cs *CloudStorage) loadAllLists() error {
	files, err := os.ReadDir(cs.dataDir)
	if err != nil {
		return nil
	}

	for _, file := range files {
		if file.IsDir() || filepath.Ext(file.Name()) != ".json" {
			continue
		}

		data, err := os.ReadFile(filepath.Join(cs.dataDir, file.Name()))
		if err != nil {
			continue
		}

		var list ShoppingList
		if err := json.Unmarshal(data, &list); err != nil {
			continue
		}

		// Ensure CRDT structures are initialized
		cs.ensureCRDTStructures(&list)

		cs.lists[list.ID] = &list
	}

	log.Printf("Loaded %d lists from disk", len(cs.lists))
	return nil
}

// ensureCRDTStructures initializes CRDT data structures if they don't exist
func (cs *CloudStorage) ensureCRDTStructures(list *ShoppingList) {
	if list.VectorClock == nil {
		list.VectorClock = make(VectorClock)
	}

	if list.Tombstones == nil {
		list.Tombstones = NewAWORSet()
	}

	for _, item := range list.Items {
		if item.Name == nil {
			item.Name = NewMVRegister()
		}
		if item.Quantity == nil {
			item.Quantity = NewPNCounter()
		}
		if item.Checked == nil {
			item.Checked = NewMVRegister()
		}
		if item.VectorClock == nil {
			item.VectorClock = make(VectorClock)
		}
	}
}

// MergeLists merges two shopping lists using CRDT merge semantics
func (cs *CloudStorage) MergeLists(local, remote *ShoppingList) *ShoppingList {
	// Merge vector clocks
	mergedClock := local.VectorClock.Merge(remote.VectorClock)

	merged := &ShoppingList{
		ID:          local.ID,
		Name:        local.Name,
		Items:       make(map[string]*ListItem),
		VectorClock: mergedClock,
		Tombstones:  NewAWORSet(),
	}

	// Merge tombstones
	merged.Tombstones.Merge(local.Tombstones)
	merged.Tombstones.Merge(remote.Tombstones)

	// Collect all item IDs from both lists
	allItemIDs := make(map[string]bool)
	for itemID := range local.Items {
		allItemIDs[itemID] = true
	}
	for itemID := range remote.Items {
		allItemIDs[itemID] = true
	}

	// Merge items
	for itemID := range allItemIDs {
		// Skip if item is in tombstones
		if merged.Tombstones.Contains(itemID) {
			continue
		}

		localItem, hasLocal := local.Items[itemID]
		remoteItem, hasRemote := remote.Items[itemID]

		if hasLocal && hasRemote {
			// Both have the item - merge them
			merged.Items[itemID] = cs.mergeItems(localItem, remoteItem)
		} else if hasLocal {
			merged.Items[itemID] = localItem
		} else if hasRemote {
			merged.Items[itemID] = remoteItem
		}
	}

	return merged
}

// mergeItems merges two list items using CRDT merge semantics
func (cs *CloudStorage) mergeItems(local, remote *ListItem) *ListItem {
	merged := &ListItem{
		ID:          local.ID,
		Name:        NewMVRegister(),
		Quantity:    NewPNCounter(),
		Checked:     NewMVRegister(),
		VectorClock: local.VectorClock.Merge(remote.VectorClock),
	}

	// Merge name
	merged.Name.Merge(local.Name)
	merged.Name.Merge(remote.Name)

	// Merge quantity
	merged.Quantity.Merge(local.Quantity)
	merged.Quantity.Merge(remote.Quantity)

	// Merge checked status
	merged.Checked.Merge(local.Checked)
	merged.Checked.Merge(remote.Checked)

	return merged
}

// NewCloudNode creates a new cloud node with the given ID and ports
func NewCloudNode(nodeID, host string, port, pubPort, gossipPort int) (*CloudNode, error) {
	dataDir := fmt.Sprintf("./data/cloud-%s", nodeID)
	storage, err := NewCloudStorage(dataDir)
	if err != nil {
		return nil, err
	}

	cloudNode := &CloudNode{
		nodeID:         nodeID,
		host:           host,
		storage:        storage,
		port:           port,
		pubPort:        pubPort,
		gossipPort:     gossipPort,
		replicaSockets: make(map[string]*zmq.Socket),
	}

	// Initialize hash ring
	cloudNode.hashRing = NewConsistentHashRing(VirtualNodesCount)

	return cloudNode, nil
}

// Start initializes the cloud node and begins accepting requests
func (cn *CloudNode) Start(seedGossipAddr string) error {
	var err error

	// Create REP socket for handling client requests
	cn.repSocket, err = zmq.NewSocket(zmq.REP)
	if err != nil {
		return fmt.Errorf("failed to create REP socket: %v", err)
	}
	cn.repSocket.SetLinger(0)

	addr := fmt.Sprintf("tcp://%s:%d", cn.host, cn.port)
	err = cn.repSocket.Bind(addr)
	if err != nil {
		return fmt.Errorf("failed to bind REP socket to %s: %v", addr, err)
	}

	// Create PUB socket for broadcasting updates
	cn.pubSocket, err = zmq.NewSocket(zmq.PUB)
	if err != nil {
		return fmt.Errorf("failed to create PUB socket: %v", err)
	}
	cn.pubSocket.SetLinger(0)

	pubAddr := fmt.Sprintf("tcp://%s:%d", cn.host, cn.pubPort)
	err = cn.pubSocket.Bind(pubAddr)
	if err != nil {
		return fmt.Errorf("failed to bind PUB socket to %s: %v", pubAddr, err)
	}

	// Initialize gossip manager
	gossipBindAddr := fmt.Sprintf("tcp://%s:%d", cn.host, cn.gossipPort)
	gossipPublicAddr := fmt.Sprintf("tcp://%s:%d", cn.host, cn.gossipPort)

	cn.gossipMgr, err = NewGossipManager(
		cn.nodeID,
		addr,    // REP address
		pubAddr, // PUB address
		gossipPublicAddr,
	)
	if err != nil {
		return fmt.Errorf("failed to create gossip manager: %v", err)
	}

	// Add self to hash ring
	cn.hashRing.AddNode(cn.nodeID)

	err = cn.gossipMgr.Start(gossipBindAddr)
	if err != nil {
		return fmt.Errorf("failed to start gossip: %v", err)
	}

	// Join cluster if seed provided
	if seedGossipAddr != "" {
		err = cn.gossipMgr.JoinCluster(seedGossipAddr)
		if err != nil {
			log.Printf("Warning: Failed to join cluster via seed: %v", err)
		}
	}

	log.Printf("Cloud node %s started:", cn.nodeID)
	log.Printf("  REQ/REP: %s", addr)
	log.Printf("  PUB:     %s", pubAddr)
	log.Printf("  Gossip:  %s", gossipBindAddr)

	// Start handling requests
	go cn.handleRequests()

	// Start monitoring cluster changes
	go cn.monitorCluster()

	// Start periodic tombstone cleanup
	go func() {
		ticker := time.NewTicker(1 * time.Hour)
		defer ticker.Stop()
		for range ticker.C {
			cn.cleanupTombstones()
		}
	}()

	return nil
}

// monitorCluster watches for cluster membership changes and updates hash ring
func (cn *CloudNode) monitorCluster() {
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()

	lastView := make(map[string]bool)
	lastNodeCount := 0

	for range ticker.C {
		currentView := cn.gossipMgr.GetClusterView()
		currentNodeCount := 0

		for nodeID, node := range currentView {
			if node.Status == StatusAlive {
				if !strings.HasPrefix(nodeID, "cloud") {
					continue
				}

				currentNodeCount++

				if !lastView[nodeID] {
					log.Printf("[Cluster] Adding cloud node %s to hash ring", nodeID)
					cn.hashRing.AddNode(nodeID)

					if nodeID != cn.nodeID {
						cn.connectToNode(nodeID, node.Address)

						// Sync data to new/rejoined node
						go cn.syncNewNode(nodeID)

						// After a node joins, rebalance our own data
						go func() {
							time.Sleep(3 * time.Second)
							log.Printf("[Cluster] Triggering rebalance after node %s joined", nodeID)
							cn.rebalanceData()
						}()
					} else {
						// This node (self) just rejoined - pull updates from other nodes
						go func() {
							time.Sleep(2 * time.Second) // Wait for connections to stabilize
							log.Printf("[Cluster] This node rejoined - performing anti-entropy")
							cn.syncAfterRejoin()
						}()
					}

					lastView[nodeID] = true
				}
			} else if lastView[nodeID] {
				log.Printf("[Cluster] Removing cloud node %s from hash ring", nodeID)
				cn.hashRing.RemoveNode(nodeID)
				cn.disconnectFromNode(nodeID)
				delete(lastView, nodeID)
				currentNodeCount--
			}
		}

		// Check for removed nodes
		for nodeID := range lastView {
			if _, exists := currentView[nodeID]; !exists {
				log.Printf("[Cluster] Cloud node %s left cluster", nodeID)
				cn.hashRing.RemoveNode(nodeID)
				cn.disconnectFromNode(nodeID)
				delete(lastView, nodeID)
			}
		}

		// If cluster size changed, trigger rebalancing after stabilization
		if currentNodeCount != lastNodeCount && lastNodeCount > 0 {
			log.Printf("[Cluster] Cluster size changed: %d -> %d nodes", lastNodeCount, currentNodeCount)
			go func() {
				time.Sleep(5 * time.Second)
				log.Printf("[Cluster] Triggering rebalance after topology change")
				cn.rebalanceData()
			}()
		}

		lastNodeCount = currentNodeCount
	}
}

// connectToNode creates a REQ socket connection to another cloud node
func (cn *CloudNode) connectToNode(nodeID, address string) {
	cn.replicaSocketMu.Lock()
	defer cn.replicaSocketMu.Unlock()

	// Check if already connected
	if _, exists := cn.replicaSockets[nodeID]; exists {
		return
	}

	// Create REQ socket for this node
	socket, err := zmq.NewSocket(zmq.REQ)
	if err != nil {
		log.Printf("[Cluster] Failed to create socket for %s: %v", nodeID, err)
		return
	}

	socket.SetLinger(0)
	socket.SetRcvtimeo(2 * time.Second) // 2 second timeout

	err = socket.Connect(address)
	if err != nil {
		log.Printf("[Cluster] Failed to connect to %s at %s: %v", nodeID, address, err)
		socket.Close()
		return
	}

	cn.replicaSockets[nodeID] = socket
	log.Printf("[Cluster] Connected to node %s at %s", nodeID, address)
}

// disconnectFromNode closes the connection to another cloud node
func (cn *CloudNode) disconnectFromNode(nodeID string) {
	cn.replicaSocketMu.Lock()
	defer cn.replicaSocketMu.Unlock()

	if socket, exists := cn.replicaSockets[nodeID]; exists {
		socket.Close()
		delete(cn.replicaSockets, nodeID)
		log.Printf("[Cluster] Disconnected from node %s", nodeID)
	}
}

// handleRequests continuously listens for incoming client requests and processes them
func (cn *CloudNode) handleRequests() {
	for {
		msg, err := cn.repSocket.Recv(0)
		if err != nil {
			log.Printf("Receive error: %v", err)
			continue
		}

		log.Printf("[DEBUG] Received request: %s", msg)

		var req CloudRequest
		err = json.Unmarshal([]byte(msg), &req)
		if err != nil {
			log.Printf("[DEBUG] Failed to unmarshal request: %v", err)
			cn.sendResponse(&CloudResponse{
				Success: false,
				Message: "Invalid request format",
			})
			continue
		}

		log.Printf("[DEBUG] Request type: %s, ListID: %s", req.Type, req.ListID)

		response := cn.processRequest(&req)

		log.Printf("[DEBUG] Response success: %v, message: %s", response.Success, response.Message)

		cn.sendResponse(response)

		log.Printf("[DEBUG] Response sent")
	}
}

// processRequest routes incoming requests to appropriate handler based on request type
func (cn *CloudNode) processRequest(req *CloudRequest) *CloudResponse {
	switch req.Type {
	case "sync_push":
		return cn.handleSyncPush(req)
	case "sync_pull":
		return cn.handleSyncPull(req)
	case "get_list":
		return cn.handleGetList(req)
	case "replicate":
		return cn.handleReplicate(req)
	case "read":
		return cn.handleRead(req)
	case "full_sync":
		return cn.handleFullSync(req)
	case "rollback": // ADD THIS CASE
		return cn.handleRollback(req)
	default:
		return &CloudResponse{
			Success: false,
			Message: fmt.Sprintf("Unknown request type: %s", req.Type),
		}
	}
}

func (cn *CloudNode) handleRollback(req *CloudRequest) *CloudResponse {
	if req.Operation == nil {
		return &CloudResponse{
			Success: false,
			Message: "No operation provided for rollback",
		}
	}

	log.Printf("[Rollback] Received rollback request for operation %s on list %s",
		req.Operation.Type, req.Operation.ListID)

	cn.undoOperation(req.Operation)

	return &CloudResponse{
		Success: true,
		Message: "Rollback completed",
	}
}

// handleReplicate processes replication requests from other cloud nodes
func (cn *CloudNode) handleReplicate(req *CloudRequest) *CloudResponse {
	if req.Operation == nil {
		return &CloudResponse{
			Success: false,
			Message: "No operation provided",
		}
	}

	err := cn.applyOperation(req.Operation)
	if err != nil {
		return &CloudResponse{
			Success: false,
			Message: fmt.Sprintf("Failed to apply operation: %v", err),
		}
	}

	return &CloudResponse{
		Success: true,
		Message: "Replicated successfully",
	}
}

// handleRead processes read requests from other cloud nodes
func (cn *CloudNode) handleRead(req *CloudRequest) *CloudResponse {
	if req.ListID == "" {
		return &CloudResponse{
			Success: false,
			Message: "List ID required",
		}
	}

	list, err := cn.storage.GetList(req.ListID)
	if err != nil {
		return &CloudResponse{
			Success: false,
			Message: fmt.Sprintf("List not found: %s", req.ListID),
		}
	}

	// Convert to response format
	listData, _ := json.Marshal(list)

	return &CloudResponse{
		Success: true,
		Data:    json.RawMessage(listData),
	}
}

// Replace the handleSyncPush function in cloud_node.go (around line 478)
// This version implements rollback when write quorum fails

func (cn *CloudNode) handleSyncPush(req *CloudRequest) *CloudResponse {
	if req.Operation == nil {
		return &CloudResponse{
			Success: false,
			Message: "No operation provided",
		}
	}

	log.Printf("[DEBUG] handleSyncPush: Operation type=%s, ListID=%s", req.Operation.Type, req.Operation.ListID)

	// Determine replica nodes using hash ring
	replicaNodes, err := cn.hashRing.GetNodes(req.Operation.ListID, ReplicationFactor)
	if err != nil {
		log.Printf("[DEBUG] Failed to get replica nodes: %v", err)
		return &CloudResponse{
			Success: false,
			Message: fmt.Sprintf("Failed to determine replicas: %v", err),
		}
	}

	log.Printf("[DEBUG] Replica nodes for %s: %v", req.Operation.ListID, replicaNodes)

	successCount := 0
	successfulNodes := make([]string, 0)

	// Apply locally first if we're one of the replicas
	isReplica := false
	localApplied := false
	for _, nodeID := range replicaNodes {
		if nodeID == cn.nodeID {
			isReplica = true
			break
		}
	}

	if isReplica {
		log.Printf("[DEBUG] Applying operation locally on %s", cn.nodeID)
		err := cn.applyOperation(req.Operation)
		if err == nil {
			successCount++
			localApplied = true
			successfulNodes = append(successfulNodes, cn.nodeID)
			log.Printf("[DEBUG] Local application successful")
		} else {
			log.Printf("[DEBUG] Local application failed: %v", err)
		}
	}

	// Replicate to ALL replica nodes
	for _, nodeID := range replicaNodes {
		if nodeID == cn.nodeID && isReplica {
			continue // Already applied locally above
		}

		log.Printf("[DEBUG] Attempting replication to %s...", nodeID)
		if cn.replicateToNode(nodeID, req.Operation) {
			successCount++
			successfulNodes = append(successfulNodes, nodeID)
			log.Printf("[DEBUG] Replication to %s succeeded", nodeID)
		} else {
			log.Printf("[DEBUG] Replication to %s failed", nodeID)
		}
	}

	log.Printf("[DEBUG] Total successes: %d, needed quorum: %d", successCount, WriteQuorum)

	// Check if we met write quorum
	if successCount < WriteQuorum {
		log.Printf("[Rollback] Write quorum not met (%d/%d), rolling back operation", successCount, WriteQuorum)

		// Rollback the operation on nodes where it succeeded
		cn.rollbackOperation(req.Operation, successfulNodes, localApplied)

		return &CloudResponse{
			Success: false,
			Message: fmt.Sprintf("Write quorum not met: %d/%d replicas succeeded (rolled back)", successCount, WriteQuorum),
		}
	}

	// Broadcast the operation to all connected clients
	cn.broadcastOperation(req.Operation)

	return &CloudResponse{
		Success: true,
		Message: fmt.Sprintf("Operation synced to %d/%d replicas (quorum: %d)", successCount, len(replicaNodes), WriteQuorum),
	}
}

// Add this NEW function after handleSyncPush

// rollbackOperation undoes an operation that failed to meet write quorum
func (cn *CloudNode) rollbackOperation(op *Operation, successfulNodes []string, localApplied bool) {
	log.Printf("[Rollback] Starting rollback for operation %s on list %s", op.Type, op.ListID)

	// Rollback locally if we applied it
	if localApplied {
		log.Printf("[Rollback] Rolling back local operation")
		cn.undoOperation(op)
	}

	// Send rollback to remote nodes that succeeded
	for _, nodeID := range successfulNodes {
		if nodeID == cn.nodeID {
			continue // Already rolled back locally
		}

		log.Printf("[Rollback] Sending rollback to %s", nodeID)
		cn.sendRollback(nodeID, op)
	}

	log.Printf("[Rollback] Rollback complete for operation on list %s", op.ListID)
}

// Add this NEW function after rollbackOperation

// undoOperation reverses an operation locally
func (cn *CloudNode) undoOperation(op *Operation) {
	switch op.Type {
	case "create_list":
		// Delete the list
		cn.storage.mu.Lock()
		delete(cn.storage.lists, op.ListID)
		cn.storage.mu.Unlock()

		// Delete from disk
		filename := filepath.Join(cn.storage.dataDir, fmt.Sprintf("%s.json", op.ListID))
		os.Remove(filename)
		log.Printf("[Rollback] Deleted list %s", op.ListID)

	case "add_item":
		// Remove the item
		list, err := cn.storage.GetList(op.ListID)
		if err != nil {
			return
		}

		itemData, _ := json.Marshal(op.Data)
		var item ListItem
		if json.Unmarshal(itemData, &item) != nil {
			return
		}

		delete(list.Items, item.ID)
		cn.storage.SaveList(list)
		log.Printf("[Rollback] Removed item %s from list %s", item.ID, op.ListID)

	case "remove_item":
		// Re-add the item (remove from tombstones)
		list, err := cn.storage.GetList(op.ListID)
		if err != nil {
			return
		}

		// Remove from tombstones
		if list.Tombstones != nil {
			delete(list.Tombstones.Removes, op.ItemID)
		}
		// Note: We can't restore the item data, but at least we remove the tombstone
		cn.storage.SaveList(list)
		log.Printf("[Rollback] Removed tombstone for item %s from list %s", op.ItemID, op.ListID)

	case "check_item", "update_quantity", "resolve_conflict":
		// For these operations, we'd need to store previous state
		// For now, log that we can't fully rollback
		log.Printf("[Rollback] Cannot fully rollback %s operation (would need previous state)", op.Type)
	}
}

// Add this NEW function after undoOperation

// sendRollback sends a rollback request to another cloud node
func (cn *CloudNode) sendRollback(nodeID string, op *Operation) bool {
	node := cn.gossipMgr.GetClusterView()[nodeID]
	if node == nil || node.Status != StatusAlive {
		return false
	}

	cn.replicaSocketMu.Lock()
	socket, exists := cn.replicaSockets[nodeID]
	if !exists {
		cn.replicaSocketMu.Unlock()
		return false
	}
	defer cn.replicaSocketMu.Unlock()

	// Use CloudRequest with rollback type
	req := &CloudRequest{
		Type:      "rollback",
		Operation: op,
	}

	data, err := json.Marshal(req)
	if err != nil {
		log.Printf("[Rollback] Failed to marshal rollback request: %v", err)
		return false
	}

	if _, err := socket.Send(string(data), 0); err != nil {
		log.Printf("[Rollback] Failed to send rollback to %s: %v", nodeID, err)
		return false
	}

	reply, err := socket.Recv(0)
	if err != nil {
		log.Printf("[Rollback] Failed to receive rollback response from %s: %v", nodeID, err)
		return false
	}

	var resp CloudResponse
	if err := json.Unmarshal([]byte(reply), &resp); err != nil {
		log.Printf("[Rollback] Failed to unmarshal rollback response: %v", err)
		return false
	}

	if resp.Success {
		log.Printf("[Rollback] Successfully rolled back on %s", nodeID)
	} else {
		log.Printf("[Rollback] Rollback failed on %s: %s", nodeID, resp.Message)
	}

	return resp.Success
}

// handleFullSync processes full list synchronization requests from other cloud nodes
func (cn *CloudNode) handleFullSync(req *CloudRequest) *CloudResponse {
	if req.ListID == "" || req.Data == nil {
		return &CloudResponse{
			Success: false,
			Message: "ListID and data are required for full_sync",
		}
	}

	raw, err := json.Marshal(req.Data)
	if err != nil {
		return &CloudResponse{
			Success: false,
			Message: fmt.Sprintf("Failed to marshal incoming list: %v", err),
		}
	}

	var incoming ShoppingList
	if err := json.Unmarshal(raw, &incoming); err != nil {
		return &CloudResponse{
			Success: false,
			Message: fmt.Sprintf("Failed to unmarshal incoming list: %v", err),
		}
	}

	cn.storage.ensureCRDTStructures(&incoming)

	existing, err := cn.storage.GetList(req.ListID)
	if err == nil {
		merged := cn.storage.MergeLists(existing, &incoming)
		if err := cn.storage.SaveList(merged); err != nil {
			return &CloudResponse{
				Success: false,
				Message: fmt.Sprintf("Failed to save merged list: %v", err),
			}
		}
	} else {
		if err := cn.storage.SaveList(&incoming); err != nil {
			return &CloudResponse{
				Success: false,
				Message: fmt.Sprintf("Failed to save new list: %v", err),
			}
		}
	}

	return &CloudResponse{
		Success: true,
		Message: "Full sync applied",
	}
}

// replicateToNode sends an operation to another cloud node for replication
func (cn *CloudNode) replicateToNode(nodeID string, op *Operation) bool {
	log.Printf("[DEBUG] replicateToNode: Starting replication to %s", nodeID)

	node := cn.gossipMgr.GetClusterView()[nodeID]
	if node == nil || node.Status != StatusAlive {
		log.Printf("[DEBUG] Node %s not alive or not found in cluster view", nodeID)
		return false
	}

	cn.replicaSocketMu.Lock()
	socket, exists := cn.replicaSockets[nodeID]
	if !exists {
		cn.replicaSocketMu.Unlock()
		log.Printf("[DEBUG] No socket connection to %s", nodeID)
		return false
	}
	defer cn.replicaSocketMu.Unlock()

	// Use CloudRequest for consistency
	req := &CloudRequest{
		Type:      "replicate",
		Operation: op,
	}

	data, err := json.Marshal(req)
	if err != nil {
		log.Printf("[DEBUG] Failed to marshal request: %v", err)
		return false
	}

	log.Printf("[DEBUG] Sending replicate request to %s", nodeID)
	if _, err := socket.Send(string(data), 0); err != nil {
		log.Printf("[DEBUG] Send failed: %v", err)
		return false
	}

	log.Printf("[DEBUG] Waiting for response from %s", nodeID)
	reply, err := socket.Recv(0)
	if err != nil {
		log.Printf("[DEBUG] Recv failed: %v", err)
		return false
	}

	log.Printf("[DEBUG] Received response from %s: %s", nodeID, reply)

	var resp CloudResponse
	if err := json.Unmarshal([]byte(reply), &resp); err != nil {
		log.Printf("[DEBUG] Failed to unmarshal response: %v", err)
		return false
	}

	if !resp.Success {
		log.Printf("[DEBUG] Node %s reported error: %s", nodeID, resp.Message)
	}

	return resp.Success
}

// sendFullListToNode sends the full state of a list to another cloud node
func (cn *CloudNode) sendFullListToNode(nodeID string, list *ShoppingList) bool {
	node := cn.gossipMgr.GetClusterView()[nodeID]
	if node == nil || node.Status != StatusAlive {
		return false
	}

	cn.replicaSocketMu.Lock()
	socket, exists := cn.replicaSockets[nodeID]
	if !exists {
		cn.replicaSocketMu.Unlock()
		log.Printf("[FullSync] No connection to %s", nodeID)
		return false
	}
	defer cn.replicaSocketMu.Unlock()

	req := &CloudRequest{
		Type:   "full_sync",
		ListID: list.ID,
		Data:   list,
	}

	data, err := json.Marshal(req)
	if err != nil {
		log.Printf("[FullSync] Failed to marshal request for %s: %v", nodeID, err)
		return false
	}

	if _, err := socket.Send(string(data), 0); err != nil {
		log.Printf("[FullSync] Failed to send to %s: %v", nodeID, err)
		return false
	}

	reply, err := socket.Recv(0)
	if err != nil {
		log.Printf("[FullSync] Failed to receive from %s: %v", nodeID, err)
		return false
	}

	var resp CloudResponse
	if err := json.Unmarshal([]byte(reply), &resp); err != nil {
		log.Printf("[FullSync] Failed to unmarshal response from %s: %v", nodeID, err)
		return false
	}

	if !resp.Success {
		log.Printf("[FullSync] Node %s reported error: %s", nodeID, resp.Message)
	}

	return resp.Success
}

// handleSyncPull retrieves shopping lists from cloud storage for client synchronization
func (cn *CloudNode) handleSyncPull(req *CloudRequest) *CloudResponse {
	if req.ListID == "" {
		lists := cn.storage.GetAllLists()
		return &CloudResponse{
			Success: true,
			Data:    lists,
		}
	}

	list, err := cn.storage.GetList(req.ListID)
	if err != nil {
		return &CloudResponse{
			Success: false,
			Message: fmt.Sprintf("List not found: %s", req.ListID),
		}
	}

	return &CloudResponse{
		Success: true,
		Data:    list,
	}
}

// handleGetList retrieves a specific shopping list with quorum reads
func (cn *CloudNode) handleGetList(req *CloudRequest) *CloudResponse {
	if req.ListID == "" {
		return &CloudResponse{
			Success: false,
			Message: "List ID required",
		}
	}

	// Determine replica nodes
	replicaNodes, err := cn.hashRing.GetNodes(req.ListID, ReplicationFactor)
	if err != nil {
		return &CloudResponse{
			Success: false,
			Message: fmt.Sprintf("Failed to determine replicas: %v", err),
		}
	}

	// Try to read from quorum
	lists := make([]*ShoppingList, 0)

	// Try local first if we're a replica
	for _, nodeID := range replicaNodes {
		if nodeID == cn.nodeID {
			if list, err := cn.storage.GetList(req.ListID); err == nil {
				lists = append(lists, list)
			}
			break
		}
	}

	// Read from other replicas if needed
	if len(lists) < ReadQuorum {
		for _, nodeID := range replicaNodes {
			if nodeID == cn.nodeID {
				continue
			}

			if list := cn.readFromNode(nodeID, req.ListID); list != nil {
				lists = append(lists, list)
				if len(lists) >= ReadQuorum {
					break
				}
			}
		}
	}

	if len(lists) < ReadQuorum {
		return &CloudResponse{
			Success: false,
			Message: fmt.Sprintf("Read quorum not met: %d/%d", len(lists), ReadQuorum),
		}
	}

	// Merge all versions using CRDT semantics
	merged := lists[0]
	for i := 1; i < len(lists); i++ {
		merged = cn.storage.MergeLists(merged, lists[i])
	}

	return &CloudResponse{
		Success: true,
		Data:    merged,
	}
}

// readFromNode reads a list from another cloud node
func (cn *CloudNode) readFromNode(nodeID, listID string) *ShoppingList {
	node := cn.gossipMgr.GetClusterView()[nodeID]
	if node == nil || node.Status != StatusAlive {
		return nil
	}

	cn.replicaSocketMu.Lock()
	socket, exists := cn.replicaSockets[nodeID]
	if !exists {
		cn.replicaSocketMu.Unlock()
		log.Printf("[Read] No connection to %s", nodeID)
		return nil
	}
	defer cn.replicaSocketMu.Unlock()

	req := &CloudRequest{
		Type:   "read",
		ListID: listID,
	}

	data, err := json.Marshal(req)
	if err != nil {
		log.Printf("[Read] Failed to marshal request for %s: %v", nodeID, err)
		return nil
	}

	if _, err := socket.Send(string(data), 0); err != nil {
		log.Printf("[Read] Failed to send to %s: %v", nodeID, err)
		return nil
	}

	reply, err := socket.Recv(0)
	if err != nil {
		log.Printf("[Read] Failed to receive from %s: %v", nodeID, err)
		return nil
	}

	var resp CloudResponse
	if err := json.Unmarshal([]byte(reply), &resp); err != nil {
		log.Printf("[Read] Failed to unmarshal response from %s: %v", nodeID, err)
		return nil
	}

	if !resp.Success || resp.Data == nil {
		return nil
	}

	raw, err := json.Marshal(resp.Data)
	if err != nil {
		log.Printf("[Read] Failed to remarshal list from %s: %v", nodeID, err)
		return nil
	}

	var list ShoppingList
	if err := json.Unmarshal(raw, &list); err != nil {
		log.Printf("[Read] Failed to decode list from %s: %v", nodeID, err)
		return nil
	}

	cn.storage.ensureCRDTStructures(&list)

	return &list
}

// applyOperation applies a CRDT operation to the cloud storage
func (cn *CloudNode) applyOperation(op *Operation) error {
	switch op.Type {
	case "create_list":
		existingList, err := cn.storage.GetList(op.ListID)

		listData, _ := json.Marshal(op.Data)
		var incomingList ShoppingList
		if err := json.Unmarshal(listData, &incomingList); err != nil {
			return err
		}

		if err == nil {
			merged := cn.storage.MergeLists(existingList, &incomingList)
			return cn.storage.SaveList(merged)
		}

		return cn.storage.SaveList(&incomingList)

	case "add_item":
		list, err := cn.storage.GetList(op.ListID)
		if err != nil {
			list = NewShoppingList(
				op.ListID,
				fmt.Sprintf("List %s", op.ListID[:8]),
				op.VectorClock,
			)
		}

		itemData, _ := json.Marshal(op.Data)
		var item ListItem
		err = json.Unmarshal(itemData, &item)
		if err != nil {
			return err
		}

		if existingItem, exists := list.Items[item.ID]; exists {
			merged := cn.storage.mergeItems(existingItem, &item)
			list.Items[item.ID] = merged
		} else {
			list.Items[item.ID] = &item
		}

		list.VectorClock = list.VectorClock.Merge(op.VectorClock)
		return cn.storage.SaveList(list)

	case "remove_item":
		list, err := cn.storage.GetList(op.ListID)
		if err != nil {
			return nil
		}

		list.Tombstones.Add(op.ItemID, op.VectorClock)
		delete(list.Items, op.ItemID)
		list.VectorClock = list.VectorClock.Merge(op.VectorClock)
		return cn.storage.SaveList(list)

	case "check_item":
		list, err := cn.storage.GetList(op.ListID)
		if err != nil {
			return nil
		}

		item, exists := list.Items[op.ItemID]
		if !exists {
			return fmt.Errorf("item not found")
		}

		var checked bool
		if b, ok := op.Data.(bool); ok {
			checked = b
		} else {
			dataBytes, _ := json.Marshal(op.Data)
			if json.Unmarshal(dataBytes, &checked) != nil {
				return fmt.Errorf("invalid checked value")
			}
		}

		item.Checked.Set(checked, op.VectorClock)
		item.VectorClock = item.VectorClock.Merge(op.VectorClock)
		list.VectorClock = list.VectorClock.Merge(op.VectorClock)
		return cn.storage.SaveList(list)

	case "update_quantity":
		list, err := cn.storage.GetList(op.ListID)
		if err != nil {
			return nil
		}

		item, exists := list.Items[op.ItemID]
		if !exists {
			return fmt.Errorf("item not found")
		}

		var delta int
		switch v := op.Data.(type) {
		case int:
			delta = v
		case float64:
			delta = int(v)
		default:
			dataBytes, _ := json.Marshal(op.Data)
			if json.Unmarshal(dataBytes, &delta) != nil {
				return fmt.Errorf("invalid delta value")
			}
		}

		if delta > 0 {
			item.Quantity.Increment(op.NodeID, int64(delta))
		} else if delta < 0 {
			item.Quantity.Decrement(op.NodeID, int64(-delta))
		}

		item.VectorClock = item.VectorClock.Merge(op.VectorClock)
		list.VectorClock = list.VectorClock.Merge(op.VectorClock)
		return cn.storage.SaveList(list)

	case "resolve_conflict":
		list, err := cn.storage.GetList(op.ListID)
		if err != nil {
			return nil
		}

		item, exists := list.Items[op.ItemID]
		if !exists {
			return fmt.Errorf("item not found")
		}

		var resolution string
		switch v := op.Data.(type) {
		case string:
			resolution = v
		default:
			dataBytes, _ := json.Marshal(op.Data)
			if json.Unmarshal(dataBytes, &resolution) != nil {
				return fmt.Errorf("invalid resolution value")
			}
		}

		if item.Name != nil {
			item.Name.Set(resolution, op.VectorClock)
		}

		item.VectorClock = item.VectorClock.Merge(op.VectorClock)
		list.VectorClock = list.VectorClock.Merge(op.VectorClock)
		return cn.storage.SaveList(list)
	}

	return nil
}

// broadcastOperation publishes an operation to all subscribed clients
func (cn *CloudNode) broadcastOperation(op *Operation) {
	data, err := json.Marshal(op)
	if err != nil {
		log.Printf("Failed to marshal operation for broadcast: %v", err)
		return
	}

	_, err = cn.pubSocket.Send(string(data), 0)
	if err != nil {
		log.Printf("Failed to broadcast operation: %v", err)
	}
}

// sendResponse sends a response back to the requesting client
func (cn *CloudNode) sendResponse(resp *CloudResponse) {
	data, err := json.Marshal(resp)
	if err != nil {
		log.Printf("Failed to marshal response: %v", err)
		return
	}

	_, err = cn.repSocket.Send(string(data), 0)
	if err != nil {
		log.Printf("Failed to send response: %v", err)
	}
}

// Close gracefully shuts down the cloud node
func (cn *CloudNode) Close() {
	log.Printf("Shutting down cloud node %s...", cn.nodeID)

	if cn.repSocket != nil {
		cn.repSocket.SetLinger(0)
		cn.repSocket.Close()
	}
	if cn.pubSocket != nil {
		cn.pubSocket.SetLinger(0)
		cn.pubSocket.Close()
	}

	// Close all replica sockets
	cn.replicaSocketMu.Lock()
	for nodeID, socket := range cn.replicaSockets {
		socket.Close()
		log.Printf("Closed connection to %s", nodeID)
	}
	cn.replicaSocketMu.Unlock()

	if cn.gossipMgr != nil {
		cn.gossipMgr.Close()
	}

	log.Printf("Cloud node %s shutdown complete", cn.nodeID)
}

// cleanupTombstones removes old tombstones
func (cn *CloudNode) cleanupTombstones() {
	cn.storage.mu.Lock()
	defer cn.storage.mu.Unlock()

	cleanedCount := 0
	cutoffTime := time.Now().UnixNano() - (24 * 60 * 60 * 1e9)

	for _, list := range cn.storage.lists {
		if list.Tombstones != nil {
			oldRemoves := make([]string, 0)
			for itemID, removeClock := range list.Tombstones.Removes {
				isOld := false
				for _, timestamp := range removeClock {
					if timestamp < cutoffTime {
						isOld = true
						break
					}
				}
				if isOld {
					oldRemoves = append(oldRemoves, itemID)
				}
			}

			for _, itemID := range oldRemoves {
				delete(list.Tombstones.Removes, itemID)
				cleanedCount++
			}
		}
	}

	if cleanedCount > 0 {
		log.Printf("Cleaned up %d old tombstones", cleanedCount)
	}
}

// syncNewNode does anti-entropy for a cloud node that just joined the cluster
func (cn *CloudNode) syncNewNode(nodeID string) {
	log.Printf("[FullSync] Starting sync to new node %s", nodeID)

	lists := cn.storage.GetAllLists()
	syncedCount := 0
	skippedCount := 0

	for _, list := range lists {
		// Get replicas AFTER the new node joined
		replicas, err := cn.hashRing.GetNodes(list.ID, ReplicationFactor)
		if err != nil {
			log.Printf("[FullSync] Error getting replicas for list %s: %v", list.ID, err)
			continue
		}

		// Check if the new node should store this list
		shouldStore := false
		for _, r := range replicas {
			if r == nodeID {
				shouldStore = true
				break
			}
		}

		if !shouldStore {
			skippedCount++
			continue
		}

		log.Printf("[FullSync] List %s -> syncing to new node %s (replicas: %v)", list.ID, nodeID, replicas)
		ok := cn.sendFullListToNode(nodeID, list)
		if ok {
			syncedCount++
			log.Printf("[FullSync] ✓ Successfully synced list %s to %s", list.ID, nodeID)
		} else {
			log.Printf("[FullSync] ✗ Failed to sync list %s to %s", list.ID, nodeID)
		}
	}

	log.Printf("[FullSync] Finished sync to new node %s: %d synced, %d skipped, %d total",
		nodeID, syncedCount, skippedCount, len(lists))
}

// syncAfterRejoin performs anti-entropy when this node rejoins the cluster
func (cn *CloudNode) syncAfterRejoin() {
	log.Printf("[Rejoin] Starting anti-entropy after rejoining cluster")

	// Get all alive nodes in the cluster
	clusterView := cn.gossipMgr.GetClusterView()
	aliveNodes := make([]string, 0)

	for nodeID, node := range clusterView {
		if nodeID != cn.nodeID && node.Status == StatusAlive && strings.HasPrefix(nodeID, "cloud") {
			aliveNodes = append(aliveNodes, nodeID)
		}
	}

	if len(aliveNodes) == 0 {
		log.Printf("[Rejoin] No other nodes in cluster, skipping anti-entropy")
		return
	}

	log.Printf("[Rejoin] Found %d alive nodes: %v", len(aliveNodes), aliveNodes)

	// Step 1: Get lists that we should own based on current hash ring
	// Pull these from other nodes
	listsToOwn := make(map[string]bool)

	// Check which lists we should be responsible for
	// We'll query other nodes for all their lists and filter
	for _, nodeID := range aliveNodes {
		lists := cn.requestAllListsFromNode(nodeID)

		for _, list := range lists {
			// Check if we should be a replica for this list
			replicas, err := cn.hashRing.GetNodes(list.ID, ReplicationFactor)
			if err != nil {
				continue
			}

			shouldOwn := false
			for _, r := range replicas {
				if r == cn.nodeID {
					shouldOwn = true
					break
				}
			}

			if shouldOwn {
				listsToOwn[list.ID] = true

				// Merge with our local version if we have it
				existingList, err := cn.storage.GetList(list.ID)
				if err == nil {
					// We have a local version - merge it
					merged := cn.storage.MergeLists(existingList, list)
					cn.storage.SaveList(merged)
					log.Printf("[Rejoin] Merged list %s with remote version from %s", list.ID, nodeID)
				} else {
					// We don't have it - save the remote version
					cn.storage.SaveList(list)
					log.Printf("[Rejoin] Received new list %s from %s", list.ID, nodeID)
				}
			}
		}
	}

	log.Printf("[Rejoin] Anti-entropy complete: synchronized %d lists", len(listsToOwn))

	// Step 2: Remove lists we shouldn't own anymore
	go func() {
		time.Sleep(2 * time.Second)
		cn.rebalanceData()
	}()
}

// requestAllListsFromNode requests all lists from a specific node
func (cn *CloudNode) requestAllListsFromNode(nodeID string) []*ShoppingList {
	node := cn.gossipMgr.GetClusterView()[nodeID]
	if node == nil || node.Status != StatusAlive {
		return nil
	}

	cn.replicaSocketMu.Lock()
	socket, exists := cn.replicaSockets[nodeID]
	if !exists {
		cn.replicaSocketMu.Unlock()
		log.Printf("[Rejoin] No connection to %s", nodeID)
		return nil
	}
	defer cn.replicaSocketMu.Unlock()

	// Request all lists using sync_pull with no ListID
	req := &CloudRequest{
		Type: "sync_pull",
	}

	data, err := json.Marshal(req)
	if err != nil {
		log.Printf("[Rejoin] Failed to marshal request for %s: %v", nodeID, err)
		return nil
	}

	if _, err := socket.Send(string(data), 0); err != nil {
		log.Printf("[Rejoin] Failed to send to %s: %v", nodeID, err)
		return nil
	}

	reply, err := socket.Recv(0)
	if err != nil {
		log.Printf("[Rejoin] Failed to receive from %s: %v", nodeID, err)
		return nil
	}

	var resp CloudResponse
	if err := json.Unmarshal([]byte(reply), &resp); err != nil {
		log.Printf("[Rejoin] Failed to unmarshal response from %s: %v", nodeID, err)
		return nil
	}

	if !resp.Success || resp.Data == nil {
		log.Printf("[Rejoin] Node %s returned no data", nodeID)
		return nil
	}

	// Parse the lists
	raw, err := json.Marshal(resp.Data)
	if err != nil {
		log.Printf("[Rejoin] Failed to remarshal lists from %s: %v", nodeID, err)
		return nil
	}

	var lists []*ShoppingList
	if err := json.Unmarshal(raw, &lists); err != nil {
		log.Printf("[Rejoin] Failed to decode lists from %s: %v", nodeID, err)
		return nil
	}

	// Ensure CRDT structures for all lists
	for _, list := range lists {
		cn.storage.ensureCRDTStructures(list)
	}

	log.Printf("[Rejoin] Retrieved %d lists from %s", len(lists), nodeID)
	return lists
}

// rebalanceData removes data that this node should no longer store after topology changes
func (cn *CloudNode) rebalanceData() {
	cn.storage.mu.Lock()
	defer cn.storage.mu.Unlock()

	removed := 0
	kept := 0

	for listID := range cn.storage.lists {
		// Get current replicas for this list
		replicas, err := cn.hashRing.GetNodes(listID, ReplicationFactor)
		if err != nil {
			log.Printf("[Rebalance] Error getting replicas for list %s: %v", listID, err)
			continue
		}

		// Check if this node should still store this list
		shouldStore := false
		for _, r := range replicas {
			if r == cn.nodeID {
				shouldStore = true
				break
			}
		}

		if !shouldStore {
			// This node is no longer responsible for this list
			log.Printf("[Rebalance] Removing list %s (no longer a replica, now on: %v)", listID, replicas)
			delete(cn.storage.lists, listID)

			// Optionally delete the file from disk
			filename := filepath.Join(cn.storage.dataDir, fmt.Sprintf("%s.json", listID))
			os.Remove(filename)

			removed++
		} else {
			// Still responsible - keep it
			kept++
			log.Printf("[Rebalance] Keeping list %s (still a replica: %v)", listID, replicas)
		}
	}

	if removed > 0 || kept > 0 {
		log.Printf("[Rebalance] Complete: kept %d lists, removed %d lists", kept, removed)
	}
}
