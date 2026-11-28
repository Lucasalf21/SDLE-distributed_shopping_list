package main

import (
	"encoding/json"
	"fmt"
	"log"
	"syscall"
	"time"

	zmq "github.com/pebbe/zmq4"
)

// NewClientNode creates a new client node with the given ID and data directory
func NewClientNode(nodeID, dataDir string) (*ClientNode, error) {
	storage, err := NewLocalStorage(dataDir)
	if err != nil {
		return nil, err
	}

	return &ClientNode{
		ID:               nodeID,
		storage:          storage,
		cloudAddr:        "tcp://localhost:5555",
		cloudPubAddr:     "tcp://localhost:5556",
		cloudSyncEnabled: true,
		vectorClock:      make(VectorClock),
		pendingOps:       make([]*Operation, 0),
	}, nil
}

// Start initializes the client node and connects to the proxy/cloud
func (node *ClientNode) Start() error {
	var err error

	// create REQ socket for cloud communication
	node.reqSocket, err = zmq.NewSocket(zmq.REQ)
	if err != nil {
		return fmt.Errorf("failed to create REQ socket: %v", err)
	}
	node.reqSocket.SetLinger(0) // prevent hanging on close

	err = node.reqSocket.Connect(node.cloudAddr)
	if err != nil {
		return fmt.Errorf("failed to connect to cloud at %s: %v", node.cloudAddr, err)
	}

	// create SUB socket for receiving broadcasts
	node.subSocket, err = zmq.NewSocket(zmq.SUB)
	if err != nil {
		return fmt.Errorf("failed to create SUB socket: %v", err)
	}
	node.subSocket.SetLinger(0) // prevent hanging on close

	err = node.subSocket.SetSubscribe("")
	if err != nil {
		return fmt.Errorf("failed to subscribe: %v", err)
	}

	err = node.subSocket.Connect(node.cloudPubAddr)
	if err != nil {
		return fmt.Errorf("failed to connect to cloud PUB at %s: %v", node.cloudPubAddr, err)
	}

	if err := node.subSocket.SetRcvtimeo(200 * time.Millisecond); err != nil {
		return fmt.Errorf("failed to set broadcast receive timeout: %w", err)
	}
	node.stopReceiving = make(chan struct{})
	node.receiveDone = make(chan struct{})
	go node.receiveOperations()

	log.Printf("Client node %s connected to cloud", node.ID)
	fmt.Printf("")

	return nil
}

// incrementClock increments the local vector clock and returns a copy
func (node *ClientNode) incrementClock() VectorClock {
	node.vectorClock.Increment(node.ID)
	return node.vectorClock.Copy()
}

// queueOperation handles operation queuing based on sync mode
func (node *ClientNode) queueOperation(op *Operation) error {
	if node.cloudSyncEnabled {
		// auto-sync: send immediately
		err := node.syncToCloud(op)
		if err != nil {
			log.Printf("Failed to sync operation to cloud: %v", err)
			return err
		}
		return nil
	}

	// manual sync: queue for batching
	node.pendingOps = append(node.pendingOps, op)
	return nil
}

// flushOperations sends all pending operations to the cloud
func (node *ClientNode) flushOperations() {
	if len(node.pendingOps) == 0 {
		return
	}

	// send operations in batch
	for _, op := range node.pendingOps {
		err := node.syncToCloud(op)
		if err != nil {
			log.Printf("Failed to sync operation %s: %v", op.Type, err)
		}
	}

	// clear pending operations
	node.pendingOps = node.pendingOps[:0]
}

// CreateList creates a new shopping list with the given name
func (node *ClientNode) CreateList(name string) (*ShoppingList, error) {
	clock := node.incrementClock()

	list := NewShoppingList(
		fmt.Sprintf("%s-list-%d", node.ID, time.Now().UnixNano()),
		name,
		clock,
	)

	// sync to cloud FIRST if enabled (before saving locally)
	op := &Operation{
		Type:        "create_list",
		ListID:      list.ID,
		Data:        list,
		Timestamp:   time.Now().UnixNano(),
		NodeID:      node.ID,
		VectorClock: clock,
	}

	err := node.queueOperation(op)
	if err != nil {
		return nil, fmt.Errorf("failed to sync list to cloud: %v", err)
	}

	// Only save locally if cloud sync succeeded (or is disabled)
	err = node.storage.SaveList(list)
	if err != nil {
		return nil, err
	}

	return list, nil
}

// AddItem adds a new item to the specified shopping list
func (node *ClientNode) AddItem(listID, itemName string, quantity int) error {
	resolvedID, err := node.storage.ResolveListID(listID, node.ID)
	if err != nil {
		return err
	}

	list, err := node.storage.GetList(resolvedID)
	if err != nil {
		return err
	}

	clock := node.incrementClock()

	item := NewListItem(
		fmt.Sprintf("%s-item-%d", node.ID, time.Now().UnixNano()),
		itemName,
		quantity,
		node.ID,
		clock,
	)

	// Sync to cloud FIRST if enabled
	op := &Operation{
		Type:        "add_item",
		ListID:      list.ID,
		ItemID:      item.ID,
		Data:        item,
		Timestamp:   time.Now().UnixNano(),
		NodeID:      node.ID,
		VectorClock: clock,
	}

	err = node.queueOperation(op)
	if err != nil {
		return fmt.Errorf("failed to sync item to cloud: %v", err)
	}

	// Only update locally if cloud sync succeeded (or is disabled)
	list.Items[item.ID] = item
	list.VectorClock = list.VectorClock.Merge(clock)

	err = node.storage.SaveList(list)
	if err != nil {
		return err
	}

	return nil
}

// RemoveItem removes an item from the specified shopping list
func (node *ClientNode) RemoveItem(listID, itemID string) error {
	resolvedID, err := node.storage.ResolveListID(listID, node.ID)
	if err != nil {
		return err
	}

	list, err := node.storage.GetList(resolvedID)
	if err != nil {
		return err
	}

	clock := node.incrementClock()

	// sync to cloud FIRST if enabled
	op := &Operation{
		Type:        "remove_item",
		ListID:      list.ID,
		ItemID:      itemID,
		Timestamp:   time.Now().UnixNano(),
		NodeID:      node.ID,
		VectorClock: clock,
	}

	err = node.queueOperation(op)
	if err != nil {
		return fmt.Errorf("failed to sync removal to cloud: %v", err)
	}

	// Only update locally if cloud sync succeeded (or is disabled)
	list.Tombstones.Add(itemID, clock)
	delete(list.Items, itemID)
	list.VectorClock = list.VectorClock.Merge(clock)

	err = node.storage.SaveList(list)
	if err != nil {
		return err
	}

	return nil
}

// CheckItem toggles the checked status of an item in the list
func (node *ClientNode) CheckItem(listID, itemID string) error {
	resolvedID, err := node.storage.ResolveListID(listID, node.ID)
	if err != nil {
		return err
	}

	list, err := node.storage.GetList(resolvedID)
	if err != nil {
		return err
	}

	item, exists := list.Items[itemID]
	if !exists {
		return fmt.Errorf("item not found: %s", itemID)
	}

	clock := node.incrementClock()

	// toggle checked status using MVRegister
	currentChecked := item.GetChecked()

	// sync to cloud FIRST if enabled
	op := &Operation{
		Type:        "check_item",
		ListID:      list.ID,
		ItemID:      itemID,
		Data:        !currentChecked,
		Timestamp:   time.Now().UnixNano(),
		NodeID:      node.ID,
		VectorClock: clock,
	}

	err = node.queueOperation(op)
	if err != nil {
		return fmt.Errorf("failed to sync check status to cloud: %v", err)
	}

	// Only update locally if cloud sync succeeded (or is disabled)
	item.Checked.Set(!currentChecked, clock)
	item.VectorClock = item.VectorClock.Merge(clock)
	list.VectorClock = list.VectorClock.Merge(clock)

	err = node.storage.SaveList(list)
	if err != nil {
		return err
	}

	return nil
}

// UpdateItemQuantity updates the quantity of an item by the given delta
func (node *ClientNode) UpdateItemQuantity(listID, itemID string, delta int) error {
	resolvedID, err := node.storage.ResolveListID(listID, node.ID)
	if err != nil {
		return err
	}

	list, err := node.storage.GetList(resolvedID)
	if err != nil {
		return err
	}

	item, exists := list.Items[itemID]
	if !exists {
		return fmt.Errorf("item not found: %s", itemID)
	}

	clock := node.incrementClock()

	// sync to cloud FIRST if enabled
	op := &Operation{
		Type:        "update_quantity",
		ListID:      list.ID,
		ItemID:      itemID,
		Data:        delta,
		Timestamp:   time.Now().UnixNano(),
		NodeID:      node.ID,
		VectorClock: clock,
	}

	err = node.queueOperation(op)
	if err != nil {
		return fmt.Errorf("failed to sync quantity update to cloud: %v", err)
	}

	// Only update locally if cloud sync succeeded (or is disabled)
	if delta > 0 {
		item.Quantity.Increment(node.ID, int64(delta))
	} else if delta < 0 {
		item.Quantity.Decrement(node.ID, int64(-delta))
	}
	item.VectorClock = item.VectorClock.Merge(clock)
	list.VectorClock = list.VectorClock.Merge(clock)

	err = node.storage.SaveList(list)
	if err != nil {
		return err
	}

	return nil
}

// GetList retrieves a shopping list by ID or name
func (node *ClientNode) GetList(idOrName string) (*ShoppingList, error) {
	resolvedID, err := node.storage.ResolveListID(idOrName, node.ID)
	if err == nil {
		return node.storage.GetList(resolvedID)
	}

	// if not found locally and looks like a full list ID, try to pull from cloud
	if node.isFullListID(idOrName) {
		cloudList, err := node.pullListFromCloud(idOrName)
		if err == nil {
			// merge with local if we have a stale version
			if localList, localErr := node.storage.GetList(idOrName); localErr == nil {
				cloudList = node.storage.MergeLists(localList, cloudList)
			}
			// Save merged version locally
			node.storage.SaveList(cloudList)
			return cloudList, nil
		}
	}

	return nil, err
}

// isFullListID checks if the given string looks like a full list ID
func (node *ClientNode) isFullListID(id string) bool {
	// check if it looks like a full list ID: <nodeID>-list-<timestamp>
	parts := len(id) > 0
	hasListPrefix := false
	hyphenCount := 0

	for _, ch := range id {
		if ch == '-' {
			hyphenCount++
		}
	}

	hasListPrefix = hyphenCount >= 2 && len(id) > 10

	return parts && hasListPrefix
}

// GetAllLists returns all shopping lists owned by this client
func (node *ClientNode) GetAllLists() []*ShoppingList {
	return node.storage.GetAllLists()
}

// CheckForDuplicateNames checks if multiple lists have the same name
func (node *ClientNode) CheckForDuplicateNames(idOrName string) string {
	if _, exists := node.storage.lists[idOrName]; exists {
		return ""
	}

	duplicates := node.storage.CheckDuplicateNames(idOrName, node.ID)
	if len(duplicates) >= 2 {
		return fmt.Sprintf("Multiple lists found with name '%s'. Using ID: %s. Others: %v",
			idOrName, duplicates[0], duplicates[1:])
	}

	return ""
}

// ToggleCloudSync toggles between auto-sync and manual-sync modes
func (node *ClientNode) ToggleCloudSync() {
	node.cloudSyncEnabled = !node.cloudSyncEnabled
	status := "disabled"
	if node.cloudSyncEnabled {
		status = "enabled"
		// When enabling auto-sync, perform a full sync first
		fmt.Println("Performing initial sync...")

		localLists := node.storage.GetAllLists()
		if len(localLists) > 0 {
			for _, localList := range localLists {
				cloudList, err := node.pullListFromCloud(localList.ID)
				if err != nil {
					fmt.Printf("Warning: Failed to pull list %s: %v\n", localList.ID, err)
					continue
				}

				merged := node.storage.MergeLists(localList, cloudList)
				node.storage.SaveList(merged)
				node.vectorClock = node.vectorClock.Merge(cloudList.VectorClock)
			}
		}

		// Flush any pending operations
		if len(node.pendingOps) > 0 {
			node.flushOperations()
		}
	}
	fmt.Printf("Cloud sync %s\n", status)
}

// ManualCloudSync flushes all pending operations to the cloud
func (node *ClientNode) ManualCloudSync() error {
	if node.cloudSyncEnabled {
		fmt.Println("Cloud sync is already enabled (auto-sync active)")
		return nil
	}

	fmt.Println("Starting manual cloud sync...")

	// Step 1: Pull updates for all local lists from cloud
	localLists := node.storage.GetAllLists()

	if len(localLists) > 0 {
		fmt.Printf("Pulling updates for %d list(s) from cloud...\n", len(localLists))
		mergeCount := 0
		pullErrors := 0

		for _, localList := range localLists {
			cloudList, err := node.pullListFromCloud(localList.ID)
			if err != nil {
				fmt.Printf("  Warning: Failed to pull list %s: %v\n", localList.ID, err)
				pullErrors++
				continue
			}

			// Merge cloud version with local version
			merged := node.storage.MergeLists(localList, cloudList)
			node.storage.SaveList(merged)

			// Update our vector clock
			node.vectorClock = node.vectorClock.Merge(cloudList.VectorClock)
			mergeCount++
		}

		if mergeCount > 0 {
			fmt.Printf("Successfully merged %d list(s) from cloud\n", mergeCount)
		}
		if pullErrors > 0 {
			fmt.Printf("Failed to pull %d list(s) (may not exist in cloud yet)\n", pullErrors)
		}
	} else {
		fmt.Println("No local lists to sync")
	}

	// Step 2: Push any pending local operations
	if len(node.pendingOps) == 0 {
		fmt.Println("No pending local operations to push")
		fmt.Println("Sync complete")
		return nil
	}

	fmt.Printf("Pushing %d pending operation(s) to cloud...\n", len(node.pendingOps))
	node.flushOperations()

	fmt.Println("Sync complete")
	return nil
}

// pullAllListsFromCloud retrieves all lists from the cloud
func (node *ClientNode) pullAllListsFromCloud() ([]*ShoppingList, error) {
	req := &CloudRequest{
		Type: "sync_pull",
	}

	reqData, err := json.Marshal(req)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal request: %v", err)
	}

	_, err = node.reqSocket.Send(string(reqData), 0)
	if err != nil {
		return nil, fmt.Errorf("failed to send request: %v", err)
	}

	respMsg, err := node.reqSocket.Recv(0)
	if err != nil {
		return nil, fmt.Errorf("failed to receive response: %v", err)
	}

	var resp CloudResponse
	err = json.Unmarshal([]byte(respMsg), &resp)
	if err != nil {
		return nil, fmt.Errorf("failed to unmarshal response: %v", err)
	}

	if !resp.Success {
		return nil, fmt.Errorf("failed to pull lists from cloud: %s", resp.Message)
	}

	// Convert response data to list of ShoppingLists
	listData, err := json.Marshal(resp.Data)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal list data: %v", err)
	}

	var lists []*ShoppingList
	err = json.Unmarshal(listData, &lists)
	if err != nil {
		return nil, fmt.Errorf("failed to unmarshal lists: %v", err)
	}

	return lists, nil
}

// syncToCloud sends an operation to the cloud via proxy
func (node *ClientNode) syncToCloud(op *Operation) error {
	req := &CloudRequest{
		Type:      "sync_push",
		Operation: op,
	}

	reqData, err := json.Marshal(req)
	if err != nil {
		return fmt.Errorf("failed to marshal request: %v", err)
	}

	_, err = node.reqSocket.Send(string(reqData), 0)
	if err != nil {
		return fmt.Errorf("failed to send request: %v", err)
	}

	respMsg, err := node.reqSocket.Recv(0)
	if err != nil {
		return fmt.Errorf("failed to receive response: %v", err)
	}

	var resp CloudResponse
	err = json.Unmarshal([]byte(respMsg), &resp)
	if err != nil {
		return fmt.Errorf("failed to unmarshal response: %v", err)
	}

	if !resp.Success {
		return fmt.Errorf("cloud sync failed: %s", resp.Message)
	}

	return nil
}

// pullListFromCloud retrieves a list from the cloud if not found locally
func (node *ClientNode) pullListFromCloud(listID string) (*ShoppingList, error) {
	req := &CloudRequest{
		Type:   "get_list",
		ListID: listID,
	}

	reqData, err := json.Marshal(req)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal request: %v", err)
	}

	_, err = node.reqSocket.Send(string(reqData), 0)
	if err != nil {
		return nil, fmt.Errorf("failed to send request: %v", err)
	}

	respMsg, err := node.reqSocket.Recv(0)
	if err != nil {
		return nil, fmt.Errorf("failed to receive response: %v", err)
	}

	var resp CloudResponse
	err = json.Unmarshal([]byte(respMsg), &resp)
	if err != nil {
		return nil, fmt.Errorf("failed to unmarshal response: %v", err)
	}

	if !resp.Success {
		return nil, fmt.Errorf("failed to get list from cloud: %s", resp.Message)
	}

	// convert response data to ShoppingList
	listData, err := json.Marshal(resp.Data)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal list data: %v", err)
	}

	var list ShoppingList
	err = json.Unmarshal(listData, &list)
	if err != nil {
		return nil, fmt.Errorf("failed to unmarshal list: %v", err)
	}

	return &list, nil
}

// receiveOperations listens for operations broadcast from the cloud via proxy
func (node *ClientNode) receiveOperations() {
	defer close(node.receiveDone)
	defer node.subSocket.Close()
	for {
		select {
		case <-node.stopReceiving:
			return
		default:
		}

		msg, err := node.subSocket.Recv(0)
		if err != nil {
			if zmq.AsErrno(err) == zmq.Errno(syscall.EAGAIN) {
				continue
			}
			log.Printf("Receive error: %v", err)
			return
		}
		var op Operation
		if err := json.Unmarshal([]byte(msg), &op); err != nil {
			log.Printf("Failed to unmarshal operation: %v", err)
			continue
		}
		if op.NodeID == node.ID {
			continue
		}

		node.stateMu.Lock()
		if node.cloudSyncEnabled {
			node.vectorClock = node.vectorClock.Merge(op.VectorClock)
			if err := node.applyOperation(&op); err != nil {
				log.Printf("Failed to apply operation: %v", err)
			}
		}
		node.stateMu.Unlock()
	}
}

// applyOperation applies an incoming operation from the cloud
func (node *ClientNode) applyOperation(op *Operation) error {
	switch op.Type {
	case "create_list":

		//Other active nodes should not instantly recieve access to a list when it is created
		//Leaving this here because we keep running into this issue every time we rewrite this code.
		existingList, err := node.storage.GetList(op.ListID)
		if err == nil {
			// If we already have this list, merge it
			listData, _ := json.Marshal(op.Data)
			var incomingList ShoppingList
			if err := json.Unmarshal(listData, &incomingList); err != nil {
				return err
			}
			merged := node.storage.MergeLists(existingList, &incomingList)
			return node.storage.SaveList(merged)
		}

		return nil

	case "add_item":
		list, err := node.storage.GetList(op.ListID)
		if err != nil {
			return nil // Ignore changes to lists this client has not opened.
		}

		itemData, _ := json.Marshal(op.Data)
		var item ListItem
		err = json.Unmarshal(itemData, &item)
		if err != nil {
			return err
		}

		// check if item already exists and merge if so
		if existingItem, exists := list.Items[item.ID]; exists {
			merged := node.storage.mergeItems(existingItem, &item)
			list.Items[item.ID] = merged
		} else {
			list.Items[item.ID] = &item
		}

		list.VectorClock = list.VectorClock.Merge(op.VectorClock)
		return node.storage.SaveList(list)

	case "remove_item":
		list, err := node.storage.GetList(op.ListID)
		if err != nil {
			return nil // silently ignore if we don't have the list
		}

		// add to tombstones
		list.Tombstones.Add(op.ItemID, op.VectorClock)
		delete(list.Items, op.ItemID)
		list.VectorClock = list.VectorClock.Merge(op.VectorClock)
		return node.storage.SaveList(list)

	case "check_item":
		list, err := node.storage.GetList(op.ListID)
		if err != nil {
			return nil // silently ignore if list not found
		}

		item, exists := list.Items[op.ItemID]
		if !exists {
			return fmt.Errorf("item not found")
		}

		// extract checked value
		var checked bool
		if b, ok := op.Data.(bool); ok {
			checked = b
		} else {
			dataBytes, err := json.Marshal(op.Data)
			if err == nil {
				if err = json.Unmarshal(dataBytes, &checked); err != nil {
					return err
				}
			}
		}

		item.Checked.Set(checked, op.VectorClock)
		item.VectorClock = item.VectorClock.Merge(op.VectorClock)
		list.VectorClock = list.VectorClock.Merge(op.VectorClock)
		return node.storage.SaveList(list)

	case "update_quantity":
		list, err := node.storage.GetList(op.ListID)
		if err != nil {
			return nil // silently ignore if list not found
		}

		item, exists := list.Items[op.ItemID]
		if !exists {
			return fmt.Errorf("item not found")
		}

		// extract delta value
		var delta int
		switch v := op.Data.(type) {
		case int:
			delta = v
		case float64:
			delta = int(v)
		default:
			dataBytes, err := json.Marshal(op.Data)
			if err == nil {
				if err = json.Unmarshal(dataBytes, &delta); err != nil {
					return err
				}
			}
		}

		if delta > 0 {
			item.Quantity.Increment(op.NodeID, int64(delta))
		} else if delta < 0 {
			item.Quantity.Decrement(op.NodeID, int64(-delta))
		}

		item.VectorClock = item.VectorClock.Merge(op.VectorClock)
		list.VectorClock = list.VectorClock.Merge(op.VectorClock)
		return node.storage.SaveList(list)

	case "resolve_conflict":
		list, err := node.storage.GetList(op.ListID)
		if err != nil {
			return nil // silently ignore if list not found
		}

		item, exists := list.Items[op.ItemID]
		if !exists {
			return fmt.Errorf("item not found")
		}

		// extract resolution value
		var resolution string
		switch v := op.Data.(type) {
		case string:
			resolution = v
		default:
			dataBytes, err := json.Marshal(op.Data)
			if err == nil {
				if err = json.Unmarshal(dataBytes, &resolution); err != nil {
					return err
				}
			}
		}

		// apply conflict resolution by setting definitive value
		if item.Name != nil {
			item.Name.Set(resolution, op.VectorClock)
		}

		item.VectorClock = item.VectorClock.Merge(op.VectorClock)
		list.VectorClock = list.VectorClock.Merge(op.VectorClock)
		return node.storage.SaveList(list)
	}

	return nil
}

// CheckForConflicts scans all lists for CRDT conflicts
func (node *ClientNode) CheckForConflicts() {
	fmt.Println("Checking for CRDT conflicts...")

	lists := node.storage.GetAllLists()
	conflictCount := 0

	for _, list := range lists {
		fmt.Printf("List: %s (%s)\n", list.Name, list.ID)

		for itemID, item := range list.Items {
			// check for name conflicts (multiple values in MVRegister)
			if item.Name != nil {
				values := item.Name.Get()
				if len(values) > 1 {
					fmt.Printf("  Item %s has conflicting names: %v\n", itemID, values)
					conflictCount++
				}
			}

			// check for checked status conflicts
			if item.Checked != nil {
				values := item.Checked.Get()
				if len(values) > 1 {
					fmt.Printf("  Item %s has conflicting checked status: %v\n", itemID, values)
					conflictCount++
				}
			}
		}
	}

	if conflictCount == 0 {
		fmt.Println("No conflicts found.")
	} else {
		fmt.Printf("Found %d conflict(s). Use 'resolve <list-id> <item-id> <value>' to resolve.\n", conflictCount)
	}
}

// ResolveConflict manually resolves a CRDT conflict with a definitive value
func (node *ClientNode) ResolveConflict(listID, itemID, resolution string) error {
	resolvedID, err := node.storage.ResolveListID(listID, node.ID)
	if err != nil {
		return err
	}

	list, err := node.storage.GetList(resolvedID)
	if err != nil {
		return err
	}

	item, exists := list.Items[itemID]
	if !exists {
		return fmt.Errorf("item not found: %s", itemID)
	}

	clock := node.incrementClock()

	// for now, just resolve name conflicts by setting a definitive value
	if item.Name != nil && len(item.Name.Get()) > 1 {
		// sync conflict resolution to cloud FIRST
		op := &Operation{
			Type:        "resolve_conflict",
			ListID:      list.ID,
			ItemID:      itemID,
			Data:        resolution,
			Timestamp:   time.Now().UnixNano(),
			NodeID:      node.ID,
			VectorClock: clock,
		}

		err := node.queueOperation(op)
		if err != nil {
			return fmt.Errorf("failed to sync conflict resolution to cloud: %v", err)
		}

		// Only update locally if cloud sync succeeded (or is disabled)
		if err := item.Name.Set(resolution, clock); err != nil {
			return fmt.Errorf("failed to resolve name conflict: %v", err)
		}
		fmt.Printf("Resolved name conflict for item %s to: %s\n", itemID, resolution)
	} else {
		return fmt.Errorf("no resolvable conflict found for item %s", itemID)
	}

	item.VectorClock = item.VectorClock.Merge(clock)
	list.VectorClock = list.VectorClock.Merge(clock)

	err = node.storage.SaveList(list)
	if err != nil {
		return err
	}

	return nil
}

// Close shuts down the client node and cleans up resources
func (node *ClientNode) Close() {
	log.Printf("Shutting down client node %s...", node.ID)

	if node.reqSocket != nil {
		node.reqSocket.SetLinger(0)
		node.reqSocket.Close()
	}
	if node.stopReceiving != nil {
		close(node.stopReceiving)
		<-node.receiveDone
	} else if node.subSocket != nil {
		node.subSocket.Close()
	}

	log.Printf("Client node %s shutdown complete", node.ID)
}
