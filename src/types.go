package main

// ShoppingList represents a shopping list with CRDT properties
type ShoppingList struct {
	ID          string               `json:"id"`
	Name        string               `json:"name"`
	Items       map[string]*ListItem `json:"items"`
	VectorClock VectorClock          `json:"vector_clock"`
	Tombstones  *AWORSet             `json:"tombstones"` // tracks deleted items
}

// NewShoppingList creates a new shopping list with initialized CRDT structures
func NewShoppingList(id, name string, clock VectorClock) *ShoppingList {
	return &ShoppingList{
		ID:          id,
		Name:        name,
		Items:       make(map[string]*ListItem),
		VectorClock: clock.Copy(),
		Tombstones:  NewAWORSet(),
	}
}

// ListItem represents an item in a shopping list with CRDT properties
type ListItem struct {
	ID          string       `json:"id"`
	Name        *MVRegister  `json:"name"`        // Multi-value register for concurrent name updates
	Quantity    *PNCounter   `json:"quantity"`    // PN-Counter for increment/decrement operations
	Checked     *MVRegister  `json:"checked"`     // Multi-value register for checked status
	VectorClock VectorClock  `json:"vector_clock"`
}

// NewListItem creates a new list item with initialized CRDT structures
func NewListItem(id, name string, quantity int, nodeID string, clock VectorClock) *ListItem {
	item := &ListItem{
		ID:          id,
		Name:        NewMVRegister(),
		Quantity:    NewPNCounter(),
		Checked:     NewMVRegister(),
		VectorClock: clock.Copy(),
	}
	
	// Set initial values
	item.Name.Set(name, clock)
	if quantity > 0 {
		item.Quantity.Increment(nodeID, int64(quantity))
	}
	item.Checked.Set(false, clock)
	
	return item
}

// GetName returns the resolved name (picks first if conflicts exist)
func (item *ListItem) GetName() string {
	if item.Name == nil {
		return ""
	}
	value := item.Name.GetSingle()
	if value == nil {
		return ""
	}
	if str, ok := value.(string); ok {
		return str
	}
	return ""
}

// GetQuantity returns the current quantity value
func (item *ListItem) GetQuantity() int64 {
	if item.Quantity == nil {
		return 0
	}
	return item.Quantity.Value()
}

// GetChecked returns the resolved checked status
func (item *ListItem) GetChecked() bool {
	if item.Checked == nil {
		return false
	}
	value := item.Checked.GetSingle()
	if value == nil {
		return false
	}
	if b, ok := value.(bool); ok {
		return b
	}
	return false
}

// EnsureCRDTStructures initializes CRDT structures if they're nil
// (this is called after unmarshaling from JSON for backward compatibility)
func (item *ListItem) EnsureCRDTStructures() {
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

// EnsureCRDTStructures initializes CRDT structures if they're nil
// (this is called after unmarshaling from JSON for backward compatibility)
func (list *ShoppingList) EnsureCRDTStructures() {
	if list.VectorClock == nil {
		list.VectorClock = make(VectorClock)
	}
	if list.Tombstones == nil {
		list.Tombstones = NewAWORSet()
	}
	for _, item := range list.Items {
		item.EnsureCRDTStructures()
	}
}

// Operation represents a change to be synced between nodes
type Operation struct {
	// "create_list", "add_item", "remove_item", "check_item", "update_quantity", "resolve_conflict"
	Type        string      `json:"type"`
	ListID      string      `json:"list_id"`
	ItemID      string      `json:"item_id,omitempty"`
	Data        interface{} `json:"data"`
	Timestamp   int64       `json:"timestamp"`
	NodeID      string      `json:"node_id"`
	VectorClock VectorClock `json:"vector_clock"`
}
