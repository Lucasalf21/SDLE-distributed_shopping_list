package main

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
)

type LocalStorage struct {
	dataDir string
	lists   map[string]*ShoppingList
}

func NewLocalStorage(dataDir string) (*LocalStorage, error) {
	err := os.MkdirAll(dataDir, 0755)
	if err != nil {
		return nil, err
	}

	storage := &LocalStorage{
		dataDir: dataDir,
		lists:   make(map[string]*ShoppingList),
	}

	storage.loadAllLists()
	return storage, nil
}

func (s *LocalStorage) SaveList(list *ShoppingList) error {
	s.lists[list.ID] = list

	data, err := json.MarshalIndent(list, "", "  ")
	if err != nil {
		return err
	}

	filename := filepath.Join(s.dataDir, fmt.Sprintf("%s.json", list.ID))
	return os.WriteFile(filename, data, 0644)
}

func (s *LocalStorage) GetList(id string) (*ShoppingList, error) {
	if list, exists := s.lists[id]; exists {
		return list, nil
	}

	return nil, fmt.Errorf("list not found: %s", id)
}

func (s *LocalStorage) ResolveListID(idOrName, peerID string) (string, error) {
	// exact match
	if list, exists := s.lists[idOrName]; exists {
		return list.ID, nil
	}

	// match by name (only for lists owned by this peer)
	for _, list := range s.lists {
		if list.Name == idOrName {
			prefix := peerID + "-list-"
			if len(list.ID) > len(prefix) && list.ID[:len(prefix)] == prefix {
				return list.ID, nil
			}
		}
	}

	return "", fmt.Errorf("list not found: %s", idOrName)
}

func (s *LocalStorage) CheckDuplicateNames(name, peerID string) []string {
	var duplicates []string
	prefix := peerID + "-list-"
	for _, list := range s.lists {
		if list.Name == name {
			if len(list.ID) > len(prefix) && list.ID[:len(prefix)] == prefix {
				duplicates = append(duplicates, list.ID)
			}
		}
	}
	return duplicates
}

func (s *LocalStorage) GetAllLists() []*ShoppingList {
	lists := make([]*ShoppingList, 0, len(s.lists))
	for _, list := range s.lists {
		lists = append(lists, list)
	}
	return lists
}

func (s *LocalStorage) loadAllLists() error {
	files, err := os.ReadDir(s.dataDir)
	if err != nil {
		return err
	}

	for _, file := range files {
		if file.IsDir() || filepath.Ext(file.Name()) != ".json" {
			continue
		}

		data, err := os.ReadFile(filepath.Join(s.dataDir, file.Name()))
		if err != nil {
			continue
		}

		var list ShoppingList
		if err := json.Unmarshal(data, &list); err != nil {
			continue
		}

		s.ensureCRDTStructures(&list)
		
		s.lists[list.ID] = &list
	}

	return nil
}

// ensureCRDTStructures initializes CRDT structures if they're nil (for backward compatibility)
func (s *LocalStorage) ensureCRDTStructures(list *ShoppingList) {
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
func (s *LocalStorage) MergeLists(local, remote *ShoppingList) *ShoppingList {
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
			merged.Items[itemID] = s.mergeItems(localItem, remoteItem)
		} else if hasLocal {
			merged.Items[itemID] = localItem
		} else if hasRemote {
			merged.Items[itemID] = remoteItem
		}
	}
	
	return merged
}

// mergeItems merges two list items using CRDT merge semantics
func (s *LocalStorage) mergeItems(local, remote *ListItem) *ListItem {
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
