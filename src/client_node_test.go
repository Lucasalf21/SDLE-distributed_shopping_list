package main

import "testing"

func TestClientIgnoresItemBroadcastForUnknownList(t *testing.T) {
	client, err := NewClientNode("local", t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	op := &Operation{
		Type:   "add_item",
		ListID: "remote-list",
		Data:   NewListItem("remote-item", "apples", 2, "remote", VectorClock{"remote": 1}),
	}
	if err := client.applyOperation(op); err != nil {
		t.Fatal(err)
	}
	if len(client.GetAllLists()) != 0 {
		t.Fatal("broadcast created an unsolicited local list")
	}
}
