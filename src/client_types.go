package main

import (
	"sync"

	zmq "github.com/pebbe/zmq4"
)

type ClientNode struct {
	stateMu          sync.Mutex
	stopReceiving    chan struct{}
	receiveDone      chan struct{}
	ID               string
	storage          *LocalStorage
	reqSocket        *zmq.Socket // REQ socket for cloud communication
	subSocket        *zmq.Socket // SUB socket for receiving broadcasts
	cloudAddr        string
	cloudPubAddr     string
	cloudSyncEnabled bool
	vectorClock      VectorClock  // local vector clock
	pendingOps       []*Operation // batch pending operations (for manual cloud sync)
}

type CloudRequest struct {
	Type      string      `json:"type"`
	ListID    string      `json:"list_id,omitempty"`
	Operation *Operation  `json:"operation,omitempty"`
	Data      interface{} `json:"data,omitempty"`
}

type CloudResponse struct {
	Success bool        `json:"success"`
	Message string      `json:"message,omitempty"`
	Data    interface{} `json:"data,omitempty"`
}
