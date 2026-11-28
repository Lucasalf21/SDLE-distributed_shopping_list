package main

import (
	"bufio"
	"fmt"
	"log"
	"os"
	"strconv"
	"strings"
)

// display_main_text shows the main user interface with available commands
func display_main_text(nodeID string, cloudSyncEnabled bool) {
	syncStatus := "enabled"
	if !cloudSyncEnabled {
		syncStatus = "disabled"
	}

	fmt.Printf("Welcome to the SDLE Shopping List Service")
	fmt.Println()
	fmt.Printf("\n=== SDLE Shopping List Service (CRDT-enabled + Dynamo) ===\n")
	fmt.Printf("Your node ID: %s\n", nodeID)
	fmt.Printf("Cloud sync: %s\n", syncStatus)
	fmt.Println("\nCommands:")
	fmt.Println("  create <list-name>          - Create a new shopping list")
	fmt.Println("  add <list-id> <item> <qty>  - Add item to list")
	fmt.Println("  remove <list-id> <item-id>  - Remove item from list")
	fmt.Println("  check <list-id> <item-id>   - Toggle item checked status")
	fmt.Println("  qty <list-id> <item-id> <+/-delta> - Update item quantity")
	fmt.Println("  list                        - Show all lists")
	fmt.Println("  show <list-id>              - Show list details")
	fmt.Println("  toggle-sync                 - Toggle cloud sync on/off")
	fmt.Println("  sync                        - Manually sync to cloud (when auto-sync is off)")
	fmt.Println("  conflicts                   - Check for CRDT conflicts")
	fmt.Println("  resolve <list-id> <item-id> <value> - Resolve CRDT conflicts")
	fmt.Println("  help                        - Shows this screen again")
	fmt.Println("  quit                        - Exit")
	fmt.Println()
	fmt.Println("  Note: In operations where you use <list-id>, you can use")
	fmt.Println("  <list-name> if the list belongs to you")
	fmt.Println()
}

// runClient starts a client node with the given ID
func runClient(nodeID string) {
	dataDir := fmt.Sprintf("./data/%s", nodeID)

	node, err := NewClientNode(nodeID, dataDir)
	if err != nil {
		log.Fatal("Failed to create node:", err)
	}
	defer node.Close()

	err = node.Start()
	if err != nil {
		log.Fatal("Failed to start node:", err)
	}

	display_main_text(nodeID, node.cloudSyncEnabled)

	scanner := bufio.NewScanner(os.Stdin)
	for {
		fmt.Print("> ")
		if !scanner.Scan() {
			break
		}

		line := strings.TrimSpace(scanner.Text())
		if line == "" {
			continue
		}

		if !runClientCommand(node, line) {
			return
		}
	}
}

func runClientCommand(node *ClientNode, line string) bool {
	node.stateMu.Lock()
	defer node.stateMu.Unlock()

	parts := strings.Fields(line)
	command := parts[0]

	switch command {
	case "create":
		if len(parts) < 2 {
			fmt.Println("Usage: create <list-name>")
			return true
		}
		name := strings.Join(parts[1:], " ")
		list, err := node.CreateList(name)
		if err != nil {
			fmt.Printf("Error: %v\n", err)
		} else {
			fmt.Printf("Created: %s (ID: %s)\n", list.Name, list.ID)
		}

	case "add":
		if len(parts) < 4 {
			fmt.Println("Usage: add <list-id> <item-name> <quantity>")
			return true
		}

		listID := parts[1]
		itemName := parts[2]
		qty, err := strconv.Atoi(parts[3])

		if err != nil {
			fmt.Printf("Invalid quantity: %s\n", parts[3])
			return true
		}

		err = node.AddItem(listID, itemName, qty)
		if err != nil {
			fmt.Printf("Error: %v\n", err)
		} else {
			fmt.Printf("Added: %s (qty: %d)\n", itemName, qty)
		}

	case "remove":
		if len(parts) < 3 {
			fmt.Println("Usage: remove <list-id> <item-id>")
			return true
		}

		err := node.RemoveItem(parts[1], parts[2])

		if err != nil {
			fmt.Printf("Error: %v\n", err)
		} else {
			fmt.Println("Removed")
		}

	case "check":
		if len(parts) < 3 {
			fmt.Println("Usage: check <list-id> <item-id>")
			return true
		}

		listID := parts[1]
		warning := node.CheckForDuplicateNames(listID)
		if warning != "" {
			fmt.Printf("  Warning: %s\n", warning)
		}

		err := node.CheckItem(listID, parts[2])

		if err != nil {
			fmt.Printf("Error: %v\n", err)
		} else {
			fmt.Println("Toggled")
		}

	case "qty":
		if len(parts) < 4 {
			fmt.Println("Usage: qty <list-id> <item-id> <+/-delta>")
			return true
		}

		listID := parts[1]
		itemID := parts[2]
		delta, err := strconv.Atoi(parts[3])

		if err != nil {
			fmt.Printf("Invalid delta: %s\n", parts[3])
			return true
		}

		err = node.UpdateItemQuantity(listID, itemID, delta)
		if err != nil {
			fmt.Printf("Error: %v\n", err)
		} else {
			if delta > 0 {
				fmt.Printf("Increased quantity by %d\n", delta)
			} else {
				fmt.Printf("Decreased quantity by %d\n", -delta)
			}
		}

	case "list":
		lists := node.GetAllLists()

		if len(lists) == 0 {
			fmt.Println("No lists found")
		} else {
			fmt.Println("\nYour Shopping Lists:")
			for _, list := range lists {
				fmt.Printf("  - %s (ID: %s, %d items)\n", list.Name, list.ID, len(list.Items))
			}
		}

	case "show":
		if len(parts) < 2 {
			fmt.Println("Usage: show <list-id>")
			return true
		}

		listID := parts[1]
		warning := node.CheckForDuplicateNames(listID)
		if warning != "" {
			fmt.Printf("  Warning: %s\n", warning)
		}

		list, err := node.GetList(listID)
		if err != nil {
			fmt.Printf("Error: %v\n", err)
			return true
		}
		fmt.Printf("\nList: %s (ID: %s)\n", list.Name, list.ID)
		fmt.Printf("Items (%d):\n", len(list.Items))
		if len(list.Items) == 0 {
			fmt.Println("  (empty)")
		} else {
			for _, item := range list.Items {
				check := " "
				if item.GetChecked() {
					check = "✓"
				}
				fmt.Printf("  [%s] %s - qty: %d (ID: %s)\n",
					check, item.GetName(), item.GetQuantity(), item.ID)
			}
		}

	case "toggle-sync":
		node.ToggleCloudSync()

	case "sync":
		err := node.ManualCloudSync()
		if err != nil {
			fmt.Printf("Error: %v\n", err)
		}

	case "conflicts":
		node.CheckForConflicts()

	case "resolve":
		if len(parts) < 4 {
			fmt.Println("Usage: resolve <list-id> <item-id> <value>")
			return true
		}
		listID := parts[1]
		itemID := parts[2]
		value := strings.Join(parts[3:], " ")
		err := node.ResolveConflict(listID, itemID, value)
		if err != nil {
			fmt.Printf("Error: %v\n", err)
		}

	case "help":
		display_main_text(node.ID, node.cloudSyncEnabled)

	case "quit", "q", "exit":
		fmt.Println("Closing...")
		return false

	default:
		fmt.Printf("Unknown command: %s\n", command)
	}
	return true
}

// runCloud starts a cloud node with the given ID
func runCloud(nodeID string, host string, seedGossipAddr string) {
	// Mesmas portas para todos os cloud nodes
	port := 6555
	pubPort := 6556
	gossipPort := 7555

	cloudNode, err := NewCloudNode(nodeID, host, port, pubPort, gossipPort)
	if err != nil {
		log.Fatal("Failed to create cloud node:", err)
	}
	defer cloudNode.Close()

	err = cloudNode.Start(seedGossipAddr)
	if err != nil {
		log.Fatal("Failed to start cloud node:", err)
	}

	log.Printf("Cloud node %s running in Dynamo cluster mode", nodeID)
	log.Printf("Press Ctrl+C to stop.")

	// Keep the server running
	select {}
}

// runProxy starts a proxy node, optionally joining a cluster via seed address
func runProxy(seedAddr string) {
	// fixed ports for proxy
	clientRepPort := 5555
	clientPubPort := 5556

	// if seedAddr is just a port number, prepend tcp://localhost:
	if seedAddr != "" {
		if _, err := strconv.Atoi(seedAddr); err == nil {
			seedAddr = fmt.Sprintf("tcp://localhost:%s", seedAddr)
		} else if !strings.Contains(seedAddr, "://") {
			seedAddr = fmt.Sprintf("tcp://%s", seedAddr)
		}
	} else {
		// default cloud address
		seedAddr = "tcp://localhost:6555"
	}

	proxyNode, err := NewProxyNode("proxy1", clientRepPort, clientPubPort)
	if err != nil {
		log.Fatal("Failed to create proxy node:", err)
	}
	defer proxyNode.Close()

	err = proxyNode.Start(seedAddr)
	if err != nil {
		log.Fatal("Failed to start proxy node:", err)
	}

	log.Printf("Proxy node running. Press Ctrl+C to stop.")

	// keep the proxy running
	select {}
}

// printUsage displays command-line usage information
func printUsage() {
	fmt.Println("SDLE Shopping List Service (CRDT-enabled + Amazon Dynamo)")
	fmt.Println()
	fmt.Println("Usage:")
	fmt.Println("  go run . client <node-id>                     - Run as client")
	fmt.Println("  go run . proxy [cloud-addr]                   - Run as proxy")
	fmt.Println("  go run . cloud <cloud-id> [host] [seed-gossip-addr]  - Run as cloud node")
	fmt.Println()
	fmt.Println("Examples:")
	fmt.Println("  # Start first cloud node (seed) on 127.0.0.1")
	fmt.Println("  go run . cloud cloud1 127.0.0.1")
	fmt.Println()
	fmt.Println("  # Start additional cloud nodes (same ports, different IPs)")
	fmt.Println("  go run . cloud cloud2 127.0.0.2 tcp://127.0.0.1:7555")
	fmt.Println("  go run . cloud cloud3 127.0.0.3 tcp://127.0.0.1:7555")
	fmt.Println()
	fmt.Println("  # Or join via multiple seeds (tries each until one works):")
	fmt.Println("  go run . cloud cloud4 127.0.0.4 tcp://127.0.0.1:7555,tcp://127.0.0.2:7555")
	fmt.Println()
	fmt.Println("Port assignments (all cloud nodes):")
	fmt.Println("  Proxy:     5555 (REP), 5556 (PUB)")
	fmt.Println("  Clouds:    6555 (REP), 6556 (PUB), 7555 (Gossip)")
	fmt.Println("  # Start proxy (connects to any cloud node)")
	fmt.Println("  go run . proxy tcp://localhost:6555")
	fmt.Println()
	fmt.Println("  # Start clients")
	fmt.Println("  go run . client node1")
	fmt.Println("  go run . client node2")
	fmt.Println()
	fmt.Println("Dynamo Configuration:")
	fmt.Println("  Replication Factor (N): 3")
	fmt.Println("  Write Quorum (W):       2")
	fmt.Println("  Read Quorum (R):        2")
	fmt.Println("  Virtual Nodes:          150 per node")
}

// main is the entry point for the SDLE shopping list application
func main() {
	if len(os.Args) < 2 {
		printUsage()
		os.Exit(1)
	}

	mode := os.Args[1]

	switch mode {
	case "client":
		if len(os.Args) < 3 {
			fmt.Println("Error: client mode requires a node ID")
			fmt.Println("Usage: go run . client <node-id>")
			os.Exit(1)
		}
		nodeID := os.Args[2]
		runClient(nodeID)

	case "proxy":
		seedAddr := ""
		if len(os.Args) >= 3 {
			seedAddr = os.Args[2]
		}
		runProxy(seedAddr)

	case "cloud":
		if len(os.Args) < 3 {
			fmt.Println("Error: cloud mode requires a cloud ID")
			fmt.Println("Usage: go run . cloud <cloud-id> [host] [seed-gossip-addr]")
			os.Exit(1)
		}

		cloudID := os.Args[2]
		host := "127.0.0.1"
		seedGossipAddr := ""

		if len(os.Args) >= 4 {
			arg3 := os.Args[3]
			// Se parecer endereço ZMQ (tem "tcp://" ou ":") tratamos como seed
			if strings.HasPrefix(arg3, "tcp://") || strings.Contains(arg3, ":") {
				seedGossipAddr = arg3
			} else {
				host = arg3
			}
		}

		if len(os.Args) >= 5 {
			seedGossipAddr = os.Args[4]
		}

		runCloud(cloudID, host, seedGossipAddr)

	default:
		fmt.Printf("Error: unknown mode '%s'\n\n", mode)
		printUsage()
		os.Exit(1)
	}
}
