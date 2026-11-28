package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"math/rand"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"sync"
	"syscall"
	"time"
)

const (
	AppBinaryName     = "sdle-app"
	DefaultBaseGossip = 7555
	DefaultBaseCloud  = 6555
	MaxCloudNodes     = 5
)

type SavedList struct {
	ID    string                 `json:"id"`
	Name  string                 `json:"name"`
	Items map[string]interface{} `json:"items"`
}

type Proc struct {
	Name   string
	Cmd    *exec.Cmd
	Stdin  io.WriteCloser
	Log    *os.File
	Exited chan error
}

type KillEvent struct {
	At   time.Duration
	Node string // "cloud2", "proxy", "client7", ...
}

var (
	procMu      sync.Mutex
	procs       = map[string]*Proc{}
	wg          sync.WaitGroup
	expMu       sync.RWMutex
	sentPerList = map[string]int{}

	projectRoot string
)

func main() {
	// ---- flags
	var (
		clouds     = flag.Int("clouds", 3, "number of cloud nodes to start (1..5)")
		clients    = flag.Int("clients", 10, "number of clients to start")
		duration   = flag.Duration("duration", 30*time.Second, "test duration")
		killSpec   = flag.String("kill", "", `nodes to kill: "10s:cloud2,18s:cloud3,25s:proxy"`)
		cleanData  = flag.Bool("clean", false, "delete ./data and ./logs before running")
		seedCloud  = flag.Int("seed-cloud", 1, "which cloud ID is the seed (1..clouds)")
		startDelay = flag.Duration("client-stagger", 150*time.Millisecond, "delay between starting clients")
	)
	flag.Parse()

	if *clouds < 1 || *clouds > MaxCloudNodes {
		log.Fatalf("invalid -clouds=%d (must be 1..%d)", *clouds, MaxCloudNodes)
	}
	if *seedCloud < 1 || *seedCloud > *clouds {
		log.Fatalf("invalid -seed-cloud=%d (must be 1..%d)", *seedCloud, *clouds)
	}

	projectRoot = findProjectRootOrDie()

	setupSignalHandler()

	if *cleanData {
		cleanEnvironment()
	}
	must(os.MkdirAll(filepath.Join(projectRoot, "logs"), 0755))

	buildAppBinary()

	log.Printf("=== STRESS RUNNER === clouds=%d clients=%d duration=%v kill=%q\n",
		*clouds, *clients, *duration, *killSpec)

	killPlan := parseKillSpec(*killSpec)

	if err := startCluster(*clouds, *seedCloud); err != nil {
		shutdownAll()
		log.Fatal(err)
	}

	startClients(*clients, *duration, *startDelay)
	startKillScheduler(killPlan)
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(*duration + 6*time.Second):
		log.Print("[main] timed out waiting for clients")
	}
	log.Println("[main] stopping...")
	shutdownAll()
	<-done

	verifyDataIntegrity()
}

// ------------------------ root detection / build ------------------------

func findProjectRootOrDie() string {
	_, thisFile, _, ok := runtime.Caller(0)
	if !ok {
		log.Fatal("cannot locate runtime caller")
	}
	dir := filepath.Dir(thisFile)

	for {
		if _, err := os.Stat(filepath.Join(dir, "go.mod")); err == nil {
			return dir
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			break
		}
		dir = parent
	}

	log.Fatal("could not find go.mod by walking up from stressTesting")
	return ""
}

func buildAppBinary() {
	log.Println("[build] go build -o sdle-app .")
	cmd := exec.Command("go", "build", "-o", AppBinaryName, ".")
	cmd.Dir = projectRoot
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	if err := cmd.Run(); err != nil {
		log.Fatalf("build failed: %v", err)
	}
}

func cleanEnvironment() {
	_ = os.RemoveAll(filepath.Join(projectRoot, "data"))
	_ = os.RemoveAll(filepath.Join(projectRoot, "logs"))
	_ = os.Remove(filepath.Join(projectRoot, AppBinaryName))
	if runtime.GOOS == "windows" {
		_ = os.Remove(filepath.Join(projectRoot, AppBinaryName+".exe"))
	}
}

// ------------------------ cluster start ------------------------

func startCluster(numClouds int, seedCloud int) error {
	log.Printf("[cluster] starting %d clouds (seed=cloud%d)", numClouds, seedCloud)
	seedHost := fmt.Sprintf("127.0.0.%d", seedCloud)
	seedName := fmt.Sprintf("cloud%d", seedCloud)
	if _, err := startProc(seedName, "cloud", seedName, seedHost); err != nil {
		return err
	}
	if err := waitForLog(seedName, "running in Dynamo cluster mode"); err != nil {
		return err
	}

	seedGossip := fmt.Sprintf("tcp://%s:%d", seedHost, DefaultBaseGossip)
	for i := 1; i <= numClouds; i++ {
		if i == seedCloud {
			continue
		}
		name := fmt.Sprintf("cloud%d", i)
		host := fmt.Sprintf("127.0.0.%d", i)
		if _, err := startProc(name, "cloud", name, host, seedGossip); err != nil {
			return err
		}
		if err := waitForLog(name, "running in Dynamo cluster mode"); err != nil {
			return err
		}
	}

	seedCloudAddr := fmt.Sprintf("tcp://%s:%d", seedHost, DefaultBaseCloud)
	if _, err := startProc("proxy", "proxy", seedCloudAddr); err != nil {
		return err
	}
	for i := 1; i <= numClouds; i++ {
		if err := waitForLog("proxy", fmt.Sprintf("Connected to cloud node cloud%d (", i)); err != nil {
			return err
		}
	}
	return nil
}

func waitForLog(name string, message string) error {
	procMu.Lock()
	process := procs[name]
	procMu.Unlock()

	deadline := time.NewTimer(15 * time.Second)
	defer deadline.Stop()
	tick := time.NewTicker(100 * time.Millisecond)
	defer tick.Stop()
	for {
		select {
		case err := <-process.Exited:
			return fmt.Errorf("%s exited before readiness: %v", name, err)
		case <-deadline.C:
			return fmt.Errorf("%s did not become ready; see %s", name, process.Log.Name())
		case <-tick.C:
			logged, err := os.ReadFile(process.Log.Name())
			if err != nil {
				return err
			}
			if strings.Contains(string(logged), message) {
				return nil
			}
		}
	}
}

// ------------------------ clients / traffic ------------------------

func startClients(n int, duration time.Duration, stagger time.Duration) {
	log.Printf("[clients] starting %d clients\n", n)

	for i := 1; i <= n; i++ {
		id := fmt.Sprintf("client%d", i)
		p, err := startProc(id, "client", id)
		if err != nil {
			log.Printf("[clients] failed to start %s: %v\n", id, err)
			continue
		}

		wg.Add(1)
		go func(clientID string, stdin io.WriteCloser) {
			defer wg.Done()
			simulateUserTraffic(clientID, stdin, duration)
			select {
			case <-p.Exited:
			case <-time.After(5 * time.Second):
				killProc(clientID)
			}
		}(id, p.Stdin)

		time.Sleep(stagger)
	}
}

func simulateUserTraffic(clientID string, stdin io.WriteCloser, duration time.Duration) {
	defer func() { _ = stdin.Close() }()

	listName := fmt.Sprintf("List_%s", clientID)
	if err := writeCmd(stdin, "create "+listName); err != nil {
		log.Printf("[traffic] %s create failed: %v\n", clientID, err)
		return
	}
	time.Sleep(400 * time.Millisecond)

	end := time.Now().Add(duration)
	itemCounter := 1

	for time.Now().Before(end) {
		item := fmt.Sprintf("Item_%s_%d", clientID, itemCounter)
		qty := rand.Intn(5) + 1

		if err := writeCmd(stdin, fmt.Sprintf("add %s %s %d", listName, item, qty)); err != nil {
			log.Printf("[traffic] %s add failed (client likely died): %v\n", clientID, err)
			return
		}

		recordExpectation(listName)
		itemCounter++
		time.Sleep(time.Duration(rand.Intn(450)+100) * time.Millisecond)
	}

	_ = writeCmd(stdin, "quit")
}

func writeCmd(w io.Writer, s string) error {
	_, err := fmt.Fprintln(w, s)
	return err
}

func recordExpectation(listName string) {
	expMu.Lock()
	sentPerList[listName]++
	expMu.Unlock()
}

// ------------------------ process management ------------------------

func startProc(name string, args ...string) (*Proc, error) {
	logPath := filepath.Join(projectRoot, "logs", name+".log")
	logFile, err := os.Create(logPath)
	if err != nil {
		return nil, err
	}

	appPath := filepath.Join(projectRoot, AppBinaryName)
	cmd := exec.Command(appPath, args...)
	cmd.Dir = projectRoot
	cmd.Stdout = logFile
	cmd.Stderr = logFile

	stdin, err := cmd.StdinPipe()
	if err != nil {
		_ = logFile.Close()
		return nil, err
	}

	if err := cmd.Start(); err != nil {
		_ = stdin.Close()
		_ = logFile.Close()
		return nil, err
	}

	p := &Proc{Name: name, Cmd: cmd, Stdin: stdin, Log: logFile, Exited: make(chan error, 1)}

	procMu.Lock()
	procs[name] = p
	procMu.Unlock()

	go func(pr *Proc) {
		err := pr.Cmd.Wait()
		_ = pr.Log.Close()
		pr.Exited <- err
	}(p)

	log.Printf("[proc] started %-8s pid=%d log=%s\n", name, cmd.Process.Pid, logPath)
	return p, nil
}

func killProc(name string) {
	procMu.Lock()
	p := procs[name]
	procMu.Unlock()

	if p == nil || p.Cmd == nil || p.Cmd.Process == nil {
		log.Printf("[kill] %s not running (already dead?)\n", name)
		return
	}

	log.Printf("[kill] killing %s (pid=%d)\n", name, p.Cmd.Process.Pid)
	_ = p.Stdin.Close()
	_ = p.Cmd.Process.Kill()
}

// ------------------------ kill scheduling ------------------------

func parseKillSpec(spec string) []KillEvent {
	spec = strings.TrimSpace(spec)
	if spec == "" {
		return nil
	}

	// format: "10s:cloud2,18s:cloud3,25s:proxy"
	parts := strings.Split(spec, ",")
	var events []KillEvent

	for _, part := range parts {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		p := strings.Split(part, ":")
		if len(p) != 2 {
			log.Fatalf("invalid kill entry %q, expected <duration>:<node>", part)
		}
		at, err := time.ParseDuration(strings.TrimSpace(p[0]))
		if err != nil {
			log.Fatalf("invalid kill time %q: %v", p[0], err)
		}
		node := strings.TrimSpace(p[1])
		if node == "" {
			log.Fatalf("invalid kill node in %q", part)
		}
		events = append(events, KillEvent{At: at, Node: node})
	}

	sort.Slice(events, func(i, j int) bool { return events[i].At < events[j].At })
	return events
}

func startKillScheduler(events []KillEvent) {
	if len(events) == 0 {
		return
	}
	start := time.Now()

	go func() {
		for _, ev := range events {
			sleepFor := start.Add(ev.At).Sub(time.Now())
			if sleepFor > 0 {
				time.Sleep(sleepFor)
			}
			killProc(ev.Node)
		}
	}()
}

// ------------------------ shutdown / signal ------------------------

func shutdownAll() {
	procMu.Lock()
	defer procMu.Unlock()

	for name, p := range procs {
		if p == nil || p.Cmd == nil || p.Cmd.Process == nil {
			continue
		}
		log.Printf("[shutdown] killing %s (pid=%d)\n", name, p.Cmd.Process.Pid)
		_ = p.Stdin.Close()
		_ = p.Cmd.Process.Kill()
	}

	_ = os.Remove(filepath.Join(projectRoot, AppBinaryName))
	if runtime.GOOS == "windows" {
		_ = os.Remove(filepath.Join(projectRoot, AppBinaryName+".exe"))
	}
}

func setupSignalHandler() {
	c := make(chan os.Signal, 1)
	signal.Notify(c, os.Interrupt, syscall.SIGTERM)
	go func() {
		<-c
		log.Println("[signal] stopping...")
		shutdownAll()
		os.Exit(0)
	}()
}

// ------------------------ integrity report (same idea as yours) ------------------------

func verifyDataIntegrity() {
	log.Println("\n=== INTEGRITY REPORT ===")

	foundPerList := make(map[string]int)
	dataRoot := filepath.Join(projectRoot, "data")

	_ = filepath.Walk(dataRoot, func(path string, info os.FileInfo, err error) error {
		if err != nil || info == nil || info.IsDir() {
			return nil
		}
		if filepath.Ext(path) != ".json" {
			return nil
		}
		b, err := os.ReadFile(path)
		if err != nil {
			return nil
		}
		var list SavedList
		if json.Unmarshal(b, &list) != nil {
			return nil
		}
		c := len(list.Items)
		if c > foundPerList[list.Name] {
			foundPerList[list.Name] = c
		}
		return nil
	})

	expMu.RLock()
	defer expMu.RUnlock()

	var keys []string
	for k := range sentPerList {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	fmt.Printf("\n%-22s | %-6s | %-6s | %s\n", "List", "Sent", "Found", "Status")
	fmt.Println(strings.Repeat("-", 54))

	totalSent, totalFound := 0, 0
	for _, k := range keys {
		sent := sentPerList[k]
		found := foundPerList[k]
		totalSent += sent
		totalFound += found

		status := "OK"
		if found == 0 {
			status = "LOST_ALL"
		} else if found < sent {
			status = fmt.Sprintf("MISSING_%d", sent-found)
		}

		fmt.Printf("%-22s | %-6d | %-6d | %s\n", k, sent, found, status)
	}
	fmt.Println(strings.Repeat("-", 54))
	fmt.Printf("%-22s | %-6d | %-6d |\n", "TOTAL", totalSent, totalFound)
	fmt.Println(strings.Repeat("-", 54))
}

// ------------------------ helper ------------------------

func must(err error) {
	if err != nil {
		log.Fatal(err)
	}
}
