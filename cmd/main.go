package main

import (
	"bufio"
	"encoding/csv"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"net/rpc"
	"os"
	"pbft/pbft"
	"pbft/store"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
)

var nodeAddrs = []string{
	"localhost:9001",
	"localhost:9002",
	"localhost:9003",
	"localhost:9004",
	"localhost:9005",
	"localhost:9006",
	"localhost:9007",
}

var nodes = make(map[int]*pbft.Node)
var nodesMu sync.Mutex

func startNode(nodeID int) {
	dbPath := fmt.Sprintf("node_%d.db", nodeID)
	os.Remove(dbPath)

	db, err := store.New(dbPath)
	if err != nil {
		log.Fatalf("[Node %d] Failed to create database: %v", nodeID, err)
	}

	
	if err := db.ResetDB(); err != nil {
		log.Fatalf("[Node %d] Failed to initialize database: %v", nodeID, err)
	}

	node, err := pbft.NewNode(nodeID, nodeAddrs, db)
	if err != nil {
		log.Fatalf("[Node %d] Failed to create node: %v", nodeID, err)
	}

	nodesMu.Lock()
	nodes[nodeID] = node
	nodesMu.Unlock()

	nodeRPC := &pbft.NodeRPC{Node: node}

	
	if err := rpc.RegisterName(fmt.Sprintf("Node%d", nodeID), nodeRPC); err != nil {
		log.Fatalf("[Node %d] Failed to register RPC: %v", nodeID, err)
	}

	
	listener, err := net.Listen("tcp", nodeAddrs[nodeID-1]) 
	if err != nil {
		log.Fatalf("[Node %d] Failed to listen: %v", nodeID, err)
	}

	log.Printf("[Node %d] Listening on %s", nodeID, nodeAddrs[nodeID-1])

	
	node.StartViewChangeTimer()

	
	if err := http.Serve(listener, nil); err != nil {
		log.Fatalf("[Node %d] HTTP server error: %v", nodeID, err)
	}
}

func distributePublicKeys() {
	log.Println("\n=== Distributing Public Keys ===")

	
	time.Sleep(1 * time.Second)

	nodesMu.Lock()
	publicKeys := make(map[int][]byte)
	for id, node := range nodes {
		publicKeys[id] = node.PublicKey
	}
	nodesMu.Unlock()

	
	for id := 1; id <= 7; id++ {
		keyDist := &pbft.KeyDistribution{PublicKeys: publicKeys}
		var reply struct{}

		err := callRPC(id, "SetPublicKeys", keyDist, &reply)
		if err != nil {
			log.Printf("Failed to distribute keys to node %d: %v", id, err)
		} else {
			log.Printf("Distributed public keys to node %d", id)
		}
	}

	log.Println("=== Key Distribution Complete ===\n")
}

func parseCSV(filename string) ([]pbft.TestSet, error) {
	file, err := os.Open(filename)
	if err != nil {
		return nil, err
	}
	defer file.Close()

	reader := csv.NewReader(file)
	reader.TrimLeadingSpace = true
	reader.FieldsPerRecord = -1 

	sets := make(map[int]*pbft.TestSet)
	currentSetNum := 0
	lineNum := 0

	for {
		record, err := reader.Read()
		lineNum++
		if err == io.EOF {
			break
		}
		if err != nil {
			log.Printf("CSV parse error line %d: %v", lineNum, err)
			continue
		}

		
		if lineNum == 1 && strings.Contains(strings.ToLower(record[0]), "set") {
			continue
		}

		
		if len(record) < 2 {
			continue
		}

		
		setNumStr := strings.TrimSpace(record[0])
		if setNumStr != "" {
			setNum, err := strconv.Atoi(setNumStr)
			if err != nil {
				log.Printf("Invalid set number at line %d: %s", lineNum, setNumStr)
				continue
			}
			currentSetNum = setNum

			if sets[currentSetNum] == nil {
				sets[currentSetNum] = &pbft.TestSet{
					SetNumber:    currentSetNum,
					Transactions: []pbft.Transaction{},
					LiveNodes:    []int{},
					Byzantine:    []int{},
					Attacks:      []pbft.AttackConfig{},
				}
			}
		}

		if currentSetNum == 0 {
			continue 
		}

		testSet := sets[currentSetNum]

		
		txStr := strings.TrimSpace(record[1])
		if txStr != "" {
			tx := parseTransaction(txStr)
			if tx != nil {
				testSet.Transactions = append(testSet.Transactions, *tx)
			}
		}

		
		if len(record) >= 3 && strings.TrimSpace(record[2]) != "" {
			liveNodes := parseLiveNodes(record[2])
			if len(liveNodes) > 0 {
				testSet.LiveNodes = liveNodes
			}
		}

		
		if len(record) >= 4 && strings.TrimSpace(record[3]) != "" {
			byzantine := parseByzantineNodes(record[3])
			if len(byzantine) > 0 {
				testSet.Byzantine = byzantine
			}
		}

		
		if len(record) >= 5 && strings.TrimSpace(record[4]) != "" {
			attacks := parseAttacks(record[4])
			if len(attacks) > 0 {
				testSet.Attacks = attacks
			}
		}
	}

	
	maxSet := 0
	for k := range sets {
		if k > maxSet {
			maxSet = k
		}
	}

	result := make([]pbft.TestSet, 0, maxSet)
	for i := 1; i <= maxSet; i++ {
		if set, ok := sets[i]; ok {
			result = append(result, *set)
		}
	}

	return result, nil
}





func parseTransaction(s string) *pbft.Transaction {
	s = strings.TrimSpace(s)
	s = strings.Trim(s, "()")

	parts := strings.Split(s, ",")
	if len(parts) == 0 {
		return nil
	}

	
	for i := range parts {
		parts[i] = strings.TrimSpace(parts[i])
	}

	if len(parts) == 1 {
		
		return &pbft.Transaction{
			Type:   "balance",
			Sender: parts[0],
		}
	} else if len(parts) == 3 {
		
		amount, err := strconv.Atoi(parts[2])
		if err != nil {
			return nil
		}
		return &pbft.Transaction{
			Type:     "transfer",
			Sender:   parts[0],
			Receiver: parts[1],
			Amount:   amount,
		}
	}

	return nil
}



func parseLiveNodes(s string) []int {
	s = strings.TrimSpace(s)
	s = strings.Trim(s, "[]")

	if s == "" {
		return nil
	}

	parts := strings.Split(s, ",")
	nodes := make([]int, 0, len(parts))

	for _, part := range parts {
		part = strings.TrimSpace(part)
		part = strings.ToLower(part)
		part = strings.TrimPrefix(part, "n")

		if nodeID, err := strconv.Atoi(part); err == nil {
			nodes = append(nodes, nodeID)
		}
	}

	return nodes
}



func parseByzantineNodes(s string) []int {
	
	return parseLiveNodes(s)
}






func parseAttacks(s string) []pbft.AttackConfig {
	s = strings.TrimSpace(s)
	s = strings.Trim(s, "[]")

	if s == "" || s == "[]" {
		return nil
	}

	
	parts := strings.Split(s, ";")
	attacks := make([]pbft.AttackConfig, 0, len(parts))

	for _, part := range parts {
		part = strings.TrimSpace(part)

		if part == "crash" {
			attacks = append(attacks, pbft.AttackConfig{Type: pbft.AttackCrash})
		} else if part == "sign" {
			attacks = append(attacks, pbft.AttackConfig{Type: pbft.AttackSign})
		} else if part == "time" {
			attacks = append(attacks, pbft.AttackConfig{
				Type:  pbft.AttackTiming,
				Delay: 1500, 
			})
		} else if strings.HasPrefix(part, "dark(") {
			
			targets := parseTargets(part)
			attacks = append(attacks, pbft.AttackConfig{
				Type:    pbft.AttackDark,
				Targets: targets,
			})
		} else if strings.HasPrefix(part, "equivocation(") {
			
			targets := parseTargets(part)
			attacks = append(attacks, pbft.AttackConfig{
				Type:    pbft.AttackEquivocation,
				Targets: targets,
			})
		}
	}

	return attacks
}


func parseTargets(s string) []int {
	start := strings.Index(s, "(")
	end := strings.Index(s, ")")
	if start == -1 || end == -1 {
		return nil
	}

	targetStr := s[start+1 : end]
	parts := strings.Split(targetStr, ",")
	targets := make([]int, 0, len(parts))

	for _, part := range parts {
		part = strings.TrimSpace(part)
		part = strings.ToLower(part)
		part = strings.TrimPrefix(part, "n")

		if nodeID, err := strconv.Atoi(part); err == nil {
			targets = append(targets, nodeID)
		}
	}

	return targets
}

func executeTestSet(set pbft.TestSet) {
	fmt.Printf("\n")
	fmt.Printf("========================================\n")
	fmt.Printf("          TEST SET %d\n", set.SetNumber)
	fmt.Printf("========================================\n")
	fmt.Printf("Transactions: %d\n", len(set.Transactions))
	fmt.Printf("Live Nodes: %v\n", set.LiveNodes)
	fmt.Printf("Byzantine Nodes: %v\n", set.Byzantine)
	fmt.Printf("Attacks: %v\n", formatAttacks(set.Attacks))
	fmt.Printf("========================================\n\n")

	
	fmt.Println("[SYSTEM] Flushing all nodes...")
	for id := 1; id <= 7; id++ {
		var reply struct{}
		if err := callRPC(id, "Flush", &struct{}{}, &reply); err != nil {
			log.Printf("Failed to flush node %d: %v", id, err)
		}
	}

	
	liveNodesMap := make(map[int]bool)
	for _, nodeID := range set.LiveNodes {
		liveNodesMap[nodeID] = true
	}

	for id := 1; id <= 7; id++ {
		if !liveNodesMap[id] {

			var reply struct{}
			if err := callRPC(id, "Kill", &struct{}{}, &reply); err != nil {
				log.Printf("Failed to kill node %d: %v", id, err)
			} else {
				fmt.Printf("[SYSTEM] Node %d killed (not in live nodes)\n", id)
			}
		}
	}

	
	for _, nodeID := range set.Byzantine {
		config := &pbft.ByzantineConfig{Attacks: set.Attacks}
		var reply struct{}
		if err := callRPC(nodeID, "ConfigureByzantine", config, &reply); err != nil {
			log.Printf("Failed to configure Byzantine node %d: %v", nodeID, err)
		} else {
			fmt.Printf("[BYZANTINE] Node %d configured with attacks: %v\n", nodeID, formatAttacks(set.Attacks))
		}
	}

	
	

	fmt.Println("\n[SYSTEM] Waiting for system to stabilize...")
	time.Sleep(5 * time.Second)

	
	fmt.Println("\n[TRANSACTIONS] Processing transactions...")
	for i, tx := range set.Transactions {
		fmt.Printf("\n[TX %d/%d] ", i+1, len(set.Transactions))

		if tx.Type == "balance" {
			fmt.Printf("Balance query: %s\n", tx.Sender)
		} else {
			fmt.Printf("Transfer: %s → %s (%d units)\n", tx.Sender, tx.Receiver, tx.Amount)
		}

		
		
		success := submitTransactionWithRetry(tx, 5) 
		if success {
			fmt.Printf("    ✓ Transaction completed successfully\n")
		} else {
			fmt.Printf("    ✗ Transaction failed\n")
		}

		
		time.Sleep(1 * time.Second)
	}

	fmt.Printf("\n[SYSTEM] Set %d complete. Waiting for final consensus...\n", set.SetNumber)
	time.Sleep(3 * time.Second)
}




func submitTransactionWithRetry(tx pbft.Transaction, maxRetries int) bool {

	req := pbft.ClientRequest{
		RequestID:   fmt.Sprintf("client-%s-tx-%d", tx.Sender, time.Now().UnixNano()),
		ClientID:    tx.Sender,
		Timestamp:   time.Now().UnixNano(),
		Transaction: tx,
	}

	for retry := 0; retry <= maxRetries; retry++ {

		success, gotReply := submitTransaction(req)

		if gotReply {
			
			return success
		}

		
		if retry < maxRetries {
			backoffTime := time.Duration(2+retry) * time.Second
			fmt.Printf("    No reply received, retrying in %v... (attempt %d/%d)\n",
				backoffTime, retry+2, maxRetries+1)
			time.Sleep(backoffTime)
		}
	}

	
	fmt.Printf("    Transaction timed out after %d attempts\n", maxRetries+1)
	return false
}







func submitTransaction(req pbft.ClientRequest) (bool, bool) {
	
	return submitTransfer(req)
}




func submitBalanceQuery(req pbft.ClientRequest) (bool, bool) {
	const f = 2
	const quorum = 2*f + 1 

	type replyResult struct {
		nodeID  int
		reply   pbft.ClientReply
		success bool
	}

	replyChan := make(chan replyResult, 7)

	
	for nodeID := 1; nodeID <= 7; nodeID++ {
		go func(id int) {
			var reply pbft.ClientReply
			err := callRPC(id, "HandleBalanceQuery", &req, &reply)
			if err == nil {
				replyChan <- replyResult{nodeID: id, reply: reply, success: true}
			} else {
				replyChan <- replyResult{nodeID: id, success: false}
			}
		}(nodeID)
	}

	balanceResults := make(map[int]int) 
	timeout := time.After(3 * time.Second)
	receivedCount := 0

	for receivedCount < 7 {
		select {
		case result := <-replyChan:
			receivedCount++
			if result.success && result.reply.Success {
				balanceResults[result.reply.Balance]++
			}
		case <-timeout:
			
			goto checkQuorum
		}
	}

checkQuorum:

	for balance, count := range balanceResults {
		if count >= quorum {
			
			fmt.Printf("    Balance: %d (confirmed by %d replicas)\n", balance, count)
			return true, true
		}
	}

	
	return false, false
}



func submitTransfer(req pbft.ClientRequest) (bool, bool) {
	const f = 2
	const quorum = f + 1 

	
	leaderFound := false
	for attempt := 0; attempt < 7; attempt++ {
		nodeID := (attempt % 7) + 1

		var reply pbft.ClientReply
		err := callRPC(nodeID, "HandleClientRequest", &req, &reply)

		if err != nil {
			
			continue
		}

		
		leaderFound = true
		break
	}

	if !leaderFound {
		
		return false, false
	}

	
	time.Sleep(2 * time.Second)

	

	successCount := 0
	failureCount := 0
	balanceResults := make(map[int]int) 

	for nodeID := 1; nodeID <= 7; nodeID++ {
		
		
		var reply pbft.ClientReply
		err := callRPC(nodeID, "HandleClientRequest", &req, &reply)

		if err != nil {
			
			continue
		}

		if reply.Success {
			successCount++
			
			if req.Transaction.Type == "balance" {
				balanceResults[reply.Balance]++
			}
		} else {
			failureCount++
		}
	}

	if successCount >= quorum {
		
		if req.Transaction.Type == "balance" {
			for balance, count := range balanceResults {
				if count >= quorum {
					fmt.Printf("    Balance: %d (confirmed by %d replicas)\n", balance, count)
					break
				}
			}
		}
		return true, true
	}

	if failureCount >= quorum {

		return false, true
	}

	

	return false, false
}

func runBenchmarkCommand(parts []string) {
	preset := "standard"
	if len(parts) > 1 {
		preset = parts[1]
	}

	fmt.Println("\n[BENCHMARK] Resetting system to healthy state...")

	
	for id := 1; id <= 7; id++ {
		var reply string
		callRPC(id, "FlushState", &struct{}{}, &reply)
	}

	time.Sleep(2 * time.Second)

	
	for id := 1; id <= 7; id++ {
		var reply string
		callRPC(id, "Restore", &struct{}{}, &reply)
	}

	fmt.Println("[BENCHMARK] All nodes restored to healthy state")

	fmt.Println("[BENCHMARK] Verifying node readiness...")
	for id := 1; id <= 7; id++ {
		var status pbft.NodeStatus
		if err := callRPC(id, "GetStatus", &struct{}{}, &status); err == nil {
			if status.View == 1 && !status.Crashed && !status.Byzantine {
				
			}
		}
	}

	fmt.Println("[BENCHMARK] Stabilizing system...")
	time.Sleep(25 * time.Second)

	
	fmt.Println("[BENCHMARK] Testing system readiness with test transaction...")
	testReq := pbft.ClientRequest{
		RequestID:   fmt.Sprintf("readiness-test-%d", time.Now().UnixNano()),
		ClientID:    "ReadinessTest",
		Timestamp:   time.Now().Unix(),
		Transaction: pbft.Transaction{Type: pbft.TxBalance, Sender: "A"},
	}

	start := time.Now()
	success, gotReply := submitTransfer(testReq)
	elapsed := time.Since(start)

	if !success || !gotReply || elapsed > 5*time.Second {
		fmt.Printf("[BENCHMARK] WARNING: System may not be fully ready (test took %v)\n", elapsed)
		time.Sleep(5 * time.Second)
	} else {
		fmt.Printf("[BENCHMARK] System ready (test completed in %v)\n", elapsed)
	}
	fmt.Println()

	var config BenchmarkConfig

	switch preset {
	case "quick":
		fmt.Println("Running QUICK benchmark (10 seconds)...")
		config = BenchmarkConfig{
			NumClients:     5,
			Duration:       10 * time.Second,
			WarmupDuration: 2 * time.Second,
			SkewFactor:     0.7,
			TransactionMix: DefaultSmallBankMix(),
		}
	case "standard":
		fmt.Println("Running STANDARD benchmark (30 seconds)...")
		config = BenchmarkConfig{
			NumClients:     10,
			Duration:       30 * time.Second,
			WarmupDuration: 5 * time.Second,
			SkewFactor:     0.7,
			TransactionMix: DefaultSmallBankMix(),
		}
	case "stress":
		fmt.Println("Running STRESS benchmark (60 seconds)...")
		config = BenchmarkConfig{
			NumClients:     20,
			Duration:       60 * time.Second,
			WarmupDuration: 5 * time.Second,
			SkewFactor:     0.8,
			TransactionMix: DefaultSmallBankMix(),
		}
	default:
		fmt.Println("Unknown preset. Available presets: quick, standard, stress")
		return
	}

	result := RunSmallBankBenchmark(config)
	PrintBenchmarkResults(result)
}

func handleCommand(input string) {
	parts := strings.Fields(input)
	if len(parts) == 0 {
		return
	}

	cmd := parts[0]

	switch cmd {
	case "printdb":
		if len(parts) < 2 {
			fmt.Println("Usage: printdb <nodeID>")
			return
		}
		nodeID, _ := strconv.Atoi(parts[1])
		printDB(nodeID)

	case "printlog":
		if len(parts) < 2 {
			fmt.Println("Usage: printlog <nodeID>")
			return
		}
		nodeID, _ := strconv.Atoi(parts[1])
		printLog(nodeID)

	case "printstatus":
		if len(parts) < 3 {
			fmt.Println("Usage: printstatus <nodeID> <seqNum>")
			return
		}
		nodeID, _ := strconv.Atoi(parts[1])
		seqNum, _ := strconv.Atoi(parts[2])
		printStatus(nodeID, seqNum)

	case "printview":
		if len(parts) < 2 {
			fmt.Println("Usage: printview <nodeID>")
			return
		}
		nodeID, _ := strconv.Atoi(parts[1])
		printView(nodeID)

	case "status":
		if len(parts) < 2 {
			fmt.Println("Usage: status <nodeID>")
			return
		}
		nodeID, _ := strconv.Atoi(parts[1])
		printNodeStatus(nodeID)

	case "whoisleader":
		whoIsLeader()

	case "skip":
		if len(parts) < 2 {
			fmt.Println("Usage: skip <setNumber>")
			return
		}
		setNum, _ := strconv.Atoi(parts[1])
		fmt.Printf("Skipping to test set %d\n", setNum)

	case "benchmark":
		runBenchmarkCommand(parts)

	default:
		fmt.Println("Unknown command. Available commands:")
		fmt.Println("  printdb <nodeID>")
		fmt.Println("  printlog <nodeID>")
		fmt.Println("  printstatus <nodeID> <seqNum>")
		fmt.Println("  printview <nodeID>")
		fmt.Println("  status <nodeID>")
		fmt.Println("  whoisleader")
		fmt.Println("  skip <setNumber>")
		fmt.Println("  benchmark [quick|standard|stress]")
	}
}


func callRPC(nodeID int, method string, args interface{}, reply interface{}) error {
	addr := nodeAddrs[nodeID-1]
	client, err := rpc.DialHTTP("tcp", addr)
	if err != nil {
		return err
	}
	defer client.Close()

	fullMethod := fmt.Sprintf("Node%d.%s", nodeID, method)
	return client.Call(fullMethod, args, reply)
}


func printDB(nodeID int) {
	var balances map[string]int
	err := callRPC(nodeID, "PrintDB", &struct{}{}, &balances)
	if err != nil {
		fmt.Printf("Error: %v\n", err)
		return
	}

	fmt.Printf("\n=== Node %d Database ===\n", nodeID)

	
	keys := make([]string, 0, len(balances))
	for k := range balances {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	for _, k := range keys {
		fmt.Printf("%s: %d\n", k, balances[k])
	}
	fmt.Println()
}


func printLog(nodeID int) {
	var reply struct{}
	err := callRPC(nodeID, "PrintLog", &struct{}{}, &reply)
	if err != nil {
		fmt.Printf("Error: %v\n", err)
	}
}


func printStatus(nodeID int, seqNum int) {
	args := &pbft.PrintStatusArgs{SeqNum: seqNum}
	var reply struct{}
	err := callRPC(nodeID, "PrintStatus", args, &reply)
	if err != nil {
		fmt.Printf("Error: %v\n", err)
	}
}


func printView(nodeID int) {
	var reply struct{}
	err := callRPC(nodeID, "PrintView", &struct{}{}, &reply)
	if err != nil {
		fmt.Printf("Error: %v\n", err)
	}
}


func printNodeStatus(nodeID int) {
	var status pbft.NodeStatus
	err := callRPC(nodeID, "GetStatus", &struct{}{}, &status)
	if err != nil {
		fmt.Printf("Error: %v\n", err)
		return
	}

	fmt.Printf("Node %d: View=%d, Leader=%v, Crashed=%v, Byzantine=%v\n",
		status.ID, status.View, status.IsLeader, status.Crashed, status.Byzantine)
}


func whoIsLeader() {
	fmt.Println("\n=== Leader Status ===")
	for id := 1; id <= 7; id++ {
		var status pbft.NodeStatus
		err := callRPC(id, "GetStatus", &struct{}{}, &status)
		if err != nil {
			fmt.Printf("Node %d: (unreachable)\n", id)
			continue
		}

		if status.IsLeader {
			fmt.Printf("Node %d: LEADER (View %d)\n", id, status.View)
		} else {
			fmt.Printf("Node %d: Follower (View %d)\n", id, status.View)
		}
	}
	fmt.Println()
}

func formatAttacks(attacks []pbft.AttackConfig) string {
	if len(attacks) == 0 {
		return "None"
	}

	parts := make([]string, len(attacks))
	for i, attack := range attacks {
		if len(attack.Targets) > 0 {
			parts[i] = fmt.Sprintf("%s(targets=%v)", attack.Type, attack.Targets)
		} else {
			parts[i] = string(attack.Type)
		}
	}

	return strings.Join(parts, ", ")
}

func main() {
	
	rpc.HandleHTTP()

	
	fmt.Println("===========================================")
	fmt.Println("   Starting Linear-PBFT System (7 nodes)")
	fmt.Println("===========================================\n")

	for id := 1; id <= 7; id++ {
		go startNode(id)
	}

	
	time.Sleep(2 * time.Second)

	
	distributePublicKeys()

	
	fmt.Println("=== Parsing Test Cases ===")

	csvFile := "test.csv"
	if len(os.Args) > 1 {
		csvFile = os.Args[1]
	}

	testSets, err := parseCSV(csvFile)
	if err != nil {
		log.Fatalf("Failed to parse %s: %v", csvFile, err)
	}
	fmt.Printf("Loaded %d test sets from %s\n\n", len(testSets), csvFile)

	
	fmt.Println("===========================================")
	fmt.Println("        System Ready")
	fmt.Println("===========================================")
	fmt.Println()
	fmt.Println("Press Enter to execute next test set")
	fmt.Println("Or enter commands: printdb, printlog, printstatus, printview, status, whoisleader, skip, benchmark")
	fmt.Println()

	scanner := bufio.NewScanner(os.Stdin)
	currentSetIndex := 0

	for scanner.Scan() {
		input := strings.TrimSpace(scanner.Text())

		if input == "" {
			
			if currentSetIndex < len(testSets) {
				executeTestSet(testSets[currentSetIndex])
				currentSetIndex++

				if currentSetIndex < len(testSets) {
					fmt.Println("\n[READY] Press Enter for next test set, or enter command")
				} else {
					fmt.Println("\n[COMPLETE] All test sets executed!")
					fmt.Println("Enter commands to inspect state, or Ctrl+C to exit")
				}
			} else {
				fmt.Println("All test sets complete. Enter commands to inspect state.")
			}
		} else if strings.HasPrefix(input, "skip ") {
			
			parts := strings.Fields(input)
			if len(parts) >= 2 {
				setNum, err := strconv.Atoi(parts[1])
				if err != nil || setNum < 1 || setNum > len(testSets) {
					fmt.Printf("Invalid set number. Valid range: 1-%d\n", len(testSets))
				} else {
					currentSetIndex = setNum - 1
					fmt.Printf("Ready to execute test set %d. Press Enter to continue.\n", setNum)
				}
			}
		} else {
			
			handleCommand(input)
			fmt.Println("[READY] Press Enter for next set, or enter command")
		}
	}
}
