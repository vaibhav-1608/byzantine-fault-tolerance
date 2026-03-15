package main

import (
	"fmt"
	"math/rand"
	"sync"
	"time"

	"pbft/pbft"
)




type BenchmarkConfig struct {
	NumClients       int           
	Duration         time.Duration 
	SkewFactor       float64       
	TransactionMix   TransactionMix
	WarmupDuration   time.Duration 
}

type TransactionMix struct {
	TransactSavings  int 
	DepositChecking  int
	WriteCheck       int
	Amalgamate       int
	SendPayment      int
	
}

type BenchmarkResult struct {
	TotalTransactions    int
	SuccessfulTxs        int
	FailedTxs            int
	TimeoutTxs           int
	Duration             time.Duration
	Throughput           float64 
	AvgLatency           time.Duration
	MedianLatency        time.Duration
	P95Latency           time.Duration
	P99Latency           time.Duration
	TransactionBreakdown map[string]int
	Latencies            []time.Duration
}


func DefaultSmallBankMix() TransactionMix {
	return TransactionMix{
		TransactSavings: 15,  
		DepositChecking: 15,  
		WriteCheck:      15,  
		Amalgamate:      15,  
		SendPayment:     40,  
	}
}


func RunSmallBankBenchmark(config BenchmarkConfig) *BenchmarkResult {
	fmt.Printf("\n")
	fmt.Printf("╔══════════════════════════════════════════════════════════════════════════╗\n")
	fmt.Printf("║                    SMALLBANK BENCHMARK STARTING                          ║\n")
	fmt.Printf("╚══════════════════════════════════════════════════════════════════════════╝\n\n")

	fmt.Printf("Configuration:\n")
	fmt.Printf("  Clients:          %d\n", config.NumClients)
	fmt.Printf("  Duration:         %v\n", config.Duration)
	fmt.Printf("  Warmup:           %v\n", config.WarmupDuration)
	fmt.Printf("  Skew Factor:      %.2f\n", config.SkewFactor)
	fmt.Printf("  Transaction Mix:\n")
	fmt.Printf("    TransactSavings:  %d%%\n", config.TransactionMix.TransactSavings)
	fmt.Printf("    DepositChecking:  %d%%\n", config.TransactionMix.DepositChecking)
	fmt.Printf("    WriteCheck:       %d%%\n", config.TransactionMix.WriteCheck)
	fmt.Printf("    Amalgamate:       %d%%\n", config.TransactionMix.Amalgamate)
	fmt.Printf("    SendPayment:      %d%%\n", config.TransactionMix.SendPayment)
	fmt.Printf("\n")

	
	fmt.Printf("Initializing SmallBank database on all nodes...\n")
	for nodeID := 1; nodeID <= 7; nodeID++ {
		var reply string
		err := callRPC(nodeID, "InitSmallBank", &struct{}{}, &reply)
		if err != nil {
			fmt.Printf("  Node %d: Failed (%v)\n", nodeID, err)
		} else {
			fmt.Printf("  Node %d: %s\n", nodeID, reply)
		}
	}
	fmt.Printf("\n")

	
	if config.WarmupDuration > 0 {
		fmt.Printf("Warmup phase (%v)...\n", config.WarmupDuration)
		runWorkload(config, config.WarmupDuration, false)
		fmt.Printf("Warmup complete\n\n")
	}

	
	fmt.Printf("Measurement phase (%v)...\n", config.Duration)
	result := runWorkload(config, config.Duration, true)

	
	calculateStatistics(result)

	return result
}


func runWorkload(config BenchmarkConfig, duration time.Duration, collect bool) *BenchmarkResult {
	result := &BenchmarkResult{
		TransactionBreakdown: make(map[string]int),
		Latencies:            []time.Duration{},
	}

	var mu sync.Mutex
	var wg sync.WaitGroup

	startTime := time.Now()
	endTime := startTime.Add(duration)

	
	for clientID := 0; clientID < config.NumClients; clientID++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()

			rng := rand.New(rand.NewSource(time.Now().UnixNano() + int64(id)))

			for time.Now().Before(endTime) {
				
				tx := generateSmallBankTransaction(config, rng)

				
				txStart := time.Now()
				req := pbft.ClientRequest{
					RequestID:   fmt.Sprintf("bench-%d-%d", id, time.Now().UnixNano()),
					ClientID:    fmt.Sprintf("BenchClient-%d", id),
					Timestamp:   time.Now().Unix(),
					Transaction: tx,
				}

				success, gotReply := submitTransaction(req)
				latency := time.Since(txStart)

				if collect {
					mu.Lock()
					result.TotalTransactions++
					result.Latencies = append(result.Latencies, latency)
					result.TransactionBreakdown[tx.Type]++

					if !gotReply {
						result.TimeoutTxs++
					} else if success {
						result.SuccessfulTxs++
					} else {
						result.FailedTxs++
					}
					mu.Unlock()
				}

				
				time.Sleep(10 * time.Millisecond)
			}
		}(clientID)
	}

	wg.Wait()
	result.Duration = time.Since(startTime)

	return result
}


func generateSmallBankTransaction(config BenchmarkConfig, rng *rand.Rand) pbft.Transaction {
	
	txType := selectTransactionType(config.TransactionMix, rng)

	
	customers := []string{"A", "B", "C", "D", "E", "F", "G", "H", "I", "J"}
	sender := selectSkewedCustomer(customers, config.SkewFactor, rng)
	receiver := sender

	if txType == pbft.TxSendPayment {
		for receiver == sender {
			receiver = selectSkewedCustomer(customers, config.SkewFactor, rng)
		}
	}

	
	amount := rng.Intn(100) + 1

	if txType == pbft.TxTransactSavings && rng.Float64() < 0.5 {
		amount = -amount
	}

	return pbft.Transaction{
		Type:     txType,
		Sender:   sender,
		Receiver: receiver,
		Amount:   amount,
	}
}


func selectTransactionType(mix TransactionMix, rng *rand.Rand) string {
	roll := rng.Intn(100)

	cumulative := 0

	cumulative += mix.TransactSavings
	if roll < cumulative {
		return pbft.TxTransactSavings
	}

	cumulative += mix.DepositChecking
	if roll < cumulative {
		return pbft.TxDepositChecking
	}

	cumulative += mix.WriteCheck
	if roll < cumulative {
		return pbft.TxWriteCheck
	}

	cumulative += mix.Amalgamate
	if roll < cumulative {
		return pbft.TxAmalgamate
	}

	return pbft.TxSendPayment
}



func selectSkewedCustomer(customers []string, skew float64, rng *rand.Rand) string {
	if rng.Float64() < skew {
		
		return customers[rng.Intn(3)]
	}
	
	return customers[rng.Intn(len(customers))]
}


func calculateStatistics(result *BenchmarkResult) {
	if len(result.Latencies) == 0 {
		return
	}

	
	latencies := make([]time.Duration, len(result.Latencies))
	copy(latencies, result.Latencies)

	
	for i := 0; i < len(latencies); i++ {
		for j := i + 1; j < len(latencies); j++ {
			if latencies[i] > latencies[j] {
				latencies[i], latencies[j] = latencies[j], latencies[i]
			}
		}
	}

	
	var total time.Duration
	for _, lat := range latencies {
		total += lat
	}
	result.AvgLatency = total / time.Duration(len(latencies))

	
	result.MedianLatency = latencies[len(latencies)/2]
	result.P95Latency = latencies[int(float64(len(latencies))*0.95)]
	result.P99Latency = latencies[int(float64(len(latencies))*0.99)]

	
	result.Throughput = float64(result.SuccessfulTxs) / result.Duration.Seconds()
}


func PrintBenchmarkResults(result *BenchmarkResult) {
	fmt.Printf("\n")
	fmt.Printf("╔══════════════════════════════════════════════════════════════════════════╗\n")
	fmt.Printf("║                    SMALLBANK BENCHMARK RESULTS                           ║\n")
	fmt.Printf("╚══════════════════════════════════════════════════════════════════════════╝\n\n")

	fmt.Printf("Overall Statistics:\n")
	fmt.Printf("  Total Transactions:    %d\n", result.TotalTransactions)
	fmt.Printf("  Successful:            %d (%.1f%%)\n", result.SuccessfulTxs,
		100.0*float64(result.SuccessfulTxs)/float64(result.TotalTransactions))
	fmt.Printf("  Failed:                %d (%.1f%%)\n", result.FailedTxs,
		100.0*float64(result.FailedTxs)/float64(result.TotalTransactions))
	fmt.Printf("  Timeouts:              %d (%.1f%%)\n", result.TimeoutTxs,
		100.0*float64(result.TimeoutTxs)/float64(result.TotalTransactions))
	fmt.Printf("  Duration:              %v\n", result.Duration)
	fmt.Printf("  Throughput:            %.2f txs/sec\n\n", result.Throughput)

	fmt.Printf("Latency Statistics:\n")
	fmt.Printf("  Average:               %v\n", result.AvgLatency)
	fmt.Printf("  Median (P50):          %v\n", result.MedianLatency)
	fmt.Printf("  P95:                   %v\n", result.P95Latency)
	fmt.Printf("  P99:                   %v\n\n", result.P99Latency)

	fmt.Printf("Transaction Breakdown:\n")
	for txType, count := range result.TransactionBreakdown {
		fmt.Printf("  %-20s %d (%.1f%%)\n", txType+":", count,
			100.0*float64(count)/float64(result.TotalTransactions))
	}

	fmt.Printf("\n")
	fmt.Printf("╚══════════════════════════════════════════════════════════════════════════╝\n\n")
}
