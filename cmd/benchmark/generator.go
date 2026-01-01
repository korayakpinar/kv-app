package main

import (
	"fmt"
	"time"
)

// Transaction represents a key-value transaction to be sent
type Transaction struct {
	Key   string
	Value string
}

// TxPayload returns the transaction in the format expected by CometBFT (key=value)
func (t *Transaction) TxPayload() string {
	return fmt.Sprintf("%s=%s", t.Key, t.Value)
}

// Generator produces unique transactions for benchmarking
type Generator struct {
	prefix    string
	timestamp int64
}

// NewGenerator creates a new transaction generator with the given prefix
func NewGenerator(prefix string) *Generator {
	return &Generator{
		prefix:    prefix,
		timestamp: time.Now().UnixNano(),
	}
}

// Generate creates a channel that emits transactions
// workerID and seq ensure uniqueness across parallel workers
func (g *Generator) Generate(totalTxs int, txChan chan<- Transaction) {
	for i := 0; i < totalTxs; i++ {
		key := fmt.Sprintf("%s%d_%d", g.prefix, g.timestamp, i)
		tx := Transaction{
			Key:   key,
			Value: key, // Value is same as key for simplicity
		}
		txChan <- tx
	}
	close(txChan)
}

// GenerateOne creates a single transaction with a unique key
func (g *Generator) GenerateOne(workerID, seq int) Transaction {
	key := fmt.Sprintf("%s%d_w%d_%d", g.prefix, g.timestamp, workerID, seq)
	return Transaction{
		Key:   key,
		Value: key,
	}
}
