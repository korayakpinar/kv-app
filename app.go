package main

import (
	"bytes"
	"context"
	"runtime"
	"sync"

	abcitypes "github.com/cometbft/cometbft/abci/types"
	"github.com/dgraph-io/badger/v3"
)

// parsedTx holds pre-parsed transaction data
type parsedTx struct {
	key   []byte
	value []byte
	valid bool
}

type KVStoreApplication struct {
	db           *badger.DB
	onGoingBlock *badger.WriteBatch
}

var _ abcitypes.Application = (*KVStoreApplication)(nil)

func NewKVStoreApplication(db *badger.DB) *KVStoreApplication {
	return &KVStoreApplication{db: db}
}

func (app *KVStoreApplication) Info(_ context.Context, info *abcitypes.RequestInfo) (*abcitypes.ResponseInfo, error) {
	return &abcitypes.ResponseInfo{}, nil
}

func (app *KVStoreApplication) Query(_ context.Context, req *abcitypes.RequestQuery) (*abcitypes.ResponseQuery, error) {
	resp := abcitypes.ResponseQuery{Key: req.Data}

	dbErr := app.db.View(func(txn *badger.Txn) error {
		item, err := txn.Get(req.Data)
		if err != nil {
			if err != badger.ErrKeyNotFound {
				return err
			}
			resp.Log = "key does not exist"
			return nil
		}

		return item.Value(func(val []byte) error {
			resp.Log = "exists"
			resp.Value = val
			return nil
		})
	})
	if dbErr != nil {
		return &abcitypes.ResponseQuery{Log: "error reading database"}, nil
	}
	return &resp, nil
}

func (app *KVStoreApplication) CheckTx(_ context.Context, check *abcitypes.RequestCheckTx) (*abcitypes.ResponseCheckTx, error) {
	code := app.isValid(check.Tx)
	return &abcitypes.ResponseCheckTx{Code: code}, nil
}

func (app *KVStoreApplication) InitChain(_ context.Context, chain *abcitypes.RequestInitChain) (*abcitypes.ResponseInitChain, error) {
	return &abcitypes.ResponseInitChain{}, nil
}

func (app *KVStoreApplication) PrepareProposal(_ context.Context, proposal *abcitypes.RequestPrepareProposal) (*abcitypes.ResponsePrepareProposal, error) {
	return &abcitypes.ResponsePrepareProposal{Txs: proposal.Txs}, nil
}

func (app *KVStoreApplication) ProcessProposal(_ context.Context, proposal *abcitypes.RequestProcessProposal) (*abcitypes.ResponseProcessProposal, error) {
	return &abcitypes.ResponseProcessProposal{Status: abcitypes.ResponseProcessProposal_ACCEPT}, nil
}

func (app *KVStoreApplication) FinalizeBlock(_ context.Context, req *abcitypes.RequestFinalizeBlock) (*abcitypes.ResponseFinalizeBlock, error) {
	numTxs := len(req.Txs)
	if numTxs == 0 {
		return &abcitypes.ResponseFinalizeBlock{}, nil
	}

	// Pre-allocate results and parsed transactions
	results := make([]*abcitypes.ExecTxResult, numTxs)
	parsed := make([]parsedTx, numTxs)

	// Parallel parsing phase - use all CPU cores
	numWorkers := runtime.NumCPU()
	if numWorkers > numTxs {
		numWorkers = numTxs
	}

	var wg sync.WaitGroup
	chunkSize := (numTxs + numWorkers - 1) / numWorkers

	for w := 0; w < numWorkers; w++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			start := workerID * chunkSize
			end := start + chunkSize
			if end > numTxs {
				end = numTxs
			}

			for i := start; i < end; i++ {
				tx := req.Txs[i]
				// Parse key=value format
				idx := bytes.IndexByte(tx, '=')
				if idx > 0 && idx < len(tx)-1 {
					parsed[i] = parsedTx{
						key:   tx[:idx],
						value: tx[idx+1:],
						valid: true,
					}
				}
			}
		}(w)
	}
	wg.Wait()

	// Sequential write phase using WriteBatch for better performance
	app.onGoingBlock = app.db.NewWriteBatch()

	for i := 0; i < numTxs; i++ {
		if parsed[i].valid {
			// WriteBatch.Set is much faster than Transaction.Set
			if err := app.onGoingBlock.Set(parsed[i].key, parsed[i].value); err != nil {
				results[i] = &abcitypes.ExecTxResult{Code: 2}
				continue
			}
			results[i] = &abcitypes.ExecTxResult{Code: 0}
		} else {
			results[i] = &abcitypes.ExecTxResult{Code: 1}
		}
	}

	return &abcitypes.ResponseFinalizeBlock{
		TxResults: results,
	}, nil
}

func (app *KVStoreApplication) Commit(_ context.Context, commit *abcitypes.RequestCommit) (*abcitypes.ResponseCommit, error) {
	if app.onGoingBlock == nil {
		return &abcitypes.ResponseCommit{}, nil
	}
	err := app.onGoingBlock.Flush()
	app.onGoingBlock = nil
	return &abcitypes.ResponseCommit{}, err
}

func (app *KVStoreApplication) ListSnapshots(_ context.Context, snapshots *abcitypes.RequestListSnapshots) (*abcitypes.ResponseListSnapshots, error) {
	return &abcitypes.ResponseListSnapshots{}, nil
}

func (app *KVStoreApplication) OfferSnapshot(_ context.Context, snapshot *abcitypes.RequestOfferSnapshot) (*abcitypes.ResponseOfferSnapshot, error) {
	return &abcitypes.ResponseOfferSnapshot{}, nil
}

func (app *KVStoreApplication) LoadSnapshotChunk(_ context.Context, chunk *abcitypes.RequestLoadSnapshotChunk) (*abcitypes.ResponseLoadSnapshotChunk, error) {
	return &abcitypes.ResponseLoadSnapshotChunk{}, nil
}

func (app *KVStoreApplication) ApplySnapshotChunk(_ context.Context, chunk *abcitypes.RequestApplySnapshotChunk) (*abcitypes.ResponseApplySnapshotChunk, error) {
	return &abcitypes.ResponseApplySnapshotChunk{Result: abcitypes.ResponseApplySnapshotChunk_ACCEPT}, nil
}

func (app KVStoreApplication) ExtendVote(_ context.Context, extend *abcitypes.RequestExtendVote) (*abcitypes.ResponseExtendVote, error) {
	return &abcitypes.ResponseExtendVote{}, nil
}

func (app *KVStoreApplication) VerifyVoteExtension(_ context.Context, verify *abcitypes.RequestVerifyVoteExtension) (*abcitypes.ResponseVerifyVoteExtension, error) {
	return &abcitypes.ResponseVerifyVoteExtension{}, nil
}

func (app *KVStoreApplication) isValid(tx []byte) uint32 {
	// Fast validation using IndexByte instead of Split
	idx := bytes.IndexByte(tx, '=')
	if idx <= 0 || idx >= len(tx)-1 {
		return 1
	}
	return 0
}
