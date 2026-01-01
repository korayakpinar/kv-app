#!/bin/bash
# Build the benchmark tool and show usage information

set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_DIR="$(dirname "$SCRIPT_DIR")"
BENCHMARK_DIR="$PROJECT_DIR/benchmark"

echo "🔧 CometBFT KVStore - Benchmark Tool"
echo "====================================="

# Build benchmark tool
echo "🔨 Building benchmark tool..."
cd "$PROJECT_DIR"
go build -o build/kvbench ./cmd/benchmark
echo "✅ Build complete: $PROJECT_DIR/build/kvbench"

echo ""
echo "====================================="
echo "📊 Benchmark Tool Usage"
echo "====================================="
echo ""
echo "Basic usage:"
echo "  ./build/kvbench"
echo ""
echo "Parameters:"
echo "  -n <int>          Total transactions to send (default: 10000)"
echo "  -workers <int>    Parallel workers/goroutines (default: 100)"
echo "  -endpoint <url>   CometBFT RPC endpoint (default: http://localhost:26657)"
echo "  -broadcast <mode> Broadcast mode: async, sync, commit (default: async)"
echo "  -rate <int>       Max tx/s rate limit, 0=unlimited (default: 0)"
echo "  -prefix <string>  Key prefix for collision prevention (default: bench_)"
echo "  -output <file>    JSON output file (default: benchmark_results.json)"
echo ""
echo "Examples:"
echo "  # Quick test with 1000 transactions"
echo "  ./build/kvbench -n 1000 -workers 50"

echo ""
echo "  # Heavy load test"
echo "  ./build/kvbench -n 50000 -workers 200"

echo ""
echo "  # Custom RPC (High Performance)"
echo "  ./build/kvbench -n 50000 --rpc"

echo ""
echo "  # Rate-limited test (prevent mempool overflow)"
echo "  ./build/kvbench -n 10000 -workers 100 -rate 5000"

echo ""
echo "  # Use sync mode for guaranteed mempool acceptance"
echo "  ./build/kvbench -n 5000 -workers 50 -broadcast sync"
echo ""
echo "====================================="
echo "📈 Output"
echo "====================================="
echo ""
echo "The tool provides:"
echo "  • Tool TPS: How fast the benchmark sends transactions"
echo "  • Chain TPS: Actual blockchain throughput (from block analysis)"
echo "  • Latency percentiles: p50, p95, p99"
echo "  • Block details: TX count and timestamps per block"
echo ""
echo "Results are saved to JSON for further analysis."
echo ""

