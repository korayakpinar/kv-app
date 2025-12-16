#!/bin/bash
# Reset state, build and start the KVStore chain

set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_DIR="$(dirname "$SCRIPT_DIR")"
CMT_HOME="/tmp/cometbft-home"

echo "🚀 CometBFT KVStore - Start Chain"
echo "=================================="

# Check if home exists
if [ ! -d "$CMT_HOME" ]; then
    echo "❌ CometBFT home not found at $CMT_HOME"
    echo "   Run ./scripts/init.sh first"
    exit 1
fi

# Reset state
echo "🗑️  Resetting chain state..."
rm -rf "$CMT_HOME/badger"
go run github.com/cometbft/cometbft/cmd/cometbft@v0.38.0 unsafe-reset-all --home "$CMT_HOME"
echo "✅ State reset complete"

# Build the chain
echo ""
echo "🔨 Building kvstore..."
cd "$PROJECT_DIR"
go build -o kvstore
echo "✅ Build complete"

# Start the chain
echo ""
echo "🚀 Starting chain..."
echo "   Home: $CMT_HOME"
echo "   RPC:  http://localhost:26657"
echo ""
echo "Press Ctrl+C to stop"
echo "=================================="
echo ""

exec ./kvstore --cmt-home "$CMT_HOME"

