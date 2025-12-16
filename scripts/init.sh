#!/bin/bash
# Initialize CometBFT home directory and copy config files

set -e

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_DIR="$(dirname "$SCRIPT_DIR")"
CMT_HOME="/tmp/cometbft-home"

echo "🔧 CometBFT KVStore - Initialize"
echo "================================"

# Check if home directory exists
if [ -d "$CMT_HOME" ]; then
    echo "✅ CometBFT home already exists at $CMT_HOME"
else
    echo "📦 Creating CometBFT home directory..."
    go run github.com/cometbft/cometbft/cmd/cometbft@v0.38.0 init --home "$CMT_HOME"
    echo "✅ CometBFT home created at $CMT_HOME"
fi

# Copy config files if config directory exists in project
if [ -d "$PROJECT_DIR/config" ]; then
    echo "📋 Copying config files from $PROJECT_DIR/config..."
    cp -v "$PROJECT_DIR/config/"* "$CMT_HOME/config/" 2>/dev/null || true
    echo "✅ Config files copied"
else
    echo "⚠️  No config directory found in project, using defaults"
fi

echo ""
echo "🎉 Initialization complete!"
echo "   Home: $CMT_HOME"
echo ""
echo "Next steps:"
echo "   ./scripts/start.sh    - Start the chain"

