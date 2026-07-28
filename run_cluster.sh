#!/bin/bash

# Ctrl+C が押されたら起動したすべてのバックグラウンドプロセスを終了する設定
trap 'echo "Stopping all nodes..."; kill 0' EXIT

BOOTSTRAP_ID="30f795a4e3584ff1ed90d16720b0ba1a431e8d58257335a709ace83ec33b23ef"
RELAY_URL="http://[::1]:3340"
NODE_COUNT=50 # 起動したい一般ノードの数

echo ">> Starting Bootstrap Node (ID: 0)..."
./target/debug/iroh_metaverse bootstrap &
sleep 1 # Bootstrapノードの初期化を待機

echo ">> Starting $NODE_COUNT Client Nodes..."
for i in $(seq 1 $NODE_COUNT); do
    ./target/debug/iroh_metaverse node --id "$i" &
    sleep 0.2
done

echo ">> All nodes started. Press Ctrl+C to stop all."
wait

#node --id 0 --relay-url "$RELAY_URL"
#--bootstrap-id "$BOOTSTRAP_ID" --relay-url "$RELAY_URL"