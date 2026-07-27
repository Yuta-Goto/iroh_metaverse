use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::mpsc;
use iroh::{Endpoint, RelayMode, RelayUrl};

// 別のモジュール（ルート経由）から構造体やトレイトを引っ張ってくる
use crate::node::MeshNode;
use crate::transport::NetworkTransport;
use crate::transport::mock::MockTransport;
use crate::transport::iroh::{IrohTransport,ALPN};

use rand::Rng;

// ==========================================
// 1. モードを定義するEnum（外部から使うので pub）
// ==========================================
pub enum NetworkMode {
    Mock,
    Iroh,
}

static IROH_NODENUM: usize = 30;
static MOCK_NODENUM: usize = 200;
// ==========================================
// 2. メインから最初に呼ばれるディスパッチャ関数
// ==========================================
pub async fn start_simulation(mode: NetworkMode) -> anyhow::Result<()> {
    match mode {
        NetworkMode::Mock => {
            let (nodes, ids) = setup_mock(MOCK_NODENUM).await;
            run_simulation(nodes, ids).await;
        }
        NetworkMode::Iroh => {
            let (nodes, ids) = setup_iroh(IROH_NODENUM).await?;
            run_simulation(nodes, ids).await;
        }
    }
    println!("すべての処理が正常に完了しました！");
    Ok(())
}

// ==========================================
// 3. 内部ヘルパー関数（ファイル内だけで使うなら pub は不要）
// ==========================================

async fn run_simulation<T: NetworkTransport + Send + 'static>(nodes: Vec<MeshNode<T>>, all_ids: Vec<usize>) {
    let mut tasks = vec![];
    let sim_nodes = nodes.clone();
    for node in sim_nodes {
        let all_ids_clone = all_ids.clone();
        let task = tokio::spawn(async move {
            node.start_server();
            node.run_client(all_ids_clone).await;
        });
        tasks.push(task);
    }
    for task in tasks {
        let _ = task.await;
    }

    println!(">> 全タスク完了。Endpoint のシャットダウン処理を開始します...");

    // 全ノードの Endpoint を安全にクローズする
    for node in nodes {
        let _ = node.transport.close().await;
    }
}

async fn setup_mock(node_count: usize) -> (Vec<MeshNode<MockTransport>>, Vec<usize>) {
    println!(">> [Mockモード] インメモリで{}ノードをセットアップします...", node_count);
    let unity_socket = Arc::new(std::net::UdpSocket::bind("0.0.0.0:0").unwrap());

    let mut nodes = vec![];
    let mut all_ids = vec![];
    let mut receivers = HashMap::new();
    let mut all_senders = HashMap::new();

    for i in 0..node_count {
        let (tx, rx) = mpsc::channel(100);
        receivers.insert(i, rx);
        all_senders.insert(i, tx);
    }

    for i in 0..node_count {
        let rx = receivers.remove(&i).unwrap();
        let transport = MockTransport {
            my_id: i,
            receiver: Arc::new(tokio::sync::Mutex::new(rx)),
            senders: all_senders.clone(),
        };
        nodes.push(MeshNode::new(i, transport,unity_socket.clone()));
        all_ids.push(i);
    }
    
    (nodes, all_ids)
}

async fn setup_iroh(node_count: usize) -> anyhow::Result<(Vec<MeshNode<IrohTransport>>, Vec<usize>)> {
    println!(">> [Irohモード] QUICネットワークで{}ノードをセットアップします...", node_count);
    let unity_socket = Arc::new(std::net::UdpSocket::bind("0.0.0.0:0").unwrap());

    let mut nodes = vec![];
    let mut all_ids = vec![];
    let relay_url: RelayUrl = "http://[::1]:3340".parse()?;
    
    let mut endpoints = vec![];
    let mut peer_map = HashMap::new();

    for i in 0..node_count {
        let ep = Endpoint::builder(iroh::endpoint::presets::N0)
            .relay_mode(RelayMode::custom([relay_url.clone()]))
            .alpns(vec![ALPN.to_vec()])
            .bind().await?;
        peer_map.insert(i, ep.id());
        endpoints.push(ep);
    }
    let peer_map_arc = Arc::new(peer_map);

    for (i, ep) in endpoints.into_iter().enumerate() {
        let transport = IrohTransport::new(ep, peer_map_arc.clone()).await?;
        nodes.push(MeshNode::new(i, transport,unity_socket.clone()));
        all_ids.push(i);
    }
    Ok((nodes, all_ids))
}