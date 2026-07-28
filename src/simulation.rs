use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::mpsc;
use iroh::{Endpoint, RelayMode, RelayUrl, SecretKey, EndpointId};

// 別のモジュール（ルート経由）から構造体やトレイトを引っ張ってくる
use crate::node::{MeshNode, ControlMessage, PeerInfo};
use crate::transport::NetworkTransport;
use crate::transport::mock::MockTransport;
use crate::transport::iroh::{IrohTransport,ALPN};

use rand::Rng;
use tokio::sync::RwLock;
use rand::seq::SliceRandom;
use std::str::FromStr;
use url::Url;

// ==========================================
// 1. モードを定義するEnum（外部から使うので pub）
// ==========================================
pub enum NetworkMode {
    Mock,
    Iroh,
}

static IROH_NODENUM: usize = 30;
static MOCK_NODENUM: usize = 500;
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

    let node_count = all_ids.len();
    let k = ((node_count as f32).ln().ceil() as usize).max(1);
    for node in sim_nodes {
        let node_id = node.idx;
        let mut rng = rand::thread_rng();
        let mut candidate_ids: Vec<usize> = all_ids.iter().cloned().filter(|&id| id != node_id).collect();
        candidate_ids.shuffle(&mut rng);
        candidate_ids.truncate(k);

        //let all_ids_clone = all_ids.clone();
        let task = tokio::spawn(async move {
            node.start_server();
            node.run_client(candidate_ids).await;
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
    //let peer_map_arc = Arc::new(peer_map);

    for (i, ep) in endpoints.into_iter().enumerate() {
        let transport = IrohTransport::new(ep, peer_map.clone()).await?;
        nodes.push(MeshNode::new(i, transport,unity_socket.clone()));
        all_ids.push(i);
    }
    Ok((nodes, all_ids))
}














/// 【Step 4】Bootstrap (ノード紹介専用) サーバー起動関数
pub async fn start_bootstrap_node(node_id: usize, relay_url_str: &str) -> anyhow::Result<()> {
    //let relay_url = Url::parse(relay_url_str)?;
    let relay_url: RelayUrl = relay_url_str.parse()?;
    let seed: [u8; 32] = *b"iroh_bootstrap_node_secret_key!!"; // 32バイト固定値
    let secret_key = SecretKey::from(seed);
    //let secret_key = SecretKey::generate();

    let endpoint = Endpoint::builder(iroh::endpoint::presets::N0)
        .secret_key(secret_key)
        .relay_mode(RelayMode::custom([relay_url.clone()]))
        .alpns(vec![ALPN.to_vec()])
        .bind()
        .await?;

    let my_endpoint_id = endpoint.id().to_string();
    println!(">> [Bootstrap Discovery Server] 起動完了. ID: {}, EndpointId: {}", node_id, my_endpoint_id);

    // 参加ノードのレジストリ (usize -> EndpointId)
    let registry: Arc<RwLock<HashMap<usize, String>>> = Arc::new(RwLock::new(HashMap::new()));
    let peer_map = HashMap::new();
    let mut transport = IrohTransport::new(endpoint, peer_map).await?;

    while let Some((_from_idx, msg_str)) = transport.receive_message().await {
        if let Ok(ControlMessage::JoinRequest { id, endpoint_id }) = serde_json::from_str(&msg_str) {
            println!(">> [Bootstrap] 新規ノード参入要求を受信: Node {} ({})", id, endpoint_id);

            // 1. 相手の通信用 EndpointId をトランスポート層へ動的登録 (レスポンス送出に必須)
            let _ = transport.register_peer(id, &endpoint_id).await;

            // 2. log2(N) ノードのランダム抽出
            let peers_to_send = {
                let mut reg = registry.write().await;
                let total_nodes = reg.len();

                let mut candidates: Vec<PeerInfo> = reg
                    .iter()
                    .filter(|(registered_id, _)| **registered_id != id && **registered_id != node_id)
                    .map(|(&registered_id, ep)| PeerInfo {
                        id: registered_id,
                        endpoint_id: ep.clone(),
                    })
                    .collect();

                // 新規ノードをレジストリへ追加
                reg.insert(id, endpoint_id);

                // k = max(1, ceil(log2(N)))
                let k = (total_nodes as f32).log2().ceil() as usize;
                let sample_size = k.max(1).min(candidates.len());

                let mut rng = rand::thread_rng();
                candidates.shuffle(&mut rng);
                candidates.truncate(sample_size);

                candidates
            };

            // 3. JoinResponse パケットの送信
            let response_msg = ControlMessage::JoinResponse { peers: peers_to_send };
            if let Ok(json) = serde_json::to_string(&response_msg) {
                let _ = transport.send_message(id, json).await;
            }
        }
    }

    Ok(())
}

/// 【Step 4】一般クライアントノードの起動関数
pub async fn start_single_node(
    node_id: usize,
    relay_url_str: &str,
    bootstrap_endpoint_id: Option<&str>,
) -> anyhow::Result<()> {
    //let relay_url = RelayUrl::parse(relay_url_str)?;
    let relay_url: RelayUrl = relay_url_str.parse()?;
    let secret_key = SecretKey::generate();

    let endpoint = Endpoint::builder(iroh::endpoint::presets::N0)
        .secret_key(secret_key)
        .relay_mode(RelayMode::custom([relay_url.clone()]))
        .alpns(vec![ALPN.to_vec()])
        .bind()
        .await?;

    let my_endpoint_id = endpoint.id().to_string();
    println!(">> [Single Node] 起動完了 [ID: {}] EndpointId: {}", node_id, my_endpoint_id);

    let mut peer_map = HashMap::new();
    peer_map.insert(node_id, endpoint.id());

    let bootstrap_node_id = 0;
    let mut initial_ids = Vec::new();

    if let Some(bs_id_str) = bootstrap_endpoint_id {
        if let Ok(bs_endpoint_id) = EndpointId::from_str(bs_id_str) {
            peer_map.insert(bootstrap_node_id, bs_endpoint_id);
            initial_ids.push(bootstrap_node_id);
            println!(">> [Single Node] Bootstrap ノードを初期登録: Node 0 ({})", bs_endpoint_id);
        } else {
            eprintln!(">> [エラー] 不正な bootstrap_id が指定されました: {}", bs_id_str);
        }
    }
    let unity_socket = Arc::new(std::net::UdpSocket::bind("0.0.0.0:0").unwrap());

    let transport = IrohTransport::new(endpoint, peer_map).await?;
    let node = MeshNode::new(node_id, transport.clone(),unity_socket.clone());

    // 受信タスクを開始
    node.start_server();

    // Bootstrap ノードへ JoinRequest を送信
    if let Some(_bs_id_str) = bootstrap_endpoint_id {
        let join_req = ControlMessage::JoinRequest {
            id: node_id,
            endpoint_id: my_endpoint_id,
        };
        if let Ok(json) = serde_json::to_string(&join_req) {
            println!(">> [Single Node] Bootstrap ノードへ JoinRequest を送信します...");
            // エラー結果を出力するように修正
            if let Err(e) = transport.send_message(bootstrap_node_id, json).await {
                eprintln!(">> [エラー] JoinRequest 送信失敗: {:?}", e);
            }
        }
    }

    println!(">> [Single Node] クライアントループを開始します...");
    node.run_client(initial_ids).await;

    println!(">> プロセス完了。Endpoint のシャットダウン処理を開始します...");
    let _ = node.transport.close().await;
    
    Ok(())
}