use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::mpsc;
use iroh::{Endpoint, RelayMode, RelayUrl};
use rand::Rng;



// 別のモジュール（ルート経由）から構造体やトレイトを引っ張ってくる
use crate::node::MeshNode;
use crate::transport::NetworkTransport;
use crate::transport::mock::MockTransport;
use crate::transport::iroh::{IrohTransport,ALPN};


// ==========================================
// 1. モードを定義するEnum（外部から使うので pub）
// ==========================================
pub enum NetworkMode {
    Mock,
    Iroh,
}

static IROH_NODENUM: usize = 3;
static MOCK_NODENUM: usize = 100;
// ==========================================
// 2. メインから最初に呼ばれるディスパッチャ関数
// ==========================================
pub async fn start_simulation(mode: NetworkMode) -> anyhow::Result<()> {
    match mode {
        NetworkMode::Mock => {
            let (nodes, nodes_info) = setup_mock(MOCK_NODENUM).await;
            run_simulation(nodes, nodes_info).await;
        }
        NetworkMode::Iroh => {
            let (nodes, nodes_info) = setup_iroh(IROH_NODENUM).await?;
            run_simulation(nodes, nodes_info).await;
        }
    }
    println!("すべての処理が正常に完了しました！");
    Ok(())
}

// ==========================================
// 3. 内部ヘルパー関数（ファイル内だけで使うなら pub は不要）
// ==========================================

async fn run_simulation<T: NetworkTransport + Send + 'static>(nodes: Vec<MeshNode<T>>, all_nodes_info: Vec<(usize,f32,f32)>) {
    let mut tasks = vec![];
    for node in nodes {
        let nodes_info_clone = all_nodes_info.clone();
        let task = tokio::spawn(async move {
            node.start_server();
            node.run_client(nodes_info_clone).await;
        });
        tasks.push(task);
    }
    for task in tasks {
        let _ = task.await;
    }
}

async fn setup_mock(node_count: usize) -> (Vec<MeshNode<MockTransport>>, Vec<(usize, f32, f32)>) {
    println!(">> [Mockモード] インメモリで{}ノードをセットアップします...", node_count);
    let unity_socket = Arc::new(std::net::UdpSocket::bind("0.0.0.0:0").unwrap());

    let mut nodes = vec![];
    let mut all_ids = vec![];
    let mut all_nodes_info = vec![]; // 修正：IDと初期座標を格納するリスト
    let mut receivers = HashMap::new();
    let mut all_senders = HashMap::new();

    // 先に全ノードの初期位置を決定しておく
    for i in 0..node_count {
        let (tx, rx) = mpsc::channel(100);
        receivers.insert(i, rx);
        all_senders.insert(i, tx);

        // 各ノードの初期位置をランダムに割り振る（node.rsの初期範囲に合わせて-50〜50）
        let init_x = rand::thread_rng().gen_range(-50.0..50.0);
        let init_z = rand::thread_rng().gen_range(-50.0..50.0);
        all_nodes_info.push((i, init_x, init_z));
    }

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
        //all_nodes_info.push(nodes);
    }
    (nodes, all_nodes_info)
}

async fn setup_iroh(node_count: usize) -> anyhow::Result<(Vec<MeshNode<IrohTransport>>, Vec<usize>)> {
    println!(">> [Irohモード] QUICネットワークで{}ノードをセットアップします...", node_count);
    let unity_socket = Arc::new(std::net::UdpSocket::bind("0.0.0.0:0").unwrap());

    let mut nodes = vec![];
    let mut all_ids = vec![];
    let relay_url: RelayUrl = "http://[::1]:3340".parse()?;
    
    let mut endpoints = vec![];
    let mut peer_map = HashMap::new();

        // 先に全ノードの初期位置を決定
    for i in 0..node_count {
        let (tx, rx) = mpsc::channel(100);
        receivers.insert(i, rx);
        all_senders.insert(i, tx);

        // 各ノードの初期位置をランダムに割り振る（node.rsの初期範囲に合わせて-50〜50）
        let init_x = rand::thread_rng().gen_range(-50.0..50.0);
        let init_z = rand::thread_rng().gen_range(-50.0..50.0);
        all_nodes_info.push((i, init_x, init_z));
    }

    for i in 0..node_count {
        let ep = Endpoint::builder(iroh::endpoint::presets::N0)
            //.relay_mode(RelayMode::custom([relay_url.clone()]))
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
    Ok((nodes, all_nodes_info))
}