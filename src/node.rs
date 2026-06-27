use std::time::Duration;
use tokio::time::sleep;
use rand::Rng;
//Unityでの可視化
use std::net::UdpSocket;
use std::sync::{Arc, RwLock};
use serde::Serialize;

use std::collections::HashMap;
use std::time::Instant;

use crate::transport::NetworkTransport;

//1つのノードの最新状態
#[derive(Clone,Debug)]
pub struct PeerInfo{
    pub id: usize,
    pub x: f32,
    pub z: f32,
    pub connected_peers: Vec<usize>,
    // 以下はP2Pネットワークの安定稼働のために必要になるメタデータ
    //pub hop_count: u32,              // 自分から何ホップ離れた情報か（0なら直接接続）
    //pub last_updated: Instant,       // 最後に情報を受信した時刻（古い情報を破棄するため）
}

// 受信タスクと送信タスクで共有する「自分の脳内にある世界地図」
pub struct NodeSharedState{
    // 自分が認知している全てのノードの情報をフラットに格納
    pub known_peers: HashMap<usize,PeerInfo>
}

impl NodeSharedState{
    pub fn new() -> Self{
        Self { known_peers: HashMap::new() }
    }
}

#[derive(Serialize)]
struct NodeState{
    id: usize,
    x: f32,
    z: f32,
    connections: Vec<usize>,//現在つながっているノードIDのリスト
}

//各ノードの状態を示す。一つのノードが保有する変数なども格納し、implの関数間で共有できる。
#[derive(Clone)]
pub struct MeshNode<T: NetworkTransport>{
    pub idx: usize,
    pub transport: T,
    pub unity_socket: Arc<UdpSocket>,//Unity送信用のソケットを追加
    // ★追加: 受信タスクと送信タスクで共有する状態
    pub shared_state: Arc<RwLock<NodeSharedState>>
}

impl<T: NetworkTransport> MeshNode<T>{
    pub fn new(idx: usize,transport: T,unity_socket: Arc<UdpSocket>) -> Self{
        Self{
            idx,
            transport,
            unity_socket,
            shared_state: Arc::new(RwLock::new(NodeSharedState::new()))
        }
    }

    pub fn start_server(&self){
        let mut transport = self.transport.clone();
        let state_clone = self.shared_state.clone();
        let _node_idx = self.idx;

        tokio::spawn(async move{
            while let Some((_from_id,_msg)) = transport.receive_message().await{
                //println!("[受信] ノード{} が ノード{} から受信: {}", node_idx, from_id, msg);
                // 仮にmsgがJSONでパースできたとする (serde_json::from_str など)
                // 例: let incoming_state: NodeState = serde_json::from_str(&msg).unwrap();
                
                // ロックを取得して辞書を更新
                if let Ok(mut state) = state_clone.write() {
                    // ここで「新しく知ったノード」や「情報が新しい場合のみ」上書きする
                    // （※実際のコードでは、incoming_stateの情報をPeerInfoに変換して格納します）
                    /*
                    state.known_peers.insert(incoming_state.id, PeerInfo {
                        id: incoming_state.id,
                        x: incoming_state.x,
                        z: incoming_state.z,
                        connected_peers: incoming_state.connections,
                        //hop_count: 1, // 直接受け取ったので1ホップ
                        //last_updated: Instant::now(),
                    });
                    */
                }
            }
        });
    }

    pub async fn run_client(&self,all_ids: Vec<usize>){
        //自分の座標をランダムに決定。
        let mut x:f32 = rand::thread_rng().gen_range(-50.0..50.0);
        let mut z:f32 = rand::thread_rng().gen_range(-50.0..50.0);

        //100ステップのシミュレーション 最終的にはwhileで、明示的な終了まで処理を続ける
        for _ in 0..100{
            x += rand::thread_rng().gen_range(-0.5..0.5);
            z += rand::thread_rng().gen_range(-0.5..0.5);

            // ① 自分の脳内地図を読み込む（リードロック）
            let known_peers = {
                let state = self.shared_state.read().unwrap();
                state.known_peers.clone() // 計算用にクローンするか、ロック範囲内で計算
            };

            //舞フレームの接続先は、毎回リセット。効率悪そう。保存、更新にしたい。
            //gossipするのに、相手の接続先がわかるので、これも互いに送りあえばいい。
            let mut current_connections = Vec::new();

            for (peer_id, peer_info) in &known_peers {
                let dx = x - peer_info.x;
                let dz = z - peer_info.z;
                let distance = (dx * dx + dz * dz).sqrt();

                // 例: 半径20以内にいるノードとだけ接続を維持する (AoIの概念)
                if distance < 20.0 {
                    current_connections.push(*peer_id);
                }
            }
            // ③ その先のノード情報を知りたい場合のアクセス方法 (入れ子になっていないので安全！)
            for peer_id in &current_connections {
                if let Some(peer_info) = known_peers.get(peer_id) {
                    for further_peer_id in &peer_info.connected_peers {
                        // 更に先のノードの情報も、フラットなマップから安全に引ける
                        if let Some(further_peer_info) = known_peers.get(further_peer_id) {
                            // 距離などを計算できる
                        }
                    }
                }
            }

            // //★ここでは全ノードのidをあらかじめ知っている前提。これを崩したい。
            // //保存すれば、current_connectionsが使えそう。
            // for peer_id in &all_ids{
            //     if *peer_id==self.idx {continue;}
            //     if *peer_id%2==0 {continue;}

            //     current_connections.push(*peer_id);
            //     let coordinate_msg = format!("node {} at (1,0,{})", self.idx, self.idx);

            //     let _ = self.transport.send_message(*peer_id, coordinate_msg).await;
            // }

            // 3. Unityへ現在の自分の状態をJSONで送信
            let state = NodeState {
                id: self.idx,
                x,
                z,
                connections: current_connections,
            };
            
            if let Ok(json) = serde_json::to_string(&state) {
                // ポート8080で待ち受けるUnityへパケットを投げる
                let _ = self.unity_socket.send_to(json.as_bytes(), "127.0.0.1:8080");
            }

            sleep(Duration::from_millis(100)).await;
        }
    }

    fn send_json_to_unity(id: usize, x: f32, z: f32, current_connections: Vec<usize>){
        
    }
}
