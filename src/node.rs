//nodeは、そのノード単体を意味して、peerは、そのノードの仲間ノードを意味することとする。

use std::thread::current;
use std::time::Duration;
use tokio::time::sleep;
use rand::Rng;
//Unityでの可視化
use std::net::UdpSocket;
use std::sync::{Arc, RwLock};
use serde::{Serialize,Deserialize};

use std::collections::HashMap;
use std::time::Instant;

use crate::transport::NetworkTransport;



#[derive(Serialize, Deserialize, Clone, Debug)]
struct NodeState{
    id: usize,
    x: f32,
    z: f32,
    connected_peerids: Vec<usize>,//現在つながっているノードIDのリスト
}

// 受信タスクと送信タスクで共有する「自分の脳内にある世界地図」
pub struct NodeSharedState{
    // 自分が認知している全てのノードの情報をフラットに格納
    pub known_peers: HashMap<usize,NodeState>
}

impl NodeSharedState{
    pub fn new() -> Self{
        Self { known_peers: HashMap::new() }
    }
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
            shared_state: Arc::new(RwLock::new(NodeSharedState::new()))//空のマップで初期化
        }
    }

    pub fn start_server(&self){
        let mut transport = self.transport.clone();
        let state_clone = self.shared_state.clone();
        let _node_idx = self.idx;

        tokio::spawn(async move{
            while let Some((_from_id,msg)) = transport.receive_message().await{
                // unwrap() をやめて、パース成功時のみ処理（異常なデータでサーバーが死ぬのを防ぐ）
                if let Ok(incoming_state) = serde_json::from_str::<NodeState>(&msg) {
                    
                    // ロックを取得して辞書を更新
                    if let Ok(mut state) = state_clone.write() {
                        
                        // ① まず、送ってきた本人の「本当の最新情報」を上書き保存する
                        let sender_id = incoming_state.id;
                        let sender_x = incoming_state.x;
                        let sender_z = incoming_state.z;
                        let senders_connections = incoming_state.connected_peerids.clone();
                        
                        state.known_peers.insert(sender_id, incoming_state);

                        // ② ゴシップ伝播：相手の接続先リストを見て、自分の知らない人がいたら「仮登録」する
                        for peer_id in senders_connections {
                            if peer_id == _node_idx { continue; } // 自分自身は登録しない

                            if !state.known_peers.contains_key(&peer_id) {
                                // 知らないIDを発見！座標(0,0)のダミーデータとして電話帳に追加する
                                // こうすることで、次回のrun_clientでこちらから通信を試みるようになる
                                state.known_peers.insert(peer_id, NodeState {
                                    id: peer_id,
                                    x: sender_x,
                                    z: sender_z,
                                    connected_peerids: vec![],
                                });
                                // println!("Node {} discovered new Node {} via Gossip!", _node_idx, peer_id);
                            }
                        }
                    }
                }
                
            }
        });
    }

    pub async fn run_client(&self,initial_ids: Vec<usize>){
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
            let mut current_connected_peerids = Vec::new();

            for (peer_id, peer_info) in &known_peers {
                let dx = x - peer_info.x;
                let dz = z - peer_info.z;
                let distance = (dx * dx + dz * dz).sqrt();

                // 例: 半径20以内にいるノードとだけ接続を維持する (AoIの概念)
                if distance < 20.0 {
                    current_connected_peerids.push(*peer_id);
                }
            }

            if current_connected_peerids.is_empty(){
                let randid = rand::thread_rng().gen_range(0..100);
                if initial_ids[randid] != self.idx{
                    current_connected_peerids.push(initial_ids[randid]);
                }
            }

            //スモールワールドネットワーク。分離してそうなら、ランダムにノードをつなぐ。クラスター分離対策
            if current_connected_peerids.len() < 3{
                let randid = rand::thread_rng().gen_range(0..100);
                if initial_ids[randid] != self.idx{
                    current_connected_peerids.push(initial_ids[randid]);
                }
            }
            // ③ その先のノード情報を知りたい場合のアクセス方法 (入れ子になっていないので安全！)
            for peer_id in &current_connected_peerids {
                if let Some(peer_info) = known_peers.get(peer_id) {
                    for further_peer_id in &peer_info.connected_peerids {
                        // 更に先のノードの情報も、フラットなマップから安全に引ける
                        if let Some(further_peer_info) = known_peers.get(further_peer_id) {
                            // 距離などを計算できる
                        }else{
                            //known_peers.insert(*further_peer_id, v)//ただのコピーなのでここで増やしても無意味
                        }
                    }
                }
            }

            //自分の状態を設定する。
            let mynode_state = NodeState {
                id: self.idx,
                x,
                z,
                connected_peerids: current_connected_peerids.clone(),//次のところでエラーになるのでclone
            };


            //★ここでは全ノードのidをあらかじめ知っている前提。これを崩したい。
            //保存すれば、current_connectionsが使えそう。
            //for peer_id in &current_connected_peerids{
                //if *peer_id==self.idx {continue;}
                //if *peer_id%2==0 {continue;}

                //current_connections.push(*peer_id);
                //let coordinate_msg = format!("node {} at (1,0,{})", self.idx, self.idx);

                //let _ = self.transport.send_message(*peer_id, coordinate_msg).await;
            //}

            
            
            // 3. Unityへ現在の自分の状態をJSONで送信
            if let Ok(json) = serde_json::to_string(&mynode_state) {
                println!("Node {} is sending to Unity with connections: {}", self.idx, mynode_state.connected_peerids.len());
                for peer_id in &current_connected_peerids{
                    if *peer_id==self.idx {continue;}
                    let _ = self.transport.send_message(*peer_id, json.clone()).await;
                }
                // ポート8080で待ち受けるUnityへパケットを投げる
                let _ = self.unity_socket.send_to(json.as_bytes(), "127.0.0.1:8080");
                
            }

            sleep(Duration::from_millis(100)).await;
        }
    }

    fn send_json_to_unity(id: usize, x: f32, z: f32, current_connections: Vec<usize>){
        
    }
}
