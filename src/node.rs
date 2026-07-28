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

static OBSERVED_ID: usize = 1;

static SIMULATION_AREA_RADIUS: f32 = 100.0;//ノードを生成する半径
static SIMULATION_STEP: usize = 350;//シミュレーションする回数

// MeshNode に外部座標受信用の変数を保持させる（あるいは run_client 内で直接生成）
pub struct ExternalPos {
    pub x: f32,
    pub z: f32,
}

#[derive(Serialize,Deserialize,Clone,Debug)]
pub struct PeerInfo{
    pub id: usize,
    pub endpoint_id: String
}

#[derive(Serialize, Deserialize, Clone, Debug)]
struct NodeState{
    id: usize,
    pub endpoint_id: String, //追加：IrohのEndpointId用文字列
    x: f32,
    z: f32,
    connected_peers: Vec<PeerInfo>,//現在つながっているノードIDのリスト
}

/// Bootstrap サーバー制御用メッセージ
#[derive(Serialize, Deserialize, Clone, Debug)]
pub enum ControlMessage {
    JoinRequest {
        id: usize,
        endpoint_id: String,
    },
    JoinResponse {
        peers: Vec<PeerInfo>,
    },
}

// ★ 新設：自分の脳内だけで使う「記憶のレコード」
#[derive(Clone, Debug)]
pub struct PeerRecord {
    pub state: NodeState,       // 通信で受け取った生のデータ
    pub last_updated: Instant,  // 最後に情報を受け取った時刻
    pub needs_reply: bool, // 【追加】相手へ自ノードの状態を打ち返す必要があるか
}

// 受信タスクと送信タスクで共有する「自分の脳内にある世界地図」
pub struct NodeSharedState{
    // 自分が認知している全てのノードの情報をフラットに格納
    pub known_peers: HashMap<usize,PeerRecord>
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
                // A. Bootstrap からの応答 (ControlMessage) の処理(Mockなら動作しない)
                if let Ok(control_msg) = serde_json::from_str::<ControlMessage>(&msg) {
                    if let ControlMessage::JoinResponse { peers } = control_msg {
                        for peer in peers {
                            let _ = transport.register_peer(peer.id, &peer.endpoint_id).await;
                            if let Ok(mut state) = state_clone.write() {
                                if !state.known_peers.contains_key(&peer.id) {
                                    state.known_peers.insert(
                                        peer.id,
                                        PeerRecord {
                                            state: NodeState {
                                                id: peer.id,
                                                endpoint_id: peer.endpoint_id,
                                                x: 100010.0, // 未確認フラグ
                                                z: 100010.0,
                                                connected_peers: vec![],
                                            },
                                            last_updated: Instant::now(),
                                            needs_reply: false,//最初は10万なのでpingするからわざわざいらない
                                        },
                                    );
                                }
                            }
                        }
                    }
                    continue;
                }


                // B. 通常の位置情報パケット (NodeState) の処理
                // unwrap() をやめて、パース成功時のみ処理（異常なデータでサーバーが死ぬのを防ぐ）
                if let Ok(incoming_state) = serde_json::from_str::<NodeState>(&msg) {
                    // 相手のアドレスをトランスポート層へ自動登録
                    let _ = transport.register_peer(incoming_state.id, &incoming_state.endpoint_id).await;
                    // 2. ゴシップで取得した他ノードのアドレス登録（ロック取得前に .await）
                    for peer_info in &incoming_state.connected_peers {
                        if peer_info.id == _node_idx { continue; }
                        let _ = transport.register_peer(peer_info.id, &peer_info.endpoint_id).await;
                    }

                    // ロックを取得して辞書を更新
                    if let Ok(mut state) = state_clone.write() {
                        
                        // ① まず、送ってきた本人の「本当の最新情報」を上書き保存する
                        let sender_id = incoming_state.id;
                        let sender_x = incoming_state.x;
                        let sender_z = incoming_state.z;
                        let senders_connections = incoming_state.connected_peers.clone();

                        // 相手が未登録、あるいは未確認状態(100010.0)だった場合は返信フラグを立てる
                        //というよりむしろ、直接送ってきた相手かつ初対面ならしっかり返す。
                        let is_unconfirmed = state
                            .known_peers
                            .get(&sender_id)
                            .map(|r| r.state.x >= 100000.0)
                            .unwrap_or(true);
                        
                        state.known_peers.insert(sender_id, PeerRecord { state: incoming_state, last_updated: Instant::now(), needs_reply: is_unconfirmed });

                        // ② ゴシップ伝播：相手の接続先リストを見て、自分の知らない人がいたら「仮登録」する
                        for peer_info in senders_connections {
                            if peer_info.id == _node_idx { continue; } // 自分自身は登録しない
                            if !state.known_peers.contains_key(&peer_info.id) {
                                // 知らないIDを発見！座標(0,0)のダミーデータとして電話帳に追加する
                                // こうすることで、次回のrun_clientでこちらから通信を試みるようになる
                                state.known_peers.insert(peer_info.id, PeerRecord{state: NodeState {
                                    id: peer_info.id,
                                    endpoint_id: peer_info.endpoint_id,
                                    x: 100010.0,//一旦10万にして、これを未確認フラグとする
                                    z: 100010.0,
                                    connected_peers: vec![],
                                },last_updated: Instant::now(), needs_reply: false});//10万なのでどうせpingされる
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
        let area:f32 = SIMULATION_AREA_RADIUS;
        let mut x:f32 = rand::thread_rng().gen_range(-area..area);
        let mut z:f32 = rand::thread_rng().gen_range(-area..area);

        let external_pos = Arc::new(RwLock::new((x, z)));
        // Node 1 用のUDP受信タスク起動処理の例
        if self.idx == OBSERVED_ID {
            let external_pos_clone = external_pos.clone();

            // Unityからのキー操作等（"x,z" 形式の文字列など）を受けるソケット
            tokio::spawn(async move {
                if let Ok(socket) = tokio::net::UdpSocket::bind("0.0.0.0:9090").await {
                    let mut buf = [0u8; 128];
                    while let Ok((len, _)) = socket.recv_from(&mut buf).await {
                        if let Ok(msg) = std::str::from_utf8(&buf[..len]) {
                            // 例: "12.5,-3.4" という文字列をパース
                            //println!("Received raw: {}", msg);
                            let parts: Vec<&str> = msg.split(',').collect();
                            if parts.len() == 2 {
                                if let (Ok(px), Ok(pz)) = (parts[0].parse::<f32>(), parts[1].parse::<f32>()) {
                                    if let Ok(mut pos) = external_pos_clone.write() {
                                        *pos = (px, pz);
                                    }
                                }
                            }
                        }
                    }
                }
            });
        }

        let mut current_radius: f32 = 5.0;//最初は最小の幅から始める
        const MIN_RADIUS: f32 = 5.0;
        const MAX_RADIUS: f32 = 200.0;
        let mut expansion_multiplier: f32 = 1.0; // 拡大倍率変数
        const BASE_STEP: f32 = 2.0;               // 基本変化ステップ
        const MAX_MULTIPLIER: f32 = 10.0;          // 倍率の上限（安全性のため）
        const MIN_MULTIPLIER: f32 = 1.0;//dampingの影響を受けても1.0より小さくはならない
        //let mut tick_count: usize = 0;
        let mut underflow_tick_count: usize = 0;

        //100ステップのシミュレーション 最終的にはwhileで、明示的な終了まで処理を続ける
        for _ in 0..SIMULATION_STEP{
            let now = Instant::now();
            let walk_range:f32 = 3.0;
            if self.idx == OBSERVED_ID {
                if let Ok(pos) = external_pos.read() {
                    x = pos.0;
                    z = pos.1;
                }
            }
            // if(self.idx%5==0) {
            //     if(x<400.0) {
            //         x+=6.0;
            //     }else{
            //         x-=6.0;
            //     }
            
            // }else if(self.idx%6==0){
            //     if(z<400.0) {
            //         z+=6.0;
            //     }else{
            //         z-=6.0;
            //     }
            // }else{
            // x += rand::thread_rng().gen_range(-walk_range..walk_range);
            // z += rand::thread_rng().gen_range(-walk_range..walk_range);
            // }

            // ① 自分の脳内地図を読み込む（readロックからwriteロックに変更。時間経過した不要ノードを削除）
            // let known_peers = {
            //     let mut state = self.shared_state.write().unwrap();
            //     state.known_peers.retain(|_, record| now.duration_since(record.last_updated).as_secs_f32() <= 10.0);
            //     state.known_peers.clone() // 計算用にクローンするか、ロック範囲内で計算
            // };

            // ① 自分の脳内地図を読み込む（writeロックを取得し、時間が経過したノードの座標をダミー値へリセット）
            let known_peers = {
                let mut state = self.shared_state.write().unwrap();
                //let now = Instant::now();

                for record in state.known_peers.values_mut() {
                    // 例: 2秒以上パケット受信がない場合、座標を未確認ダミー値へリセット
                    if now.duration_since(record.last_updated).as_secs_f32() > 2.0 {
                        record.state.x = 100010.0;
                        record.state.z = 100010.0;
                    }
                }
                state.known_peers.retain(|_, record| now.duration_since(record.last_updated).as_secs_f32() <= 180.0);//3分間完全に通信がなければ削除する
                state.known_peers.clone()
            };


            //舞フレームの接続先は、毎回リセット。効率悪そう。保存、更新にしたい。
            //gossipするのに、相手の接続先がわかるので、これも互いに送りあえばいい。
            let mut current_connected_peers = Vec::new();

            //新たな候補として選定された直後の人たち。
            let mut ping_target_peers = Vec::new();
            let mut cleared_ids: Vec<usize> = Vec::new();//needsreplyをoffにするために必要。

            for (peer_id, peer_record) in &known_peers {
                if peer_record.state.x >= 100000.0 || peer_record.needs_reply{//初対面の相手には直接返す
                    ping_target_peers.push(PeerInfo{
                        id: *peer_id,
                        endpoint_id: peer_record.state.endpoint_id.clone()
                    });
                    if peer_record.needs_reply {
                        cleared_ids.push(*peer_id);
                    }
                }
                //数秒間相手からの通信がなければ、自分からも送らないようにする。
                //if now.duration_since(peer_record.last_updated).as_secs_f32() > 3.0 {continue;}
                let dx = x - peer_record.state.x;
                let dz = z - peer_record.state.z;
                let distance = (dx * dx + dz * dz).sqrt();

                // 例: 半径20以内にいるノードとだけ接続を維持する (AoIの概念)
                if distance < current_radius && current_connected_peers.len() < 25{
                    current_connected_peers.push(PeerInfo{
                        id: *peer_id,
                        endpoint_id: peer_record.state.endpoint_id.clone()
                    });
                    
                }
            }
            


            // 送信対象に入ったピアの needs_reply フラグを降ろす
            if !cleared_ids.is_empty() {
                if let Ok(mut state) = self.shared_state.write() {
                    for id in cleared_ids {
                        if let Some(record) = state.known_peers.get_mut(&id) {
                            record.needs_reply = false;
                        }
                    }
                }
            }

            let conn_count = current_connected_peers.len();

            // --- 1. 毎tick実行する縮小・緊急ブレーキ処理 ---
            if conn_count >= 20 {
                current_radius = (current_radius/2.0).max(MIN_RADIUS);
                // 縮小が発生したため、過剰な拡大倍率は直ちにリセット
                expansion_multiplier = 1.0;
                underflow_tick_count = 0;
            } 
            // --- 2. 疎状態（3以下）のカウント ---
            else if conn_count <= 3 {
                underflow_tick_count += 1;
                // 【減衰処理】既に1〜3個見つかっている場合は増分を大幅に削る (0個: 1.0, 3個: 0.25)
                let damping = 1.0 / (conn_count as f32 + 1.0);
                expansion_multiplier = (expansion_multiplier * damping).max(MIN_MULTIPLIER);
                // 10 tick 連続で疎状態が続いていることを確認したら加速拡大する
                //10 tickあれば、応答をもらって接続を増やすのに十分のため
                if underflow_tick_count%10 == 0 {
                    current_radius = (current_radius + BASE_STEP * expansion_multiplier).min(MAX_RADIUS);
                    // 倍率をインクリメント（上限 MAX_MULTIPLIER でクランプ）
                    expansion_multiplier = (expansion_multiplier + 1.0).min(MAX_MULTIPLIER);
                    underflow_tick_count = 0; // カウンタリセット
                }
            } 
            // --- 3. 正常域 (4〜19) の場合 ---
            else {
                // 安定しているため倍率およびカウンタを初期化
                expansion_multiplier = 1.0;
                underflow_tick_count = 0;
            }
            if self.idx == 1 {
                println!("Node {} search radius: {}", self.idx, current_radius);
            }

            //※以下２つの、初期のランダム接続は、本来サーバ側で行われるもの。このようにクライアントで実行しているのはテストのためだけ。
            if current_connected_peers.is_empty(){
                let randid = rand::thread_rng().gen_range(0..initial_ids.len());
                let target_id = initial_ids[randid];
                if target_id != self.idx{
                    let endpoint_id = known_peers
                        .get(&target_id)
                        .map(|r| r.state.endpoint_id.clone())
                        .unwrap_or_default();
                    ping_target_peers.push(PeerInfo {
                        id: target_id,
                        endpoint_id,
                    });
                }
            }
            //スモールワールドネットワーク。分離してそうなら、ランダムにノードをつなぐ。クラスター分離対策
            if current_connected_peers.len() < 3{
                let randid = rand::thread_rng().gen_range(0..initial_ids.len());
                let target_id = initial_ids[randid];
                if target_id != self.idx{
                    let endpoint_id = known_peers
                        .get(&target_id)
                        .map(|r| r.state.endpoint_id.clone())
                        .unwrap_or_default();
                    ping_target_peers.push(PeerInfo {
                        id: target_id,
                        endpoint_id,
                    });
                }
            }

            // ③ その先のノード情報を知りたい場合のアクセス方法 (入れ子になっていないので安全！)
            for peer in &current_connected_peers {
                if let Some(peer_record) = known_peers.get(&peer.id) {
                    for further_peer in &peer_record.state.connected_peers {
                        // 更に先のノードの情報も、フラットなマップから安全に引ける
                        if let Some(further_peer_info) = known_peers.get(&further_peer.id) {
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
                endpoint_id: self.transport.my_endpoint_id(),
                x,
                z,
                connected_peers: current_connected_peers.clone(),//次のところでエラーになるのでclone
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
                if self.idx == 1 {
                    println!("Node {} is sending to Unity with connections: {}", self.idx, mynode_state.connected_peers.len());
                }
                for peer in current_connected_peers.into_iter(){
                    if peer.id==self.idx {continue;}
                    //let  transport = self.transport.clone();
                    let json_data = json.clone();
                    //tokio::spawn(async move {
                    let _ = self.transport.send_message(peer.id, json_data).await;
                    //});
                }
                for peer in ping_target_peers.into_iter(){
                    if peer.id==self.idx {continue;}
                    //let  transport = self.transport.clone();
                    let json_data = json.clone();
                    //tokio::spawn(async move {
                    let _ = self.transport.send_message(peer.id, json_data).await;
                    //});
                }
                // for peer_id in &ping_target_peerids{
                //     if *peer_id==self.idx {continue;}
                //     let _ = self.transport.send_message(*peer_id, json.clone()).await;
                //     
                // }
                // ポート8080で待ち受けるUnityへパケットを投げる
                //let _ = self.unity_socket.send_to(json.as_bytes(), "127.0.0.1:8080");
                //wsl用
                //let _ = self.unity_socket.send_to(json.as_bytes(), "10.255.255.254:8080");
                // 送信先は一旦 127.0.0.1 でテストします
                let target_addr = "172.29.160.1:8080";

                match self.unity_socket.send_to(json.as_bytes(), target_addr) {
                    Ok(_size) => {
                        //println!(">> [Rust側のOS] は {} バイトの送信を許可しました！", size);
                    }
                    Err(e) => {
                        println!(">> [エラー] OSが送信を拒否しました: {}", e);
                    }
}
            }

            sleep(Duration::from_millis(100)).await;
        }
    }

    fn send_json_to_unity(id: usize, x: f32, z: f32, current_connections: Vec<usize>){
        
    }
}
