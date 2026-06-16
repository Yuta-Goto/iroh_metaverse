use std::time::Duration;
use tokio::time::sleep;
use rand::Rng;
//Unityでの可視化
use std::net::UdpSocket;
use std::sync::Arc;
use serde::Serialize;

use crate::transport::NetworkTransport;

#[derive(Serialize)]
struct NodeState{
    id: usize,
    x: f32,
    z: f32,
    connections: Vec<usize>,//現在つながっているノードIDのリスト
}

#[derive(Clone)]
pub struct MeshNode<T: NetworkTransport>{
    pub idx: usize,
    pub transport: T,
    pub unity_socket: Arc<UdpSocket>,//Unity送信用のソケットを追加
}

impl<T: NetworkTransport> MeshNode<T>{
    pub fn new(idx: usize,transport: T,unity_socket: Arc<UdpSocket>) -> Self{
        Self{idx,transport,unity_socket}
    }

    pub fn start_server(&self){
        let mut transport = self.transport.clone();
        let _node_idx = self.idx;

        tokio::spawn(async move{
            while let Some((_from_id,_msg)) = transport.receive_message().await{
                //println!("[受信] ノード{} が ノード{} から受信: {}", node_idx, from_id, msg);
            }
        });
    }

    pub async fn run_client(&self,all_nodes_info: Vec<(usize,f32,f32)>){
        let mut x:f32 = rand::thread_rng().gen_range(-50.0..50.0);
        let mut z:f32 = rand::thread_rng().gen_range(-50.0..50.0);

        let communication_range: f32 = 25.0;

        for _ in 0..100{
            x += rand::thread_rng().gen_range(-0.5..0.5);
            z += rand::thread_rng().gen_range(-0.5..0.5);

            let mut current_connections = Vec::new();

            for (peer_id, peer_init_x, peer_init_z) in &all_nodes_info{
                if *peer_id==self.idx{continue;}
                //if *peer_id%2==0{continue;}
                let dx = x - peer_init_x;
                let dz = z - peer_init_z;
                let distance = ((dx * dx) + (dz * dz)).sqrt();

                // 設定した通信距離より遠い人はスキップ
                if distance > communication_range { continue; }

                current_connections.push(*peer_id);
                let coordinate_msg = format!("node {} at (1,0,{})", self.idx, self.idx);

                let _ = self.transport.send_message(*peer_id, coordinate_msg).await;
            }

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
