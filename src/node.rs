use std::time::Duration;
use tokio::time::sleep;

use crate::transport::NetworkTransport;

#[derive(Clone)]
pub struct MeshNode<T: NetworkTransport>{
    pub idx: usize,
    pub transport: T,
}

impl<T: NetworkTransport> MeshNode<T>{
    pub fn new(idx: usize,transport: T) -> Self{
        Self{idx,transport}
    }
    pub fn start_server(&self){
        let mut transport = self.transport.clone();
        let node_idx = self.idx;

        tokio::spawn(async move{
            while let Some((from_id,msg)) = transport.receive_message().await{
                println!("[受信] ノード{} が ノード{} から受信: {}", node_idx, from_id, msg);

            }
        });
    }

    pub async fn run_client(&self,all_ids: Vec<usize>){
        for _ in 0..3{
            for peer_id in &all_ids{
                if *peer_id==self.idx{continue;}
                if *peer_id%2==0{continue;}

                let coordinate_msg = format!("node {} at (1,0,{})", self.idx, self.idx);

                let _ = self.transport.send_message(*peer_id, coordinate_msg).await;
            }
            sleep(Duration::from_secs(1)).await;
        }
    }
}
