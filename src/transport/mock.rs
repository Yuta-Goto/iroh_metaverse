use std::collections::HashMap; 
use tokio::sync::mpsc;
use async_trait::async_trait;

use super::NetworkTransport;

use rand::Rng;

// メモリ上で通信するためのMock構造体
#[derive(Clone)]
pub struct MockTransport {
    pub my_id: usize,
    // 自分がメッセージを受け取るための受信機
    pub receiver: std::sync::Arc<tokio::sync::Mutex<mpsc::Receiver<(usize, String)>>>,
    // 他の全ノードへメッセージを送るための送信機リスト
    pub senders: HashMap<usize, mpsc::Sender<(usize, String)>>,
}

#[async_trait]
impl NetworkTransport for MockTransport {
    async fn send_message(&self, target_id: usize, msg: String) -> anyhow::Result<()> {

        // // 5% の確率でパケットを虚無に捨てる（パケットロスのシミュレーション）
        // if rand::thread_rng().gen_bool(0.05) {
        //     return Ok(()); // 送ったふりをして何もしない
        // }

        // // 10ms〜50ms のランダムな遅延を入れる（ネットワークジッターのシミュレーション）
        // let delay = rand::thread_rng().gen_range(10..50);
        // tokio::time::sleep(std::time::Duration::from_millis(delay)).await;


        if let Some(sender) = self.senders.get(&target_id) {
            // Irohの stream.write_all() の代わりに、メモリ上のチャンネルに送信
            let _ = sender.send((self.my_id, msg)).await;
        }
        Ok(())
    }

    async fn receive_message(&mut self) -> Option<(usize, String)> {
        // Irohの stream.read_to_end() の代わりに、メモリ上のチャンネルから受信
        let mut rx = self.receiver.lock().await;
        rx.recv().await
    }

    fn my_endpoint_id(&self) -> String{
        format!("mock-{}",self.my_id)
    }
}