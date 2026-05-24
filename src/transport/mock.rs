use std::collections::HashMap; 
use tokio::sync::mpsc;
use async_trait::async_trait;

use super::NetworkTransport;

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
}