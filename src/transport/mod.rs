pub mod mock;
pub mod iroh;

use async_trait::async_trait;

// 通信基盤のインターフェース（約束事）
#[async_trait]
pub trait NetworkTransport: Send + Sync + Clone + 'static{
    // 相手にメッセージを送る
    async fn send_message(&self,target_id: usize, msg: String) -> anyhow::Result<()>;
    // 誰かからメッセージを受け取る（送信元のID, メッセージ）
    async fn receive_message(&mut self) -> Option<(usize,String)>;

    /// 自身の EndpointId（または識別子文字列）を取得する
    fn my_endpoint_id(&self) -> String;
    
    // 明示的なクローズ処理を追加 (デフォルトは何もしない)
    async fn close(&self) -> anyhow::Result<()> {
        Ok(())
    }
}

