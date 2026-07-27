use std::collections::HashMap;
use tokio::sync::mpsc;
use async_trait::async_trait;
use iroh::{Endpoint, EndpointId, RelayMode, RelayUrl, endpoint::Connection};
use std::sync::Arc;

use std::str::FromStr;
use tokio::sync::RwLock;

// 親ディレクトリ（mod.rs）で定義されているトレイトを引っ張ってくる
use super::NetworkTransport;

pub const ALPN: &[u8] = b"metaverse-poc/1";

// ==========================================
// 5. Iroh用の実機通信基盤 (複雑な処理の隠し場所)
// ==========================================
#[derive(Clone)]
pub struct IrohTransport {
    pub endpoint: Endpoint,
    pub peer_map: Arc<RwLock<HashMap<usize, EndpointId>>>, // usize(0,1,2..) と IrohのIDの対応表, RwLockできる仕様
    pub receiver: Arc<tokio::sync::Mutex<mpsc::Receiver<(usize, String)>>>,
    //irohで確立済みの接続を保持するキャッシュマップ
    pub connection_cache: Arc<tokio::sync::Mutex<HashMap<usize,Connection>>>,
}

impl IrohTransport {
    // 複雑な初期化とサーバー起動をここに隠す
    pub async fn new(
        endpoint: Endpoint,
        initial_peer_map: HashMap<usize, EndpointId>,//最初にbootstrapからもらうpeer_map情報
    ) -> anyhow::Result<Self> {
        
        // 内部でデータを受け渡すためのチャンネル（Irohの世界 -> MeshNodeの世界）
        let (tx, rx) = mpsc::channel(100);
        let peer_map = Arc::new(RwLock::new(initial_peer_map));//bootstrapの情報を入れたうえで、こっちは動的に変更可能なmapにする。

        // 裏方タスク：サーバー受信ループ
        let server_endpoint = endpoint.clone();
        let peer_map_clone = peer_map.clone();
        
        tokio::spawn(async move {
            while let Some(incoming) = server_endpoint.accept().await {
                if let Ok(accepting) = incoming.accept() {
                    let tx_clone = tx.clone();
                    let peer_map_inner = peer_map_clone.clone();
                    
                    tokio::spawn(async move {
                        if let Ok(connection) = accepting.await {
                            // 誰からの接続か特定する (EndpointId から usize を逆引き)
                            let remote_id = connection.remote_id();
                            let mut sender_idx = 999;
                            //ReadLockを取得して逆引きする
                            {
                                let map = peer_map_inner.read().await;
                                for(k,v) in map.iter(){
                                    if *v == remote_id{
                                        sender_idx = *k;
                                        break;
                                    }
                                }
                            }
                            

                            while let Ok(mut stream) = connection.accept_uni().await {
                                let tx_stream = tx_clone.clone();
                                tokio::spawn(async move {
                                    if let Ok(data) = stream.read_to_end(1024).await {
                                        if let Ok(msg) = String::from_utf8(data) {
                                            // MeshNodeの世界(チャンネル)へデータを流し込む！
                                            let _ = tx_stream.send((sender_idx, msg)).await;
                                        }
                                    }
                                });
                            }
                        }
                    });
                }
            }
        });

        

        Ok(Self {
            endpoint,
            peer_map,
            receiver: Arc::new(tokio::sync::Mutex::new(rx)),
            connection_cache: Arc::new(tokio::sync::Mutex::new(HashMap::new())),
        })
    }

    // ★追加: キャッシュがあればそれを使い、無ければ接続してキャッシュに保存するヘルパー関数
    async fn get_or_connect(&self, target_id: usize, target_endpoint_id: EndpointId) -> anyhow::Result<Connection> {
        let mut cache = self.connection_cache.lock().await;

        // 1. すでにキャッシュにあればそれを使う
        if let Some(conn) = cache.get(&target_id) {
            // 接続がまだ生きていれば返す（閉じていれば削除して再接続へ）
            if conn.close_reason().is_none() {
                return Ok(conn.clone());
            } else {
                cache.remove(&target_id);
            }
        }

        // 2. キャッシュに無ければ初回のみハンドシェイクを実行
        let conn = self.endpoint.connect(target_endpoint_id, ALPN).await?;
        cache.insert(target_id, conn.clone());
        Ok(conn)
    }
}

#[async_trait]
impl NetworkTransport for IrohTransport {
    async fn send_message(&self, target_id: usize, msg: String) -> anyhow::Result<()> {
        // Read ロックを取得して宛先 EndpointId を解決
        let target_endpoint_id = {
            let map = self.peer_map.read().await;
            map.get(&target_id).copied()
        };
        if let Some(target_endpoint_id) = target_endpoint_id {
            // 相手に繋いで、データを投げて、終わる
            if let Ok(connection) = self.get_or_connect(target_id, target_endpoint_id).await {//self.endpoint.connect(*target_endpoint_id, ALPN).await
                if let Ok(mut stream) = connection.open_uni().await {
                    let _ = stream.write_all(msg.as_bytes()).await;
                    let _ = stream.finish(); // 送信完了
                }
            }
        }
        Ok(())
    }

    async fn receive_message(&mut self) -> Option<(usize, String)> {
        // 裏方タスクが受け取ってくれたデータを、チャンネルから取り出すだけ
        let mut rx = self.receiver.lock().await;
        rx.recv().await
    }

    fn my_endpoint_id(&self) -> String{
        self.endpoint.id().to_string()
    }

    async fn register_peer(&self, id: usize, endpoint_id_str: &str) -> anyhow::Result<()>{
        if let Ok(endpoint_id) = EndpointId::from_str(endpoint_id_str){
            let mut map = self.peer_map.write().await;
            map.insert(id,endpoint_id);
        }
        Ok(())
    }

    async fn close(&self) -> anyhow::Result<()> {
        // Iroh Endpoint を明示的にクローズする
        self.endpoint.close().await;
        Ok(())
    }
}