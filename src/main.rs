use iroh::Endpoint;
use std::time::Duration;
use tokio::time::sleep;

// 私たちのアプリ専用の通信プロトコル名（ALPN）
const ALPN: &[u8] = b"metaverse-poc/1";

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    println!("--- メタバース通信基盤 PoC ---");
    
    // 今回はテストとして3ノードを立ち上げる
    let node_count = 3;
    let mut endpoints = vec![];
    let mut node_ids = vec![];

    // 1. ノードを生成する
    for i in 0..node_count {
        // ALPNを指定するためにBuilderパターンを使用する
        let endpoint = Endpoint::builder(iroh::endpoint::presets::N0)
            .alpns(vec![ALPN.to_vec()])
            .bind()
            .await?;
        
        println!("ノード{} 起動: {}", i, endpoint.id());
        node_ids.push(endpoint.id());
        endpoints.push(endpoint);
    }

    println!("\nすべてのノードが起動しました。フルメッシュ通信を開始します...\n");

    let mut tasks = vec![];

for (i, endpoint) in endpoints.into_iter().enumerate() {
        let all_ids = node_ids.clone();
        
        let task = tokio::spawn(async move {
            let my_id = endpoint.id();

            // サーバー役（受信）
            let endpoint_clone = endpoint.clone();
            tokio::spawn(async move {
                while let Some(incoming) = endpoint_clone.accept().await {
                    match incoming.accept() {
                        Ok(accepting) => {
                            match accepting.await {
                                Ok(connection) => {
                                    match connection.accept_uni().await {
                                        Ok(mut stream) => {
                                            match stream.read_to_end(1024).await {
                                                Ok(data) => {
                                                    if let Ok(msg) = String::from_utf8(data) {
                                                        println!("[受信] ノード{} が受信: {}", i, msg);
                                                    }
                                                }
                                                Err(e) => println!("[受信エラー] ノード{} データの読み込み失敗: {}", i, e),
                                            }
                                        }
                                        Err(e) => println!("[受信エラー] ノード{} ストリーム受け入れ失敗: {}", i, e),
                                    }
                                }
                                Err(e) => println!("[受信エラー] ノード{} 接続の確立失敗: {}", i, e),
                            }
                        }
                        Err(e) => println!("[受信エラー] ノード{} incoming.accept失敗: {}", i, e),
                    }
                }
            });

            // クライアント役（送信）
            for _ in 0..5 {
                for (j, peer_id) in all_ids.iter().enumerate() {
                    if *peer_id == my_id { continue; } 

                    // 【修正2】connect は2段階ではなく、.await をつけて直接 match する
                    match endpoint.connect(*peer_id, ALPN).await {
                        Ok(connection) => {
                            match connection.open_uni().await {
                                Ok(mut stream) => {
                                    let coordinate_msg = format!("ノード{}の座標 (x: 1.0, y: 0.0, z: {})", i, i);
                                    match stream.write_all(coordinate_msg.as_bytes()).await {
                                        Ok(_) => {
                                            let _ = stream.finish();
                                        }
                                        Err(e) => println!("[送信エラー] ノード{} -> ノード{} データの書き込み失敗: {}", i, j, e),
                                    }
                                }
                                Err(e) => println!("[送信エラー] ノード{} -> ノード{} ストリームオープン失敗: {}", i, j, e),
                            }
                        }
                        Err(e) => println!("[送信エラー] ノード{} -> ノード{} 接続失敗: {}", i, j, e),
                    }
                }
                
                sleep(Duration::from_secs(1)).await;
            }
        });
        tasks.push(task); // tasksはここで使われる
    }

    // メインスレッドが終了しないように待機
    for task in tasks {
        let _ = task.await;
    }

    Ok(())
}