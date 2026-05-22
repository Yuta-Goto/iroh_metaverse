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

    // 2. 各ノードごとに非同期タスク（仮想PC）を立ち上げる
    let mut tasks = vec![];

    for (i, endpoint) in endpoints.into_iter().enumerate() {
        let all_ids = node_ids.clone();
        
        let task = tokio::spawn(async move {
            let my_id = endpoint.id();

            // サーバー役としての処理（他のノードからの座標データを受信する）
            let endpoint_clone = endpoint.clone();
            tokio::spawn(async move {
                // 接続を待ち受け続ける
                while let Some(incoming) = endpoint_clone.accept().await {
                    // 【修正3】accept() の戻り値(Result)を一度受け取り、
                    // その中身(accepting)に対して await をかける2段階処理に変更
                    if let Ok(accepting) = incoming.accept() {
                        if let Ok(connection) = accepting.await {
                            // 接続が確立したら、送られてきたデータを受け取る
                            if let Ok(mut stream) = connection.accept_uni().await {
                                if let Ok(data) = stream.read_to_end(1024).await {
                                    if let Ok(msg) = String::from_utf8(data) {
                                        println!("[受信] ノード{} が受信: {}", i, msg);
                                    }
                                }
                            }
                        }
                    }
                }
            });

            // クライアント役としての処理（他のノードへ自分の座標を送る）
            loop {
                // 擬似的な座標（ここではランダムではなくカウンター等でもOKですが、シンプルに文字列化します）
                let coordinate_msg = format!("ノード{}の座標 (x: 1.0, y: 0.0, z: {})", i, i);

                // 自分以外のすべてのノード（フルメッシュ）に対して通信を試みる
                for peer_id in &all_ids {
                    if *peer_id == my_id { continue; } // 自分自身には送らない

                    // 相手のNode IDを指定して直接接続する
                    if let Ok(connection) = endpoint.connect(*peer_id, ALPN).await {
                        // 一方向のストリーム（送信専用レーン）を開く
                        if let Ok(mut stream) = connection.open_uni().await {
                            // 座標データを送信
                            let _ = stream.write_all(coordinate_msg.as_bytes()).await;
                            let _ = stream.finish();
                        }
                    }
                }
                
                // 1秒ごとに座標を送信（負荷軽減のため）
                sleep(Duration::from_secs(1)).await;
            }
        });
        tasks.push(task);
    }

    // メインスレッドが終了しないように待機
    for task in tasks {
        let _ = task.await;
    }

    Ok(())
}