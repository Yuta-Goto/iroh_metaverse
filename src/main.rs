use iroh::Endpoint;
use std::collections::HashMap; // 接続を保持するため
use std::time::Duration;
use tokio::time::sleep;

const ALPN: &[u8] = b"metaverse-poc/1";

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    println!("--- メタバース通信基盤 PoC ---");
    
    let node_count = 3;
    let mut endpoints = vec![];
    let mut node_ids = vec![];

    // 1. ノードを生成
    for i in 0..node_count {
        let endpoint = Endpoint::builder(iroh::endpoint::presets::N0)
            .alpns(vec![ALPN.to_vec()])
            .bind()
            .await?;
        
        println!("ノード{} 起動: {}", i, endpoint.id());
        node_ids.push(endpoint.id());//256bitの配列
        endpoints.push(endpoint);//endpoint(構造体?)
    }

    println!("\nすべてのノードが起動しました。フルメッシュ通信を開始します...\n");

    let mut tasks = vec![];

    for (i, endpoint) in endpoints.into_iter().enumerate() {
        let all_ids = node_ids.clone();//所有権が移譲されないように、clone()する。
        
        //親タスク生成：
        //タスクの生成では、そのタスク内の処理をすべてそのタスクに投げて、自分は先に進む。
        //つまり、spawn(~~~~~~~~)という、「生成する」という処理をしたら、その中身をここで実行するのではなくて、これを生成したプロセスの処理はもう次に進める。タスク内の処理は並列処理として勝手に実行されていく。

        //moveキーワード：所有権ごと引き渡す意。メイン関数の変数の参照だけ渡すと、メイン関数が先に終わった時に、その参照はダングリングポインタとなってしまう。これを防ぐため所有権ごと渡すmoveキーワードを付けた。
        let task = tokio::spawn(async move {
            let my_id = endpoint.id();

            // ==========================================
            // サーバー役（受信タスク）
            // ==========================================
            let endpoint_clone = endpoint.clone();
            tokio::spawn(async move {//子タスク生成
                while let Some(incoming) = endpoint_clone.accept().await {
                    if let Ok(accepting) = incoming.accept() {
                        let node_idx = i; // ログ用に自分の番号をコピー
                        
                        // 【修正】相手からの「Connection(電話)」が確立したら、
                        // その相手専用の待ち受けタスクを新しく立ち上げる
                        tokio::spawn(async move {//孫タスク
                            if let Ok(connection) = accepting.await {
                                // 相手が次々と送ってくる「Stream(座標データ)」をひたすら処理する
                                while let Ok(mut stream) = connection.accept_uni().await {
                                    // データ読み込みも並列化するとさらに高速
                                    tokio::spawn(async move {//曾孫タスク
                                        if let Ok(data) = stream.read_to_end(1024).await {
                                            if let Ok(msg) = String::from_utf8(data) {
                                                println!("[受信] ノード{} が受信: {}", node_idx, msg);
                                            }
                                        }
                                    });
                                }
                            }
                        });
                    }
                }
            });

            // ==========================================
            // クライアント役（送信タスク）
            // ==========================================
            // 【修正】繋いだConnectionを維持するためのリスト
            let mut connections = HashMap::new();

            for _ in 0..5 { // 5回座標を送ったら終了
                for peer_id in &all_ids {
                    if *peer_id == my_id { continue; } 

                    // まだ接続していなければ、connectしてHashMapに保存
                    if !connections.contains_key(peer_id) {
                        if let Ok(connection) = endpoint.connect(*peer_id, ALPN).await {
                            connections.insert(*peer_id, connection);
                        }
                    }

                    // 保存されているConnectionを使って、ストリーム（通信レーン）を開く
                    if let Some(connection) = connections.get(peer_id) {
                        match connection.open_uni().await {
                            Ok(mut stream) => {
                                let coordinate_msg = format!("ノード{}の座標 (x: 1.0, y: 0.0, z: {})", i, i);
                                let _ = stream.write_all(coordinate_msg.as_bytes()).await;
                                let _ = stream.finish();
                            }
                            Err(e) => {
                                println!("[送信エラー] ノード{} -> ストリーム失敗: {}", i, e);
                                // エラーが起きたらリストから消し、次回ループで再接続させる
                                connections.remove(peer_id);
                            }
                        }
                    }
                }
                
                sleep(Duration::from_secs(1)).await;
            }
            
            println!("--- ノード{} の送信完了 ---", i);
        });
        tasks.push(task);
    }

    // すべてのタスクが終了するまで待機
    for task in tasks {
        let _ = task.await;
    }

    println!("すべての処理が正常に完了しました！");
    Ok(())
}