use iroh::Endpoint;
use iroh::EndpointId;
use std::collections::HashMap; // 接続を保持するため
use std::time::Duration;
use tokio::time::sleep;

use iroh::{RelayMode,RelayUrl};
//use tracing::{info, debug, error}; // 必要に応じて
const ALPN: &[u8] = b"metaverse-poc/1";


//構造体structと、そのメソッドをimplで記述
#[derive(Clone)]
struct MeshNode{
    idx: usize,
    endpoint: Endpoint,
}

impl MeshNode{
    async fn new(idx: usize) -> anyhow::Result<Self>{
        // 1. RelayUrl をパースする（URLをリストとして用意）
        let relay_url: RelayUrl = "http://[::1]:3340".parse()?;

        // 1. builderで設定を作り、
        // 2. .bind() で実際にネットワークポートを開く（時間のかかる処理）bindはasyncなのでFutureが返ってる
        // 3. .await で完了を待ち、
        // 4. ? でエラーが起きたら即座に関数を失敗（Err）として終了させる
        let endpoint = Endpoint::builder(iroh::endpoint::presets::N0)
        .relay_mode(RelayMode::custom([relay_url])) // builderを空にして、ここで設定
            .alpns(vec![ALPN.to_vec()])
            .bind()
            .await?;

        // 5. 「成功した」という結果と共に新しい構造体を返す
        Ok(Self{idx,endpoint})
    }
    ////iroh::endpoint::presets::N0

    //.endpoint.id()を、.NodeId()にラップしてるだけ
    fn endpoint_id(&self) -> EndpointId{
        self.endpoint.id()
    }

    // ==========================================
    // サーバー役（受信タスク）
    // ==========================================
    fn start_server(&self){
        let endpoint = self.endpoint.clone();
        let node_idx = self.idx;

        //==================
        //★子タスク生成：サーバ処理を子タスクに投げる
        tokio::spawn(async move{
            //エンドポイントでクライアントからの接続要求を永続的に待機(acceptがSomeを返し続ける限り続く)
            while let Some(incoming) = endpoint.accept().await{
                if let Ok(accepting) = incoming.accept(){
                    //==================
                    //★子タスク生成：QUICのハンドシェイク
                    tokio::spawn(async move{
                        if let Ok(connection) = accepting.await{
                            //QUICの多重化された単方向ストリーム(Uni-directional)を永続的に待機
                            while let Ok(mut stream) = connection.accept_uni().await{
                                //==================
                                //★子タスク生成：特定のストリームからのデータ受信・処理
                                tokio::spawn(async move{
                                    if let Ok(data) = stream.read_to_end(1024).await{
                                        if let Ok(msg) = String::from_utf8(data){
                                            //println!("[受信]ノード{}が受信：{}",node_idx,msg);
                                        }
                                    }
                                });
                                //==================
                            }
                        }
                    });
                    //==================
                }
            }
        });
        //==================
        
    }

    // ==========================================
    // クライアント役（送信タスク）
    // ==========================================
    async fn run_client(&self, all_ids: Vec<EndpointId>){
        let my_id = self.endpoint_id();
        let mut connections = HashMap::new();

        for _ in 0..3{
            for peer_id in &all_ids{
                if *peer_id == my_id{continue;}

                if !connections.contains_key(peer_id){
                    if let Ok(connection) = self.endpoint.connect(*peer_id, ALPN).await{
                        connections.insert(*peer_id, connection);
                    }
                }

                if let Some(connection) = connections.get(peer_id){
                    match connection.open_uni().await{
                        Ok(mut stream)=>{
                            let coordinate_msg = format!("node {} at (1,0,{})",self.idx,self.idx);
                            let _ = stream.write_all(coordinate_msg.as_bytes()).await;
                            let _ = stream.finish();
                        }
                        Err(e)=>{
                            println!("[Error] node {} -> Stream failed: {}",self.idx,e);
                            connections.remove(peer_id);
                        }
                    }
                }
            }
            sleep(Duration::from_secs(1)).await;//CPU守るために一旦
        }
        //println!("--- ノード{} の送信完了 ---", self.idx);
    }
}












#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt::init();
    println!("--- メタバース通信基盤 PoC ---");
    
    let node_count = 3;
    let mut nodes = vec![];
    let mut node_endpoint_ids = vec![];

    // 1. ノードを生成
    for i in 0..node_count {
        let node = MeshNode::new(i).await?;
        
        
        println!("ノード{} 起動: {}", i, node.endpoint_id());
        node_endpoint_ids.push(node.endpoint_id());//256bitの配列
        nodes.push(node);//endpoint(構造体?)
    }

    println!("\nすべてのノードが起動しました。フルメッシュ通信を開始します...\n");

    let mut tasks = vec![];

    for node in nodes{
        let all_endpoint_ids = node_endpoint_ids.clone();

        let task = tokio::spawn(async move{
            node.start_server();
            node.run_client(all_endpoint_ids).await;

            // ★修正点: 通信が終わったら少し待機して安全にEndpointを閉じる
            sleep(Duration::from_millis(500)).await;
            let _ = node.endpoint.close().await;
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