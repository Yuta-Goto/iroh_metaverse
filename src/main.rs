mod transport;
mod node;
mod simulation;

use clap::{Parser, Subcommand};
use simulation::{NetworkMode, start_simulation, start_bootstrap_node, start_single_node};

const DEFAULT_BOOTSTRAP_ID: &str ="30f795a4e3584ff1ed90d16720b0ba1a431e8d58257335a709ace83ec33b23ef";

#[derive(Parser)]
#[command(name = "iroh_metaverse")]
#[command(about = "メタバース通信基盤 PoC", long_about = None)]
struct Cli {
    #[command(subcommand)]
    command: Option<Commands>,
}

#[derive(Subcommand)]
enum Commands {
    /// 1プロセス内マルチタスクシミュレーション（従来通りの動作）
    Sim {
        #[arg(short, long, default_value = "iroh")]
        mode: String,
    },
    /// 最初に接続を受けるブートストラップノードとして起動
    Bootstrap {
        #[arg(short, long, default_value_t = 0)]
        id: usize,
        //#[arg(short, long, default_value_t = 3340)]
        //port: u16,
        /// WSL 等で稼働中の Relay サーバー URL
        #[arg(short, long, default_value = "http://[::1]:3340")]
        relay_url: String,
    },
    /// 独立した 1 ノードとして起動
    Node {
        #[arg(short, long)]
        id: usize,
        #[arg(short, long, default_value = DEFAULT_BOOTSTRAP_ID)]
        bootstrap_id: Option<String>,
        /// WSL 等で稼働中の Relay サーバー URL
        #[arg(short, long, default_value = "http://[::1]:3340")]
        relay_url: String,
    },
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt::init();
    println!("--- メタバース通信基盤 PoC ---");

    let cli = Cli::parse();

    match &cli.command {
        // 引数なし、または sim サブコマンドの場合は従来のシミュレーションを実行
        Some(Commands::Sim { mode }) => {
            let net_mode = match mode.as_str() {
                "mock" => NetworkMode::Mock,
                _ => NetworkMode::Iroh,
            };
            println!(">> 実行モード: Simulation ({})", mode);
            start_simulation(net_mode).await?;
        }
        None => {
            // 引数なしで起動された場合はデフォルト値 "iroh" で実行
            let default_mode = "iroh";
            println!(">> 実行モード: Simulation (default: {})", default_mode);
            start_simulation(NetworkMode::Iroh).await?;
        }
        // 3. 明示的な Bootstrap サブコマンド起動
        Some(Commands::Bootstrap { id, relay_url }) => {
            println!(">> 実行モード: Bootstrap Discovery Server (ID: {}, Relay: {})", id, relay_url);
            start_bootstrap_node(*id, relay_url).await?;
        }

        // 4. Node サブコマンド起動 (bootstrap_id の有無で処理を自動分岐)
        Some(Commands::Node { id, bootstrap_id, relay_url }) => {
            match bootstrap_id {
                Some(bs_id) => {
                    println!(
                        ">> 実行モード: Single Telepresence Node [ID: {}, Relay: {}, Bootstrap: {}]",
                        id, relay_url, bs_id
                    );
                    start_single_node(*id, relay_url, Some(bs_id.as_str())).await?;
                }
                None => {
                    println!(
                        ">> 実行モード: Bootstrap Discovery Server [ID: {}, Relay: {}]",
                        id, relay_url
                    );
                    start_bootstrap_node(*id, relay_url).await?;
                }
            }
        }
    }

    Ok(())
}







// mod transport;
// mod node;
// mod simulation;

// use simulation::{NetworkMode, start_simulation};

// //use tracing::{info, debug, error}; // 必要に応じて


// #[tokio::main]
// async fn main() -> anyhow::Result<()> {
//     println!("--- メタバース通信基盤 PoC ---");

//     // ★ 実行モードとノード数をここで一元管理
//     let mode = NetworkMode::Mock;

//     // シミュレーション管理モジュールにすべてを丸投げする
//     start_simulation(mode).await?;

//     Ok(())
// }










/* 
// ==========================================
// 4. メイン関数（ネットワークの構築）
// ==========================================
#[tokio::main]
async fn main() -> anyhow::Result<()> {
    println!("--- メタバース通信基盤 PoC (Mock Mode) ---");

    // ★ 100ノードでも一瞬で立ち上がります！
    let node_count = 3;
    
    // ① 全ノード用の「LANケーブル（チャンネル）」をあらかじめ用意する
    let mut receivers = HashMap::new();
    let mut all_senders = HashMap::new();

    for i in 0..node_count {
        let (tx, rx) = mpsc::channel(100); // バッファサイズ
        receivers.insert(i, rx);
        all_senders.insert(i, tx); // 全員分の送信機を中央に集める
    }

    let mut nodes = vec![];
    let mut all_ids = vec![];

    // ② 各ノードに自分の受信機と、全員分の送信機を持たせてインスタンス化
    for i in 0..node_count {
        let rx = receivers.remove(&i).unwrap();
        
        let transport = MockTransport {
            my_id: i,
            receiver: std::sync::Arc::new(tokio::sync::Mutex::new(rx)),
            senders: all_senders.clone(), // 「全員の宛先リスト」を渡す
        };

        // ここでシンプルな new() を呼ぶ
        let node = MeshNode::new(i, transport);
        nodes.push(node);
        all_ids.push(i);
        
        println!("ノード{} 起動完了", i);
    }

    println!("\nすべてのノードが起動しました。フルメッシュ通信を開始します...\n");

    // ③ タスクの起動
    let mut tasks = vec![];
    for node in nodes {
        let all_ids_clone = all_ids.clone();
        
        let task = tokio::spawn(async move {
            node.start_server();
            node.run_client(all_ids_clone).await;
        });
        tasks.push(task);
    }

    // すべての処理を待機
    for task in tasks {
        let _ = task.await;
    }

    println!("すべての処理が正常に完了しました！");
    Ok(())
}


*/










/*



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
    
    
    
    
*/