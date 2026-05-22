use iroh::Endpoint;

#[tokio::main]
async fn main() -> anyhow::Result<()>{
    println!("メタバース基盤PoCを起動します...");
    //Irohのエンドポイント(ノード)をメモリ上で作成
    //let endpoint = Endpoint::builder()
    //    .discovery_n0()
    //    .bind()
    //    .await?;

    // irohの最新版(0.97以降)の書き方。
    // presets::N0 を渡すことで、デフォルトのRelayサーバーとNAT越え設定が適用されます。
    let endpoint = Endpoint::bind(iroh::endpoint::presets::N0).await?;

    let node_id = endpoint.id();
    println!("ノードが正常に起動しました！");
    println!("あなたのNode IDは{}",node_id);
    
    Ok(())
}