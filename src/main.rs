use iroh::Endpoint;

#[tokio::main]
async fn main() -> anyhow::Result<()>{
    println!("メタバース基盤PoCを起動します...");
    //Irohのエンドポイント(ノード)をメモリ上で作成
    // presets::N0 を渡すことで、デフォルトのRelayサーバーとNAT越え設定が適用
    let endpoint = Endpoint::bind(iroh::endpoint::presets::N0).await?;

    let node_id = endpoint.id();
    println!("ノードが正常に起動しました！");
    println!("あなたのNode IDは{}",node_id);
    
    Ok(())
}