# 実行方法

まずビルドファイルを作成する
```
cargo build
```

ビルドファイルを作成したら、以下a,bいずれかを実行することでQUIC通信を用いた実環境、プロセス間通信を用いたモック環境をともに検証可能。

a) QUIC通信を用いた実環境でのシミュレーション。バッチファイル内のNODE_COUNTを書き換えることで同時起動ノード数を変更可能。40ノード程度までがおすすめ
```
./run_cluster.sh
```

b) プロセス間通信を用いたモック環境でのシミュレーション
```
./target/debug/iroh_metaverse -- sim --mode mock 
```



# relayサーバーの起動

以下のコマンドを、iroh-relayフォルダ直下で実行する
```
cargo run --features="server" --bin iroh-relay -- --dev
```