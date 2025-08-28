# 構成  

### mpilib
emscripten用のMPIライブラリ。

### relaynode
リレーノード。

### client
クライアントサイド。index.html, websocket.js, worker.jsで構成。

### sample
サンプル。NクイーンとTSP

# 使い方

## コンパイル方法

### 1. コンパイル
MPIプログラムをコンパイルする。
やり方は mpilib/How_to_compile.txt に書いてある。

mpi.wasm, mpi.js , mpi.worker.jsが出力される

### 2. コードの修正  
数か所訂正が必要。サンプルの「/**/」で囲われた部分が訂正箇所。
#### `mpi.js`  
- 引数をModule[]に代入(/*1*/)
Module["arguments"] = [arg];
- wasmスレッドに渡す情報を変更(URLをミスると動かない)(/*2*/)
"urlOrBlob":Module["mainScriptUrlOrBlob"]||"http://localhost/nqueen/mpi.js","wasmMemory":wasmMemory,"wasmModule":wasmModule,'serverUrl':SERVER_URL_js,'rank':RANK_js,'size':SIZE_js,'arg':arg})}

#### `mpi.worker.js`
- 親スレッドから受け取った変数のセット(/*1*/,/*2*/)
let RANK_js,SIZE_js,arg,SERVER_URL_js;  
RANK_js=e.data.rank;SIZE_js=e.data.size;arg=e.data.arg;SERVER_URL_js=e.data.serverUrl;

## 実行

### 1. nginxの起動
HTTPSを使うので鍵の用意が必要。
nginx-1.2〇/html下にクライアントサイドのプログラムとwasmファイル一式のディレクトリを作って起動する。
```bash
start nginx
```

### 2. リレーノードを起動
```bash
npm install ws #必要であれば
node relaynode
```

### 3. MPI実行
1. webページにアクセス
2. slotなどセットしてサーバに接続
3. ホストノードがrunボタンを押す