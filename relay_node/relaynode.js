const WebSocket = require('ws');
const fs = require('fs');
const https = require('https');
const path = require('path');

class MPIWebSocketServer {
  constructor(config = {}) {
    // デフォルト設定
    this.config = {
      port: config.port || 8888,
      useHttps: config.useHttps !== false, // デフォルトでHTTPS有効
      keyPath: config.keyPath || path.join(process.env.HOME || '.', 'certs', 'server-key.pem'),
      certPath: config.certPath || path.join(process.env.HOME || '.', 'certs', 'server-cert.pem'),
      logLevel: config.logLevel || 'info', // 'debug', 'info', 'warn', 'error'
      maxClients: config.maxClients || 100,
      heartbeatInterval: config.heartbeatInterval || 30000, // 30秒
      ...config
    };

    // 定数定義
    this.MODE = {
      PREPARE: 0,
      RELAY: 1
    };

    this.COMMAND = {
      SEND_SLOTS: 0,
      SEND_ROLE: 1,
      MPIRUN: 2,
      SEND_RANK: 3
    };

    this.NODE_ROLE = {
      REMOTE: 0,
      HOST: 1
    };

    this.MESSAGE_TYPE = {
      TRANSPORT: 0,
      BARRIER: 1
    };

    // 状態変数の初期化
    this.reset();

    // サーバーの初期化
    this.initServer();
  }

  // 状態をリセット
  reset() {
    this.mode = this.MODE.PREPARE;
    this.totalNodes = 0;
    this.totalSlots = 0;
    this.arg = 0;
    this.expectedProcSize = 0;
    this.initComplete = false;
    this.clients = new Map();
    this.processes = new Map();
    this.startTime = Date.now();
  }

  // サーバー初期化
  initServer() {
    try {
      if (this.config.useHttps) {
        if (!fs.existsSync(this.config.keyPath) || !fs.existsSync(this.config.certPath)) {
          throw new Error(`SSL certificates not found. Key: ${this.config.keyPath}, Cert: ${this.config.certPath}`);
        }

        this.server = https.createServer({
          key: fs.readFileSync(this.config.keyPath),
          cert: fs.readFileSync(this.config.certPath),
        });
        this.log('info', 'HTTPS server created');
      } else {
        const http = require('http');
        this.server = http.createServer();
        this.log('warn', 'HTTP server created (not secure)');
      }

      this.wss = new WebSocket.Server({ 
        server: this.server,
        maxPayload: 1024 * 1024 * 10 // 10MB max payload
      });

      this.setupWebSocketHandlers();
      this.server.listen(this.config.port, () => {
        this.log('info', `MPI WebSocket server listening on port ${this.config.port}`);
        this.log('info', `Protocol: ${this.config.useHttps ? 'WSS' : 'WS'}`);
      });

      // ハートビート設定
      this.setupHeartbeat();

    } catch (error) {
      this.log('error', `Failed to initialize server: ${error.message}`);
      throw error;
    }
  }

  // WebSocketイベントハンドラ設定
  setupWebSocketHandlers() {
    this.wss.on('connection', (ws, req) => {
      const clientId = this.totalNodes++;
      const clientInfo = {
        id: clientId,
        socket: ws,
        connectedAt: Date.now(),
        lastPing: Date.now(),
        procnum: 0
      };

      ws.clientId = clientId;
      ws.isAlive = true;

      // Ping/Pong for heartbeat
      ws.on('pong', () => {
        ws.isAlive = true;
        clientInfo.lastPing = Date.now();
      });

      this.log('debug', `Client ${clientId} connected from ${req.socket.remoteAddress} (mode: ${this.getModeName()})`);

      ws.on('message', (message, isBinary) => {
        this.handleMessage(ws, clientId, message, isBinary);
      });

      ws.on('close', (code, reason) => {
        this.handleDisconnection(clientId, code, reason);
      });

      ws.on('error', (error) => {
        this.log('error', `WebSocket error for client ${clientId}: ${error.message}`);
      });

      // 最大接続数チェック
      if (this.totalNodes > this.config.maxClients) {
        this.log('warn', `Max clients exceeded. Closing connection for client ${clientId}`);
        ws.close(1013, 'Server overloaded');
        return;
      }
    });
  }

  // ハートビート設定
  setupHeartbeat() {
    this.heartbeatTimer = setInterval(() => {
      this.wss.clients.forEach((ws) => {
        if (!ws.isAlive) {
          this.log('debug', `Client ${ws.clientId} failed heartbeat check`);
          return ws.terminate();
        }
        ws.isAlive = false;
        ws.ping();
      });
    }, this.config.heartbeatInterval);
  }

  // メッセージ処理
  handleMessage(ws, clientId, message, isBinary) {
    try {
      if (message.length < 12) {
        this.log('warn', `Invalid message length from client ${clientId}: ${message.length}`);
        return;
      }

      const header = new Uint8Array(message.slice(0, 12));
      const command = header[0];
      const [cmdVal1, cmdVal2, cmdVal3] = this.parseHeader(header);

      this.log('debug', `Client ${clientId}: command=${command}, values=[${cmdVal1},${cmdVal2},${cmdVal3}]`);

      if (this.mode === this.MODE.PREPARE) {
        this.handlePrepareMode(ws, clientId, command, header, [cmdVal1, cmdVal2, cmdVal3]);
      } else if (this.mode === this.MODE.RELAY) {
        this.handleRelayMode(ws, clientId, command, message, [cmdVal1, cmdVal2, cmdVal3]);
      }
    } catch (error) {
      this.log('error', `Error handling message from client ${clientId}: ${error.message}`);
    }
  }

  // PREPARE モードの処理
  handlePrepareMode(ws, clientId, command, header, values) {
    const [cmdVal1, cmdVal2, cmdVal3] = values;

    switch (command) {
      case this.COMMAND.MPIRUN:
        this.expectedProcSize = header[1];
        this.arg = header[2];
        this.log('info', `MPI Run requested: processes=${this.expectedProcSize}, arg=${this.arg}`);
        
        if (this.expectedProcSize > this.totalSlots) {
          this.log('error', `Insufficient slots: requested=${this.expectedProcSize}, available=${this.totalSlots}`);
          return;
        }
        
        this.allocateMpiRanks(this.arg, this.expectedProcSize);
        this.mode = this.MODE.RELAY;
        this.log('info', 'Switched to RELAY mode');
        break;

      case this.COMMAND.SEND_SLOTS:
        const slots = header[1];
        this.totalSlots += slots;

        const clientInfo = {
          socket: ws,
          procnum: slots,
          connectedAt: Date.now()
        };
        this.clients.set(clientId, clientInfo);

        const role = clientId === 0 ? this.NODE_ROLE.HOST : this.NODE_ROLE.REMOTE;
        const roleResponse = new Uint8Array([this.COMMAND.SEND_ROLE, role]);
        ws.send(roleResponse);

        this.log('info', `Client ${clientId} registered: slots=${slots}, role=${role === this.NODE_ROLE.HOST ? 'HOST' : 'REMOTE'}, total_slots=${this.totalSlots}`);
        break;

      default:
        this.log('warn', `Unknown command in PREPARE mode: ${command} from client ${clientId}`);
    }
  }

  // RELAY モードの処理
  handleRelayMode(ws, clientId, command, message, values) {
    const [cmdVal1, cmdVal2, cmdVal3] = values;

    switch (command) {
      case this.MESSAGE_TYPE.BARRIER:
        if (!this.initComplete) {
          this.processes.set(cmdVal2, ws);
          this.log('debug', `Process ${cmdVal2} registered for barrier (${this.processes.size}/${this.expectedProcSize})`);
          
          if (this.processes.size === this.expectedProcSize) {
            this.broadcastToAllProcesses(message);
            this.initComplete = true;
            this.log('info', `✅ MPI Initialization Complete (${this.processes.size} processes)`);
          }
        } else {
          this.log('debug', `Barrier broadcast to all processes`);
          this.broadcastToAllProcesses(message);
        }
        break;

      case this.MESSAGE_TYPE.TRANSPORT:
        this.log('debug', `Transport message: ${cmdVal2} -> ${cmdVal3}`);
        this.sendDataToProcess(cmdVal3, message);
        break;

      default:
        this.log('warn', `Unknown command in RELAY mode: ${command} from client ${clientId}`);
    }
  }

  // 切断処理
  handleDisconnection(clientId, code, reason) {
    this.log('info', `Client ${clientId} disconnected (code: ${code}, reason: ${reason || 'none'})`);
    
    // クライアント情報のクリーンアップ
    this.clients.delete(clientId);
    
    // プロセス情報のクリーンアップ
    for (const [procId, ws] of this.processes.entries()) {
      if (ws.clientId === clientId) {
        this.processes.delete(procId);
        this.log('debug', `Process ${procId} removed from processes map`);
      }
    }

    // 重要なクライアントが切断された場合はリセット
    if (this.clients.size === 0 && this.mode === this.MODE.RELAY) {
      this.log('warn', 'All clients disconnected, resetting server state');
      this.reset();
    }
  }

  // ヘッダー解析
  parseHeader(header) {
    const values = [];
    for (let i = 0; i < 3; i++) {
      let value = 0;
      for (let j = 0; j < 4; j++) {
        value += header[4 * i + j] * (256 ** j);
      }
      values.push(value);
    }
    return values;
  }

  // 全プロセスにブロードキャスト
  broadcastToAllProcesses(message) {
    for (let i = 0; i < this.expectedProcSize; i++) {
      this.sendDataToProcess(i, message);
    }
  }

  // クライアントにデータ送信
  sendDataToClient(clientId, message) {
    const client = this.clients.get(clientId)?.socket;
    if (client?.readyState === WebSocket.OPEN) {
      client.send(message);
      return true;
    }
    this.log('debug', `Failed to send to client ${clientId}: not connected`);
    return false;
  }

  // プロセスにデータ送信
  sendDataToProcess(procId, message) {
    const proc = this.processes.get(procId);
    if (proc?.readyState === WebSocket.OPEN) {
      proc.send(message);
      return true;
    }
    this.log('debug', `Failed to send to process ${procId}: not connected`);
    return false;
  }

  // MPIランク割り当て
  allocateMpiRanks(arg, procSize) {
    if (procSize > this.totalSlots) {
      this.log('error', `Invalid procsize: ${procSize} exceeds total available slots: ${this.totalSlots}`);
      return false;
    }

    let remaining = procSize;
    let rankStart = 0;

    this.log('info', `Allocating MPI ranks: ${procSize} processes across ${this.clients.size} clients`);

    for (const [clientId, clientInfo] of this.clients.entries()) {
      const { procnum } = clientInfo;
      const ranksToAssign = Math.min(remaining, procnum);
      const rankEnd = rankStart + ranksToAssign - 1;

      const buffer = new Uint8Array([
        this.COMMAND.SEND_RANK,
        rankStart,
        rankEnd,
        procSize,
        arg
      ]);

      if (this.sendDataToClient(clientId, buffer.buffer)) {
        this.log('info', `Client ${clientId}: ranks ${rankStart}-${rankEnd} (${ranksToAssign} processes)`);
      }

      rankStart += ranksToAssign;
      remaining -= ranksToAssign;

      if (remaining <= 0) break;
    }

    return remaining === 0;
  }

  // ログ出力
  log(level, message) {
    const levels = { debug: 0, info: 1, warn: 2, error: 3 };
    const configLevel = levels[this.config.logLevel] || 1;
    
    if (levels[level] >= configLevel) {
      const timestamp = new Date().toISOString();
      const uptime = ((Date.now() - this.startTime) / 1000).toFixed(1);
      console.log(`[${timestamp}] [${uptime}s] [${level.toUpperCase()}] ${message}`);
    }
  }

  // 現在のモード名を取得
  getModeName() {
    return this.mode === this.MODE.PREPARE ? 'PREPARE' : 'RELAY';
  }

  // サーバー状態の取得
  getStatus() {
    return {
      mode: this.getModeName(),
      totalNodes: this.totalNodes,
      totalSlots: this.totalSlots,
      expectedProcSize: this.expectedProcSize,
      initComplete: this.initComplete,
      connectedClients: this.clients.size,
      registeredProcesses: this.processes.size,
      uptime: (Date.now() - this.startTime) / 1000
    };
  }

  // サーバー停止
  shutdown() {
    this.log('info', 'Shutting down MPI WebSocket server...');
    
    if (this.heartbeatTimer) {
      clearInterval(this.heartbeatTimer);
    }
    
    this.wss.clients.forEach(ws => {
      ws.close(1001, 'Server shutting down');
    });
    
    this.server.close(() => {
      this.log('info', 'Server shutdown complete');
    });
  }
}

// 使用例とサーバー起動
if (require.main === module) {
  // 設定オプション
  const config = {
    port: process.env.PORT || 8888,
    useHttps: process.env.USE_HTTPS !== 'false',
    keyPath: process.env.SSL_KEY_PATH || path.join(__dirname, 'certs', 'server-key.pem'),
    certPath: process.env.SSL_CERT_PATH || path.join(__dirname, 'certs', 'server-cert.pem'),
    logLevel: process.env.LOG_LEVEL || 'info',
    maxClients: parseInt(process.env.MAX_CLIENTS) || 100
  };

  const server = new MPIWebSocketServer({
  keyPath: "/Users/ranpe/test.com-key.pem",
  certPath: "/Users/ranpe/test.com.pem",
  port: 8888
});

  // グレースフルシャットダウン
  process.on('SIGINT', () => {
    console.log('\nReceived SIGINT, shutting down gracefully...');
    server.shutdown();
    process.exit(0);
  });

  process.on('SIGTERM', () => {
    console.log('Received SIGTERM, shutting down gracefully...');
    server.shutdown();
    process.exit(0);
  });

  // 定期的なステータス出力（デバッグ用）
  if (process.env.NODE_ENV === 'development') {
    setInterval(() => {
      console.log('Server Status:', server.getStatus());
    }, 30000);
  }
}

module.exports = MPIWebSocketServer;