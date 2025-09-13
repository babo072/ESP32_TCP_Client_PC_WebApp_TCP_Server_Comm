// server.js - ESP32 클라이언트와 통신하는 서버
const os = require('os');
const net = require('net');
const express = require('express');
const WebSocket = require('ws');
const path = require('path');

const app = express();
const httpServer = require('http').createServer(app);
const wss = new WebSocket.Server({ server: httpServer });

// 설정
const TCP_PORT = 8080;  // ESP32가 연결할 포트
const WEB_PORT = 3000;  // 웹 인터페이스 포트

// 연결된 클라이언트들 관리
let connectedESP32Clients = new Map();
let connectedWebClients = new Set();
let clientIdCounter = 1;

// 정적 파일 제공
app.use(express.static(__dirname));

// 메인 페이지
app.get('/', (req, res) => {
    res.sendFile(path.join(__dirname, 'index.html'));
});

// TCP 서버 생성 (ESP32 클라이언트용)
const tcpServer = net.createServer((socket) => {
    const clientId = clientIdCounter++;
    const clientInfo = {
        id: clientId,
        socket: socket,
        address: socket.remoteAddress,
        port: socket.remotePort,
        connectedAt: new Date(),
        lastActivity: new Date(),
        messageCount: 0
    };
    
    connectedESP32Clients.set(clientId, clientInfo);
    
    console.log(`📱 ESP32 클라이언트 #${clientId} 연결됨: ${socket.remoteAddress}:${socket.remotePort}`);
    
    // 웹 클라이언트들에게 새 연결 알림
    broadcastToWebClients({
        type: 'esp32_connected',
        clientId: clientId,
        address: socket.remoteAddress,
        port: socket.remotePort,
        timestamp: new Date().toISOString()
    });
    
    // ESP32에서 데이터 수신
    socket.on('data', (data) => {
        const message = data.toString().trim();
        clientInfo.lastActivity = new Date();
        clientInfo.messageCount++;
        
        console.log(`📥 ESP32 #${clientId}에서 수신: "${message}"`);
        
        // 웹 클라이언트들에게 수신된 메시지 전송
        broadcastToWebClients({
            type: 'esp32_message',
            clientId: clientId,
            message: message,
            timestamp: new Date().toISOString()
        });
        
        // ESP32에게 응답 전송
        const response = `Server received: ${message}`;
        socket.write(response + '\n');
        
        console.log(`📤 ESP32 #${clientId}에게 응답: "${response}"`);
        
        // 웹 클라이언트들에게 응답 내용도 알림
        broadcastToWebClients({
            type: 'server_response',
            clientId: clientId,
            message: response,
            timestamp: new Date().toISOString()
        });
    });
    
    // ESP32 연결 종료
    socket.on('close', () => {
        console.log(`🔌 ESP32 클라이언트 #${clientId} 연결 종료됨`);
        connectedESP32Clients.delete(clientId);
        
        broadcastToWebClients({
            type: 'esp32_disconnected',
            clientId: clientId,
            timestamp: new Date().toISOString()
        });
    });
    
    // ESP32 연결 오류
    socket.on('error', (error) => {
        console.error(`❌ ESP32 클라이언트 #${clientId} 오류:`, error.message);
        connectedESP32Clients.delete(clientId);
        
        broadcastToWebClients({
            type: 'esp32_error',
            clientId: clientId,
            error: error.message,
            timestamp: new Date().toISOString()
        });
    });
    
    // 연결 타임아웃 설정
    socket.setTimeout(60000, () => {
        console.log(`⏰ ESP32 클라이언트 #${clientId} 타임아웃`);
        socket.destroy();
    });
});

// WebSocket 서버 (웹 클라이언트용)
wss.on('connection', (ws) => {
    connectedWebClients.add(ws);
    console.log('🌐 웹 클라이언트 연결됨');
    
    // 현재 연결된 ESP32 클라이언트 목록 전송
    const clientList = Array.from(connectedESP32Clients.values()).map(client => ({
        id: client.id,
        address: client.address,
        port: client.port,
        connectedAt: client.connectedAt,
        lastActivity: client.lastActivity,
        messageCount: client.messageCount
    }));
    
    ws.send(JSON.stringify({
        type: 'client_list',
        clients: clientList
    }));
    
    ws.on('message', (message) => {
        try {
            const data = JSON.parse(message);
            
            switch(data.type) {
                case 'send_to_esp32':
                    sendToESP32(data.clientId, data.message);
                    break;
                    
                case 'disconnect_esp32':
                    disconnectESP32(data.clientId);
                    break;
                    
                case 'get_status':
                    sendServerStatus(ws);
                    break;
                    
                case 'broadcast_to_all':
                    broadcastToAllESP32(data.message);
                    break;
            }
        } catch (error) {
            console.error('❌ WebSocket 메시지 파싱 오류:', error);
        }
    });
    
    ws.on('close', () => {
        connectedWebClients.delete(ws);
        console.log('🌐 웹 클라이언트 연결 해제됨');
    });
    
    ws.on('error', (error) => {
        console.error('❌ WebSocket 오류:', error);
        connectedWebClients.delete(ws);
    });
});

// 특정 ESP32에게 메시지 전송
function sendToESP32(clientId, message) {
    const client = connectedESP32Clients.get(clientId);
    if (client && client.socket) {
        try {
            client.socket.write(message + '\n');
            console.log(`📤 ESP32 #${clientId}에게 전송: "${message}"`);
            
            broadcastToWebClients({
                type: 'message_sent',
                clientId: clientId,
                message: message,
                timestamp: new Date().toISOString()
            });
        } catch (error) {
            console.error(`❌ ESP32 #${clientId} 전송 오류:`, error.message);
            
            broadcastToWebClients({
                type: 'send_error',
                clientId: clientId,
                error: error.message,
                timestamp: new Date().toISOString()
            });
        }
    } else {
        broadcastToWebClients({
            type: 'send_error',
            clientId: clientId,
            error: 'ESP32 클라이언트가 연결되어 있지 않습니다.',
            timestamp: new Date().toISOString()
        });
    }
}

// ESP32 연결 강제 종료
function disconnectESP32(clientId) {
    const client = connectedESP32Clients.get(clientId);
    if (client && client.socket) {
        client.socket.destroy();
        connectedESP32Clients.delete(clientId);
        console.log(`🔌 ESP32 #${clientId} 강제 연결 해제됨`);
    }
}

// 모든 ESP32에게 브로드캐스트
function broadcastToAllESP32(message) {
    let sentCount = 0;
    
    connectedESP32Clients.forEach((client, clientId) => {
        try {
            client.socket.write(message + '\n');
            sentCount++;
        } catch (error) {
            console.error(`❌ ESP32 #${clientId} 브로드캐스트 오류:`, error.message);
        }
    });
    
    console.log(`📢 ${sentCount}개 ESP32에게 브로드캐스트: "${message}"`);
    
    broadcastToWebClients({
        type: 'broadcast_sent',
        message: message,
        sentCount: sentCount,
        timestamp: new Date().toISOString()
    });
}

// 웹 클라이언트들에게 브로드캐스트
function broadcastToWebClients(data) {
    const message = JSON.stringify(data);
    connectedWebClients.forEach(ws => {
        if (ws.readyState === WebSocket.OPEN) {
            ws.send(message);
        }
    });
}

// 서버 상태 전송
function sendServerStatus(ws) {
    const status = {
        type: 'server_status',
        esp32Clients: connectedESP32Clients.size,
        webClients: connectedWebClients.size,
        tcpPort: TCP_PORT,
        webPort: WEB_PORT,
        localIP: getLocalIP(),  // 이 줄 추가
        uptime: process.uptime(),
        timestamp: new Date().toISOString()
    };
    
    ws.send(JSON.stringify(status));
}

// 서버 시작 전에 이 함수를 추가하세요
function getLocalIP() {
    const interfaces = os.networkInterfaces();
    for (const name of Object.keys(interfaces)) {
        for (const interface of interfaces[name]) {
            // IPv4이고 내부 IP가 아닌 것
            if (interface.family === 'IPv4' && !interface.internal) {
                return interface.address;
            }
        }
    }
    return 'localhost';
}

// TCP 서버 시작
tcpServer.listen(TCP_PORT, () => {
    console.log(`🔌 TCP 서버가 포트 ${TCP_PORT}에서 ESP32 클라이언트를 기다리고 있습니다.`);
});

// 웹 서버 시작
httpServer.listen(WEB_PORT, () => {
    const localIP = getLocalIP();  // 이 줄 추가
    console.log(`🌐 웹 서버가 포트 ${WEB_PORT}에서 실행 중입니다.`);
    console.log(`📱 브라우저에서 http://localhost:${WEB_PORT} 으로 접속하세요.`);
    console.log('');
    console.log('📋 사용법:');
    console.log('1. ESP32 코드에서 serverIP를 이 PC의 IP로 변경');
    console.log('2. ESP32 코드를 업로드하고 실행');
    console.log('3. 웹 인터페이스에서 ESP32와 통신');
    console.log('');
    console.log('💡 이 PC의 IP 주소를 확인하려면:');
    console.log('   Windows: ipconfig');
    console.log('   Mac/Linux: ifconfig');
});

// TCP 서버 오류 처리
tcpServer.on('error', (error) => {
    console.error('❌ TCP 서버 오류:', error);
    if (error.code === 'EADDRINUSE') {
        console.log(`포트 ${TCP_PORT}이 이미 사용 중입니다. 다른 포트를 사용하거나 해당 프로세스를 종료하세요.`);
    }
});

// 우아한 종료 처리
process.on('SIGINT', () => {
    console.log('\n🛑 서버를 종료합니다...');
    
    // 모든 ESP32 클라이언트에게 종료 알림
    connectedESP32Clients.forEach((client) => {
        try {
            client.socket.write('SERVER_SHUTTING_DOWN\n');
            client.socket.destroy();
        } catch (error) {
            // 무시
        }
    });
    
    tcpServer.close(() => {
        console.log('🔌 TCP 서버가 종료되었습니다.');
    });
    
    httpServer.close(() => {
        console.log('🌐 웹 서버가 종료되었습니다.');
        process.exit(0);
    });
});

// 주기적으로 연결 상태 확인 (30초마다)
setInterval(() => {
    connectedESP32Clients.forEach((client, clientId) => {
        const timeSinceLastActivity = Date.now() - client.lastActivity.getTime();
        if (timeSinceLastActivity > 120000) { // 2분 이상 비활성
            console.log(`⚠️ ESP32 #${clientId} 비활성 상태 (${Math.floor(timeSinceLastActivity/1000)}초)`);
        }
    });
}, 30000);