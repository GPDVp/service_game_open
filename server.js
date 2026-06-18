// =============================================
// server.js - سرور WebSocket پیشرفته برای سیستم دوستان
// =============================================
const WebSocket = require('ws');
const server = new WebSocket.Server({ port: process.env.PORT || 3000 });

// ========== ذخیره‌سازی داده‌ها ==========
const players = new Map();          // player_id -> { ws, character, online, room }
const rooms = new Map();            // room_id -> Set of player_ids
const pendingRequests = new Map();  // from_id -> to_id

// ========== آمار سرور ==========
const stats = {
    connections: 0,
    totalConnections: 0,
    messagesSent: 0,
    messagesReceived: 0,
    roomsCreated: 0,
    startTime: Date.now()
};

// ========== تابع لاگ ==========
function log(message, type = 'info') {
    const timestamp = new Date().toLocaleTimeString('fa-IR');
    const colors = {
        info: '\x1b[36m',
        success: '\x1b[32m',
        error: '\x1b[31m',
        warn: '\x1b[33m',
        reset: '\x1b[0m'
    };
    console.log(`${colors[type]}[${timestamp}]${colors.reset} ${message}`);
}

// ========== تابع تولید شناسه روم ==========
function generateRoomId() {
    return 'room_' + Math.random().toString(36).substring(2, 8);
}

// ========== مدیریت اتصال ==========
server.on('connection', (ws, req) => {
    let player_id = null;
    let character = null;
    let room_id = null;
    
    stats.connections++;
    stats.totalConnections++;
    
    log(`🔗 اتصال جدید | IP: ${req.socket.remoteAddress} | کل: ${stats.connections}`, 'info');
    
    // ========== دریافت پیام ==========
    ws.on('message', (data) => {
        try {
            const msg = JSON.parse(data.toString());
            stats.messagesReceived++;
            
            log(`📨 ${msg.type} | از: ${player_id || 'unknown'}`, 'info');
            
            switch (msg.type) {
                // ===== احراز هویت =====
                case 'auth':
                    player_id = msg.player_id;
                    character = msg.character;
                    
                    if (players.has(player_id)) {
                        const oldPlayer = players.get(player_id);
                        if (oldPlayer.ws.readyState === WebSocket.OPEN) {
                            oldPlayer.ws.close(1000, 'reconnect');
                        }
                    }
                    
                    players.set(player_id, { ws, character, online: true, room: null });
                    
                    ws.send(JSON.stringify({
                        type: 'auth_ok',
                        player_id: player_id,
                        character: character,
                        server_time: Date.now()
                    }));
                    
                    log(`✅ ${player_id} احراز هویت شد (${character})`, 'success');
                    
                    // اطلاع به دوستان که آنلاین شده
                    for (const [id, player] of players) {
                        if (id !== player_id && player.online) {
                            player.ws.send(JSON.stringify({
                                type: 'friend_online',
                                player_id: player_id,
                                character: character
                            }));
                        }
                    }
                    break;
                
                // ===== درخواست دوست =====
                case 'friend_request':
                    const to_id = msg.to_id;
                    const from_id = msg.from_id;
                    const target = players.get(to_id);
                    
                    if (!target || !target.online) {
                        ws.send(JSON.stringify({
                            type: 'error',
                            message: 'دوست شما آفلاین است یا وجود ندارد'
                        }));
                        log(`❌ درخواست به ${to_id} ناموفق (آفلاین)`, 'error');
                        break;
                    }
                    
                    // ذخیره درخواست
                    pendingRequests.set(from_id, to_id);
                    
                    // ارسال درخواست به دوست
                    target.ws.send(JSON.stringify({
                        type: 'friend_request',
                        from_id: from_id,
                        character: msg.character
                    }));
                    
                    // ارسال وضعیت آنلاین به فرستنده
                    ws.send(JSON.stringify({
                        type: 'friend_online',
                        player_id: to_id,
                        character: target.character
                    }));
                    
                    log(`📩 درخواست از ${from_id} به ${to_id}`, 'info');
                    break;
                
                // ===== قبول درخواست =====
                case 'friend_request_accepted':
                    const accept_from = msg.from_id;
                    const accept_to = msg.to_id;
                    const accept_character = msg.character;
                    
                    // ایجاد روم جدید
                    room_id = generateRoomId();
                    
                    // اضافه کردن به روم
                    const from_player = players.get(accept_from);
                    const to_player = players.get(accept_to);
                    
                    if (from_player) {
                        from_player.room = room_id;
                    }
                    if (to_player) {
                        to_player.room = room_id;
                    }
                    
                    if (!rooms.has(room_id)) {
                        rooms.set(room_id, new Set());
                    }
                    rooms.get(room_id).add(accept_from);
                    rooms.get(room_id).add(accept_to);
                    stats.roomsCreated++;
                    
                    // ارسال به هر دو
                    if (from_player && from_player.online) {
                        from_player.ws.send(JSON.stringify({
                            type: 'friend_request_accepted',
                            from_id: accept_to,
                            to_id: accept_from,
                            character: accept_character,
                            room_id: room_id
                        }));
                    }
                    
                    if (to_player && to_player.online) {
                        to_player.ws.send(JSON.stringify({
                            type: 'friend_request_accepted',
                            from_id: accept_from,
                            to_id: accept_to,
                            character: to_player.character || Global.selected_character,
                            room_id: room_id
                        }));
                    }
                    
                    // پاک کردن درخواست
                    pendingRequests.delete(accept_from);
                    
                    log(`🎮 روم ${room_id} ایجاد شد | ${accept_from} ↔ ${accept_to}`, 'success');
                    break;
                
                // ===== رد درخواست =====
                case 'friend_request_rejected':
                    const reject_from = msg.from_id;
                    const reject_to = msg.to_id;
                    
                    const reject_target = players.get(reject_from);
                    if (reject_target && reject_target.online) {
                        reject_target.ws.send(JSON.stringify({
                            type: 'friend_request_rejected',
                            from_id: reject_to
                        }));
                    }
                    
                    pendingRequests.delete(reject_from);
                    log(`❌ درخواست از ${reject_from} به ${reject_to} رد شد`, 'warn');
                    break;
                
                // ===== پینگ =====
                case 'ping':
                    ws.send(JSON.stringify({
                        type: 'pong',
                        server_time: Date.now()
                    }));
                    stats.messagesSent++;
                    break;
                
                // ===== قطع اتصال =====
                case 'disconnect':
                    log(`🔌 ${player_id || 'unknown'} درخواست قطع کرد`, 'warn');
                    ws.close(1000, 'client_disconnect');
                    break;
                
                default:
                    log(`⚠️ نوع پیام ناشناخته: ${msg.type}`, 'warn');
                    ws.send(JSON.stringify({
                        type: 'error',
                        message: 'نوع پیام نامعتبر'
                    }));
            }
            
        } catch (error) {
            log(`❌ خطا در پردازش پیام: ${error.message}`, 'error');
            ws.send(JSON.stringify({
                type: 'error',
                message: 'خطا در پردازش پیام'
            }));
        }
    });
    
    // ========== قطع اتصال ==========
    ws.on('close', (code, reason) => {
        stats.connections--;
        
        if (player_id) {
            const player = players.get(player_id);
            if (player) {
                player.online = false;
                
                // خروج از روم
                if (player.room && rooms.has(player.room)) {
                    const room = rooms.get(player.room);
                    room.delete(player_id);
                    if (room.size === 0) {
                        rooms.delete(player.room);
                        log(`🗑️ روم ${player.room} حذف شد (خالی)`, 'info');
                    }
                }
                
                // اطلاع به دوستان
                for (const [id, p] of players) {
                    if (id !== player_id && p.online) {
                        p.ws.send(JSON.stringify({
                            type: 'friend_offline',
                            player_id: player_id
                        }));
                    }
                }
            }
            
            log(`❌ ${player_id} قطع شد | کد: ${code} | دلیل: ${reason || 'normal'} | کل: ${stats.connections}`, 'error');
        }
    });
    
    // ========== خطا ==========
    ws.on('error', (error) => {
        log(`❌ خطای WebSocket: ${error.message}`, 'error');
    });
});

// ========== پینگ خودکار ==========
setInterval(() => {
    for (const [id, player] of players) {
        if (player.online && player.ws.readyState === WebSocket.OPEN) {
            player.ws.ping();
        }
    }
}, 30000);

// ========== نمایش آمار ==========
setInterval(() => {
    const uptime = Math.floor((Date.now() - stats.startTime) / 1000);
    const hours = Math.floor(uptime / 3600);
    const minutes = Math.floor((uptime % 3600) / 60);
    const seconds = uptime % 60;
    
    log(`📊 آمار | اتصالات: ${stats.connections} | روم‌ها: ${rooms.size} | پیام‌ها: ${stats.messagesSent}/${stats.messagesReceived} | آپتایم: ${hours}h ${minutes}m ${seconds}s`, 'info');
}, 60000);

// ========== نمایش اطلاعات سرور ==========
log(`🚀 سرور WebSocket روی پورت ${process.env.PORT || 3000} اجرا شد`, 'success');
log(`📡 آدرس: wss://test-mi6z.onrender.com`, 'info');
log(`👥 حداکثر ۲ نفر در هر روم`, 'info');
log(`💡 برای تست: wscat -c wss://test-mi6z.onrender.com`, 'info');

// ========== مدیریت خروج ==========
process.on('SIGINT', () => {
    log('🛑 خروج از سرور...', 'warn');
    
    for (const [id, player] of players) {
        if (player.ws.readyState === WebSocket.OPEN) {
            player.ws.close(1000, 'server_shutdown');
        }
    }
    
    server.close(() => {
        log('✅ سرور بسته شد', 'success');
        process.exit(0);
    });
});