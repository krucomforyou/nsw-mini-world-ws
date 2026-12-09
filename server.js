/**
 * NSW Mini World — Realtime WebSocket Server (In-Memory)
 * แยกเฉพาะการซิงก์ตำแหน่งตัวละคร (20Hz) และการส่งกระสุน/ดาเมจ/สกิล (0ms instant relay)
 * โดยยังใช้เว็บ PHP + MySQL เดิมจัดการล็อกอิน แต้ม ร้านค้า และสถานะการแข่งขัน
 */
const http = require('http');
const { WebSocketServer, WebSocket } = require('ws');

const PORT = Number(process.env.PORT || 3001);
const TICK_MS = 50; // 20 ticks/sec (50ms)

// เก็บสถานะผู้เล่นทั้งหมดใน RAM (ไม่ต้องแตะ MySQL ระหว่างเล่น)
const clients = new Map();  // ws -> playerState
const codeToWs = new Map(); // student_code -> ws (ป้องกันร่างซ้ำเมื่อรีเฟรช/ต่อใหม่ทันที)

function removeClient(ws) {
    const pl = clients.get(ws);
    if (pl && codeToWs.get(pl.student_code) === ws) {
        codeToWs.delete(pl.student_code);
    }
    clients.delete(ws);
}

const server = http.createServer((req, res) => {
    res.writeHead(200, {
        'Content-Type': 'application/json; charset=utf-8',
        'Access-Control-Allow-Origin': '*'
    });
    let mainCount = 0, arenaCount = 0;
    const activeRooms = new Set();
    for (const p of clients.values()) {
        if (p.room_id > 0) {
            arenaCount++;
            activeRooms.add(p.room_id);
        } else {
            mainCount++;
        }
    }
    res.end(JSON.stringify({
        status: 'ok',
        service: 'nsw-mini-world-ws',
        online: clients.size,
        main_map: mainCount,
        arena: arenaCount,
        active_rooms: activeRooms.size,
        server_now: Date.now()
    }));
});

const wss = new WebSocketServer({ server });

function clamp(v, min, max) {
    const n = Number(v);
    if (!Number.isFinite(n)) return min;
    return Math.max(min, Math.min(max, n));
}

function normalizeRoomId(data) {
    if (data && data.room_id !== undefined && data.room_id !== null) {
        return Math.round(clamp(data.room_id, 0, 999999));
    }
    return (data && data.in_arena) ? 1 : 0;
}

function broadcastEvents(senderWs, roomId, events) {
    if (!Array.isArray(events) || events.length === 0) return;
    const now = Date.now();
    const sender = clients.get(senderWs);
    const senderCode = sender ? sender.student_code : '';
    const formatted = [];
    for (let i = 0; i < Math.min(events.length, 16); i++) {
        const ev = events[i];
        if (!ev || typeof ev !== 'object') continue;
        const evType = ev.type;
        if (evType !== 'shot' && evType !== 'hit' && evType !== 'hskill') continue;
        if (evType === 'shot') ev.ts = now;
        formatted.push({
            sender_code: senderCode,
            event_type: evType,
            target_code: ev.target ? String(ev.target).slice(0, 50) : null,
            payload: JSON.stringify(ev)
        });
    }
    if (formatted.length === 0) return;
    const msg = JSON.stringify({
        type: 'events',
        room_id: roomId,
        server_now: now,
        events: formatted
    });
    for (const [ws, pl] of clients.entries()) {
        if (ws === senderWs) continue;
        if (ws.readyState !== WebSocket.OPEN) continue;
        if (pl.room_id !== roomId) continue;
        ws.send(msg);
    }
}

wss.on('connection', (ws) => {
    ws.isAlive = true;
    ws.on('pong', () => { ws.isAlive = true; });

    ws.on('message', (raw) => {
        if (raw.length > 8192) return; // ป้องกันแพ็กเก็ตใหญ่ผิดปกติ
        let data;
        try { data = JSON.parse(raw.toString()); } catch (e) { return; }
        if (!data || typeof data !== 'object') return;

        const now = Date.now();

        if (data.type === 'state') {
            const code = String(data.code || '').trim().slice(0, 50);
            if (!code) return;
            // หากผู้เล่นรหัสเดียวกันเชื่อมต่อเข้ามาใหม่ ให้ตัดการเชื่อมต่อเก่าทิ้งทันที (ไม่ให้มีร่างซ้ำ)
            const oldWs = codeToWs.get(code);
            if (oldWs && oldWs !== ws) {
                clients.delete(oldWs);
                try { oldWs.terminate(); } catch (e) {}
            }
            codeToWs.set(code, ws);

            const prev = clients.get(ws) || {
                student_code: code,
                active_chat: null,
                chat_until: 0
            };

            const nextChat = (typeof data.chat === 'string' && data.chat.trim() !== '')
                ? data.chat.trim().slice(0, 60)
                : null;
            if (nextChat) {
                prev.active_chat = nextChat;
                prev.chat_until = now + 5000;
            } else if (prev.chat_until && now > prev.chat_until) {
                prev.active_chat = null;
                prev.chat_until = 0;
            }

            const roomId = normalizeRoomId(data);
            const state = {
                student_code: code,
                display_name: String(data.name || code).trim().slice(0, 50),
                class_short: String(data.cls || '').trim().slice(0, 25),
                pos_x: Math.round(clamp(data.x ?? 1400, 60, 2740)),
                pos_y: Math.round(clamp(data.y ?? 1000, 60, 1940)),
                is_moving: data.moving ? 1 : 0,
                dir: ['up', 'down', 'left', 'right'].includes(data.dir) ? data.dir : 'down',
                aim_angle: Number(clamp(data.aim_angle ?? 1.57, -10, 10).toFixed(2)),
                hp: Math.round(clamp(data.hp ?? 100, 0, 999)),
                max_hp: Math.round(clamp(data.max_hp ?? 100, 100, 999)),
                level: Math.round(clamp(data.level ?? 1, 1, 99)),
                kills: Math.round(clamp(data.kills ?? 0, 0, 9999)),
                room_id: roomId,
                in_arena: roomId > 0 ? 1 : 0,
                hero_id: String(data.hero_id || 'adventurer').slice(0, 40),
                outfit_id: String(data.outfit_id || 'default').slice(0, 40),
                weapon_id: String(data.weapon_id || 'spellbook').slice(0, 40),
                active_chat: prev.active_chat,
                chat_until: prev.chat_until,
                is_afk: 0,
                last_seen: now
            };
            clients.set(ws, state);

            if (Array.isArray(data.events) && data.events.length > 0) {
                broadcastEvents(ws, state.room_id, data.events);
            }
        } else if (data.type === 'events') {
            const pl = clients.get(ws);
            const roomId = pl ? pl.room_id : normalizeRoomId(data);
            broadcastEvents(ws, roomId, data.events);
        }
    });

    ws.on('close', () => {
        removeClient(ws);
    });
    ws.on('error', () => {
        removeClient(ws);
    });
});

// ส่ง Snapshot ตำแหน่งผู้เล่นทุก 50ms (20Hz) แยกตามห้อง (room_id = 0 คือแผนที่หลัก, > 0 คือแต่ละห้องประลอง)
setInterval(() => {
    if (clients.size === 0) return;
    const now = Date.now();
    const rooms = new Map();

    for (const [ws, pl] of clients.entries()) {
        if (ws.readyState !== WebSocket.OPEN) {
            removeClient(ws);
            continue;
        }
        if (pl.chat_until && now > pl.chat_until) {
            pl.active_chat = null;
            pl.chat_until = 0;
        }
        pl.is_afk = (now - pl.last_seen > 6000) ? 1 : 0;
        const rid = pl.room_id || 0;
        if (!rooms.has(rid)) rooms.set(rid, []);
        rooms.get(rid).push({
            student_code: pl.student_code,
            display_name: pl.display_name,
            class_short: pl.class_short,
            pos_x: pl.pos_x,
            pos_y: pl.pos_y,
            is_moving: pl.is_moving,
            dir: pl.dir,
            aim_angle: pl.aim_angle,
            hp: pl.hp,
            max_hp: pl.max_hp,
            level: pl.level,
            kills: pl.kills,
            room_id: rid,
            hero_id: pl.hero_id,
            outfit_id: pl.outfit_id,
            weapon_id: pl.weapon_id,
            is_afk: pl.is_afk,
            active_chat: pl.active_chat
        });
    }

    const payloads = new Map();
    for (const [rid, list] of rooms.entries()) {
        if (list.length > 0) {
            payloads.set(rid, JSON.stringify({ type: 'snapshot', room_id: rid, server_now: now, players: list }));
        }
    }

    for (const [ws, pl] of clients.entries()) {
        if (ws.readyState !== WebSocket.OPEN) continue;
        const msg = payloads.get(pl.room_id || 0);
        if (msg) ws.send(msg);
    }
}, TICK_MS);

// Heartbeat ตรวจสอบการเชื่อมต่อที่หลุดค้างทุก 25 วินาที
setInterval(() => {
    for (const ws of wss.clients) {
        if (ws.isAlive === false) {
            removeClient(ws);
            ws.terminate();
            continue;
        }
        ws.isAlive = false;
        ws.ping();
    }
}, 25000);

server.listen(PORT, () => {
    console.log(`[NSW Mini World WS] Listening on port ${PORT}`);
});
