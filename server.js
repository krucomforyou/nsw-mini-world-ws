/**
 * NSW Mini World, Pixel Arena Online & NSW After Bell — Realtime WebSocket Server (In-Memory)
 * รองรับ 3 ระบบแยกห้องขาดจากกันใน RAM:
 * 1) NSW Mini World (20Hz + 0ms relay)
 * 2) Pixel Arena Online (pa_* : Town 20Hz + Chat + Matchmaking + 1v1 PvP Realtime)
 * 3) NSW After Bell     (ab_* : School Lobby 20Hz + Chat + Matchmaking + 1v1 PvP Realtime)
 */
const http = require('http');
const { WebSocketServer, WebSocket } = require('ws');

const PORT = Number(process.env.PORT || 3001);
const TICK_MS = 50; // 20 ticks/sec (50ms)

// เก็บสถานะผู้เล่น NSW Mini World ทั้งหมดใน RAM
const clients = new Map();  // ws -> playerState
const codeToWs = new Map(); // student_code -> ws

function clamp(v, min, max) {
    const n = Number(v);
    if (!Number.isFinite(n)) return min;
    return Math.max(min, Math.min(max, n));
}

function sendJson(ws, obj) {
    if (!ws || ws.readyState !== WebSocket.OPEN) return;
    try { ws.send(JSON.stringify(obj)); } catch (e) {}
}

// =========================================================================
// ⚔️ Reusable Arena Room Engine (แยกห้องอิสระสำหรับ Pixel Arena & After Bell)
// =========================================================================
function createArenaRoom(cfg) {
    const prefix = cfg.prefix; // 'pa_' หรือ 'ab_'
    const roomClients = new Map(); // ws -> player
    const idToWs = new Map();      // id -> ws
    const queue = [];              // ws[]
    const matches = new Map();     // matchId -> match
    let matchSeq = 1;

    // ===== Battle Royale Multi-Room Manager (รองรับหลายห้อง & มากกว่า 10 คน/ห้อง) =====
    const brRooms = new Map();     // brId -> room
    let brSeq = 1;

    function packBrRoomSummary(r) {
        const hostPl = r.hostWs ? roomClients.get(r.hostWs) : null;
        return {
            id: r.id,
            name: r.name,
            hostName: hostPl ? hostPl.name : '-',
            count: r.wsSet.size,
            maxPlayers: r.maxPlayers,
            phase: r.phase
        };
    }

    function packBrRoomDetail(r) {
        const players = [];
        for (const w of r.wsSet) {
            const p = roomClients.get(w);
            if (!p) continue;
            players.push({
                id: p.id, name: p.name, cls: p.cls || '',
                isStaff: !!p.isStaff, isAdmin: !!p.isAdmin,
                level: p.level, rating: p.rating,
                isHost: w === r.hostWs
            });
        }
        return {
            id: r.id, name: r.name, maxPlayers: r.maxPlayers,
            phase: r.phase, hostId: r.hostId, players
        };
    }

    function broadcastBrRoomList() {
        const list = [];
        for (const r of brRooms.values()) {
            if (r.phase === 'lobby' || r.phase === 'countdown' || r.phase === 'fight') {
                list.push(packBrRoomSummary(r));
            }
        }
        const msg = JSON.stringify({ type: T('br_rooms'), rooms: list });
        for (const [w, p] of roomClients.entries()) {
            if (w.readyState === WebSocket.OPEN && p.mode === 'town' && !p.matchId) {
                try { w.send(msg); } catch (e) {}
            }
        }
    }

    function broadcastToBrRoom(r, obj, exceptWs) {
        const msg = JSON.stringify(obj);
        for (const w of r.wsSet) {
            if (w === exceptWs || w.readyState !== WebSocket.OPEN) continue;
            try { w.send(msg); } catch (e) {}
        }
    }

    function finishBrRoom(r) {
        if (!r || !brRooms.has(r.id) || r.phase === 'done') return;
        clearTimeout(r.timer);
        r.phase = 'done';
        let winnerName = '-';
        for (const w of r.wsSet) {
            const p = roomClients.get(w);
            if (p && !p.dead) {
                winnerName = p.name;
                sendJson(w, {
                    type: T('br_end'), roomId: r.id,
                    placement: 1, total: r.total, kills: p.brKills || 0, winnerName
                });
            }
        }
        for (const w of r.wsSet) {
            const p = roomClients.get(w);
            if (p && p.brRoomId === r.id) { p.brRoomId = null; p.mode = 'town'; p.dead = false; }
        }
        brRooms.delete(r.id);
        broadcastBrRoomList();
    }

    function leaveBrRoom(ws) {
        const pl = roomClients.get(ws);
        if (!pl || !pl.brRoomId) return;
        const r = brRooms.get(pl.brRoomId);
        pl.brRoomId = null;
        pl.mode = 'town';
        if (!r) return;
        r.wsSet.delete(ws);

        if (r.wsSet.size === 0) {
            clearTimeout(r.timer);
            brRooms.delete(r.id);
            broadcastBrRoomList();
            return;
        }
        if (r.hostWs === ws) {
            const nextWs = r.wsSet.values().next().value;
            const nextPl = roomClients.get(nextWs);
            r.hostWs = nextWs;
            r.hostId = nextPl ? nextPl.id : '';
        }
        if (r.phase === 'lobby') {
            broadcastToBrRoom(r, { type: T('br_room_update'), room: packBrRoomDetail(r) });
        } else if (r.phase === 'fight' || r.phase === 'countdown') {
            let alive = 0;
            for (const w of r.wsSet) {
                const p = roomClients.get(w);
                if (p && !p.dead) alive++;
            }
            broadcastToBrRoom(r, { type: T('br_elim'), roomId: r.id, victimId: pl.id, victimName: pl.name, killerId: '', killerName: '', alive });
            if (alive <= 1) finishBrRoom(r);
        }
        broadcastBrRoomList();
    }

    function startBrRoom(r) {
        if (!r || r.phase !== 'lobby' || r.wsSet.size < 2) return;
        r.phase = 'countdown';
        r.total = r.wsSet.size;
        r.zone = {
            x: 512, y: 420, r: 475, maxR: 475, minR: 46,
            targetX: 512 + Math.round((Math.random() - 0.5) * 180),
            targetY: 420 + Math.round((Math.random() - 0.5) * 120),
            waitT: 8, shrinkRate: 4.8
        };

        const wsArr = Array.from(r.wsSet);
        const players = [];
        // กระจายจุดเกิดรอบสนามโรงเรียนรองรับ 2–30 คนโดยไม่ซ้อนกัน
        const cx = 512, cy = 425, rx = 310, ry = 170;
        wsArr.forEach((w, idx) => {
            const p = roomClients.get(w);
            if (!p) return;
            const ang = (idx / wsArr.length) * Math.PI * 2;
            const sx = Math.round(clamp(cx + Math.cos(ang) * rx, 140, 860));
            const sy = Math.round(clamp(cy + Math.sin(ang) * ry, 240, 610));
            p.mode = 'arena';
            p.dead = false;
            p.brKills = 0;
            p.x = sx; p.y = sy;
            p.aim = Number(Math.atan2(cy - sy, cx - sx).toFixed(3));
            players.push({
                id: p.id, name: p.name, cls: p.cls || '',
                isStaff: !!p.isStaff, isAdmin: !!p.isAdmin,
                level: p.level, rating: p.rating,
                baseLook: p.baseLook, equip: p.equip, look: p.look,
                x: sx, y: sy, aim: p.aim
            });
        });

        broadcastToBrRoom(r, {
            type: T('br_start'), roomId: r.id, total: r.total,
            players, zone: r.zone, countdownSec: 3.3, server_now: Date.now()
        });
        broadcastBrRoomList();

        clearTimeout(r.timer);
        r.timer = setTimeout(() => {
            if (!brRooms.has(r.id) || r.phase !== 'countdown') return;
            r.phase = 'fight';
            broadcastToBrRoom(r, { type: T('br_fight'), roomId: r.id, server_now: Date.now() });
        }, 3300);
    }

    const T = (name) => prefix + name;

    function removeFromQueue(ws) {
        const idx = queue.indexOf(ws);
        if (idx !== -1) queue.splice(idx, 1);
    }

    function broadcastQueueStatus() {
        const msg = JSON.stringify({
            type: T('queue_status'),
            queued: queue.length,
            online: roomClients.size
        });
        for (const w of queue) {
            if (w.readyState === WebSocket.OPEN) {
                try { w.send(msg); } catch (e) {}
            }
        }
    }

    function sanitizeLook(look) {
        if (!look || typeof look !== 'object') return null;
        const str = (v, fb) => (typeof v === 'string' && v.length <= 24) ? v : fb;
        const w = (look.weapon && typeof look.weapon === 'object')
            ? { wtype: str(look.weapon.wtype, cfg.defaultWeapon), color: str(look.weapon.color, '#b8733a') }
            : null;
        return {
            gender: look.gender === 'female' ? 'female' : 'male',
            skin: str(look.skin, '#f2c9a0'),
            hairColor: str(look.hairColor, '#3a2a1e'),
            helmet: look.helmet ? str(look.helmet, null) : null,
            armor: str(look.armor, cfg.defaultArmor),
            pants: str(look.pants, cfg.defaultPants),
            gloves: look.gloves ? str(look.gloves, null) : null,
            boots: look.boots ? str(look.boots, null) : null,
            necklace: look.necklace ? str(look.necklace, null) : null,
            weapon: w
        };
    }

    function sanitizeBaseLook(base) {
        if (!base || typeof base !== 'object') {
            return { skin: '#f2c9a0', hairColor: '#3a2a1e', shirt: cfg.defaultArmor };
        }
        const str = (v, fb) => (typeof v === 'string' && v.length <= 24) ? v : fb;
        return {
            gender: base.gender === 'female' ? 'female' : 'male',
            skin: str(base.skin, '#f2c9a0'),
            hairColor: str(base.hairColor, '#3a2a1e'),
            shirt: str(base.shirt, cfg.defaultArmor),
            pants: base.pants ? str(base.pants, cfg.defaultPants) : undefined
        };
    }

    function sanitizeEquip(equip) {
        const out = {};
        if (!equip || typeof equip !== 'object') return out;
        const allowedSlots = ['weapon', 'armor', 'helmet', 'gloves', 'boots', 'ring', 'necklace'];
        const allowedStats = ['dmgMin', 'dmgMax', 'atk', 'def', 'hp', 'crit', 'spd', 'sta', 'aspd'];
        for (const sl of allowedSlots) {
            const it = equip[sl];
            if (!it || typeof it !== 'object') continue;
            const cleanStats = {};
            if (it.stats && typeof it.stats === 'object') {
                for (const sk of allowedStats) {
                    if (it.stats[sk] !== undefined && Number.isFinite(Number(it.stats[sk]))) {
                        cleanStats[sk] = Math.round(clamp(it.stats[sk], 0, 99999));
                    }
                }
            }
            out[sl] = {
                id: String(it.id || sl).slice(0, 24),
                slot: sl,
                name: String(it.name || sl).slice(0, 60),
                rarity: Math.round(clamp(it.rarity ?? 0, 0, 4)),
                level: Math.round(clamp(it.level ?? 1, 1, 50)),
                wtype: it.wtype ? String(it.wtype).slice(0, 16) : undefined,
                family: it.family ? String(it.family).slice(0, 16) : undefined,
                color: typeof it.color === 'string' ? it.color.slice(0, 24) : '#8e979f',
                power: Math.round(clamp(it.power ?? 0, 0, 99999)),
                value: Math.round(clamp(it.value ?? 1, 0, 999999)),
                stats: cleanStats
            };
        }
        return out;
    }

    function finishMatch(match, winnerSide, reason) {
        if (!match || !matches.has(match.id)) return;
        clearTimeout(match.timer);
        clearTimeout(match.roundTimer);
        match.phase = 'done';
        matches.delete(match.id);
        const msg = {
            type: T('match_end'),
            matchId: match.id,
            winnerSide,
            score: match.score,
            reason: reason || ''
        };
        for (const w of match.ws) {
            sendJson(w, msg);
            const p = roomClients.get(w);
            if (p && p.matchId === match.id) {
                p.matchId = null;
                p.dead = false;
            }
        }
    }

    function finishRound(match, winnerSide, reason) {
        if (!match || !matches.has(match.id) || match.phase !== 'fight') return;
        clearTimeout(match.timer);
        clearTimeout(match.roundTimer);
        match.phase = 'roundEnd';
        if (winnerSide === 0 || winnerSide === 1) match.score[winnerSide]++;
        const done = match.score[0] >= 2 || match.score[1] >= 2 || match.round >= 5;
        const msg = {
            type: T('round_end'),
            matchId: match.id,
            round: match.round,
            winnerSide,
            score: match.score,
            reason: reason || '',
            done
        };
        sendJson(match.ws[0], msg);
        sendJson(match.ws[1], msg);

        match.timer = setTimeout(() => {
            if (!matches.has(match.id)) return;
            if (done) {
                const wSide = match.score[0] > match.score[1] ? 0 : (match.score[1] > match.score[0] ? 1 : -1);
                finishMatch(match, wSide, '');
            } else {
                match.round++;
                startRound(match);
            }
        }, 2400);
    }

    function startRound(match) {
        if (!match || !matches.has(match.id)) return;
        const p0 = roomClients.get(match.ws[0]);
        const p1 = roomClients.get(match.ws[1]);
        if (!p0 || !p1) {
            finishMatch(match, p0 ? 0 : (p1 ? 1 : -1), 'คู่ต่อสู้หลุดการเชื่อมต่อ');
            return;
        }
        match.phase = 'countdown';
        match.hitDedup.clear();
        p0.dead = false; p1.dead = false;
        p0.hp = p0.maxHp || 100; p1.hp = p1.maxHp || 100;
        const startMsg = {
            type: T('round_start'),
            matchId: match.id,
            round: match.round,
            score: match.score,
            countdownSec: 3.3,
            timerSec: 60,
            server_now: Date.now()
        };
        sendJson(match.ws[0], startMsg);
        sendJson(match.ws[1], startMsg);

        clearTimeout(match.timer);
        match.timer = setTimeout(() => {
            if (!matches.has(match.id) || match.phase !== 'countdown') return;
            match.phase = 'fight';
            const fightMsg = {
                type: T('fight_start'),
                matchId: match.id,
                round: match.round,
                timerSec: 60,
                server_now: Date.now()
            };
            sendJson(match.ws[0], fightMsg);
            sendJson(match.ws[1], fightMsg);

            clearTimeout(match.roundTimer);
            match.roundTimer = setTimeout(() => {
                if (!matches.has(match.id) || match.phase !== 'fight') return;
                const c0 = roomClients.get(match.ws[0]);
                const c1 = roomClients.get(match.ws[1]);
                if (!c0 || !c1) return;
                const r0 = (c0.hp || 0) / Math.max(1, c0.maxHp || 100);
                const r1 = (c1.hp || 0) / Math.max(1, c1.maxHp || 100);
                const winSide = Math.abs(r0 - r1) < 0.001 ? -1 : (r0 > r1 ? 0 : 1);
                finishRound(match, winSide, 'หมดเวลา — ตัดสินจากพลังชีวิต');
            }, 60500);
        }, 3300);
    }

    function createMatch(ws0, ws1, isDuel) {
        const p0 = roomClients.get(ws0);
        const p1 = roomClients.get(ws1);
        if (!p0 || !p1 || ws0 === ws1) return;
        removeFromQueue(ws0);
        removeFromQueue(ws1);

        const matchId = cfg.matchPrefix + (matchSeq++);
        p0.mode = 'arena'; p0.matchId = matchId; p0.dead = false;
        p1.mode = 'arena'; p1.matchId = matchId; p1.dead = false;

        const match = {
            id: matchId,
            ws: [ws0, ws1],
            ids: [p0.id, p1.id],
            round: 1,
            score: [0, 0],
            phase: 'intro',
            timer: null,
            roundTimer: null,
            hitDedup: new Set()
        };
        matches.set(matchId, match);

        const packOpp = (p) => ({
            id: p.id,
            name: p.name,
            cls: p.cls || '',
            isStaff: !!p.isStaff,
            isAdmin: !!p.isAdmin,
            level: p.level,
            rating: p.rating,
            gs: p.gs,
            baseLook: p.baseLook,
            equip: p.equip,
            look: p.look
        });
        sendJson(ws0, { type: T('match_found'), matchId, side: 0, opponent: packOpp(p1), isDuel: !!isDuel, countdownMs: 3200 });
        sendJson(ws1, { type: T('match_found'), matchId, side: 1, opponent: packOpp(p0), isDuel: !!isDuel, countdownMs: 3200 });

        match.timer = setTimeout(() => startRound(match), 3200);
        broadcastQueueStatus();
    }

    function tryMatchmake() {
        for (let i = queue.length - 1; i >= 0; i--) {
            const w = queue[i];
            const p = roomClients.get(w);
            if (!p || w.readyState !== WebSocket.OPEN || p.matchId || p.mode !== 'town') {
                queue.splice(i, 1);
            }
        }
        while (queue.length >= 2) {
            const wsA = queue.shift();
            const pA = roomClients.get(wsA);
            let bestIdx = 0;
            let bestDiff = Infinity;
            for (let i = 0; i < queue.length; i++) {
                const pB = roomClients.get(queue[i]);
                if (!pB) continue;
                const diff = Math.abs((pA.rating || 1000) - (pB.rating || 1000));
                if (diff < bestDiff) { bestDiff = diff; bestIdx = i; }
            }
            const wsB = queue.splice(bestIdx, 1)[0];
            if (wsA && wsB) createMatch(wsA, wsB, false);
        }
    }

    function removeClient(ws) {
        const pl = roomClients.get(ws);
        removeFromQueue(ws);
        if (!pl) return;
        if (pl.brRoomId) leaveBrRoom(ws);
        if (idToWs.get(pl.id) === ws) idToWs.delete(pl.id);
        if (pl.matchId) {
            const match = matches.get(pl.matchId);
            if (match) {
                const mySide = match.ws[0] === ws ? 0 : 1;
                const otherSide = 1 - mySide;
                match.score[otherSide] = Math.max(2, match.score[otherSide]);
                finishMatch(match, otherSide, 'คู่ต่อสู้หลุดการเชื่อมต่อ');
            }
        }
        roomClients.delete(ws);
        broadcastQueueStatus();
    }

    function handleMessage(ws, data, now) {
        const action = data.type.slice(prefix.length);

        if (action === 'hello') {
            const id = String(data.id || '').trim().slice(0, 40);
            if (!id) return;
            const oldWs = idToWs.get(id);
            if (oldWs && oldWs !== ws) {
                removeClient(oldWs);
                try { oldWs.terminate(); } catch (e) {}
            }
            idToWs.set(id, ws);
            const prev = roomClients.get(ws);
            const pl = prev || {
                id,
                mode: 'town',
                matchId: null,
                x: cfg.spawnX,
                y: cfg.spawnY,
                aim: 1.57,
                dir: 0,
                moving: false,
                state: 'idle',
                st: 0,
                hp: 100,
                maxHp: 100,
                sta: 100,
                maxSta: 100,
                dead: false,
                deadSide: 1,
                dodgeX: 0,
                dodgeY: 0,
                attackId: 0,
                extraState: {},
                chat: null,
                chatUntil: 0,
                lastSeen: now
            };
            pl.id = id;
            pl.name = String(data.name || cfg.defaultName).trim().slice(0, 32) || cfg.defaultName;
            pl.cls = String(data.cls || '').trim().slice(0, 30);
            pl.isStaff = !!data.isStaff;
            pl.isAdmin = !!data.isAdmin;
            pl.level = Math.round(clamp(data.level ?? 1, 1, 50));
            pl.rating = Math.round(clamp(data.rating ?? 1000, 0, 99999));
            pl.gs = Math.round(clamp(data.gs ?? 0, 0, 99999));
            pl.baseLook = sanitizeBaseLook(data.baseLook);
            pl.equip = sanitizeEquip(data.equip);
            pl.look = sanitizeLook(data.look);
            pl.lastSeen = now;
            if (data.x !== undefined) pl.x = Number(clamp(data.x, 0, 1200).toFixed(1));
            if (data.y !== undefined) pl.y = Number(clamp(data.y, 0, 1200).toFixed(1));
            if (!pl.matchId && (data.mode === 'town' || data.mode === 'arena')) {
                pl.mode = data.mode;
            }
            roomClients.set(ws, pl);
            sendJson(ws, { type: T('welcome'), id, online: roomClients.size, server_now: now });
            return;
        }

        const pl = roomClients.get(ws);
        if (!pl) return;
        pl.lastSeen = now;

        if (action === 'state') {
            pl.x = Number(clamp(data.x ?? pl.x, 0, 1200).toFixed(1));
            pl.y = Number(clamp(data.y ?? pl.y, 0, 1200).toFixed(1));
            pl.aim = Number(clamp(data.aim ?? pl.aim, -10, 10).toFixed(3));
            pl.dir = Math.round(clamp(data.dir ?? pl.dir, 0, 3));
            pl.moving = !!data.moving;
            if (cfg.validStates.includes(data.state)) pl.state = data.state;
            pl.st = Number(clamp(data.st ?? 0, 0, 30).toFixed(3));
            pl.hp = Math.round(clamp(data.hp ?? pl.hp, 0, 99999));
            pl.maxHp = Math.round(clamp(data.maxHp ?? pl.maxHp, 1, 99999));
            pl.sta = Math.round(clamp(data.sta ?? pl.sta, 0, 9999));
            pl.maxSta = Math.round(clamp(data.maxSta ?? pl.maxSta, 1, 9999));
            pl.dead = !!data.dead;
            pl.deadSide = data.deadSide === -1 ? -1 : 1;
            pl.dodgeX = Number(clamp(data.dodgeX ?? 0, -2, 2).toFixed(2));
            pl.dodgeY = Number(clamp(data.dodgeY ?? 0, -2, 2).toFixed(2));
            pl.attackId = Math.round(clamp(data.attackId ?? pl.attackId, 0, 999999));
            pl.sheathed = !!data.sheathed;
            pl.extraState = cfg.parseExtraState ? cfg.parseExtraState(data) : {};
            if (!pl.matchId && (data.mode === 'town' || data.mode === 'arena')) {
                pl.mode = data.mode;
            }

            if (pl.matchId) {
                const match = matches.get(pl.matchId);
                if (match && (match.phase === 'fight' || match.phase === 'roundEnd')) {
                    const oppWs = match.ws[0] === ws ? match.ws[1] : match.ws[0];
                    sendJson(oppWs, Object.assign({
                        type: T('opp_state'),
                        matchId: match.id,
                        round: match.round,
                        x: pl.x, y: pl.y, aim: pl.aim, dir: pl.dir,
                        moving: pl.moving, state: pl.state, st: pl.st,
                        hp: pl.hp, maxHp: pl.maxHp, sta: pl.sta, maxSta: pl.maxSta,
                        dead: pl.dead, deadSide: pl.deadSide,
                        dodgeX: pl.dodgeX, dodgeY: pl.dodgeY, attackId: pl.attackId,
                        sheathed: pl.sheathed,
                        server_now: now
                    }, pl.extraState));
                }
            }
            return;
        }

        if (action === 'action') {
            if (cfg.validStates.includes(data.state)) pl.state = data.state;
            pl.st = Number(clamp(data.st ?? 0, 0, 30).toFixed(3));
            if (data.x !== undefined) pl.x = Number(clamp(data.x, 0, 1200).toFixed(1));
            if (data.y !== undefined) pl.y = Number(clamp(data.y, 0, 1200).toFixed(1));
            if (data.aim !== undefined) pl.aim = Number(clamp(data.aim, -10, 10).toFixed(3));
            if (data.dodgeX !== undefined) pl.dodgeX = Number(clamp(data.dodgeX, -2, 2).toFixed(2));
            if (data.dodgeY !== undefined) pl.dodgeY = Number(clamp(data.dodgeY, -2, 2).toFixed(2));
            if (data.attackId !== undefined) pl.attackId = Math.round(clamp(data.attackId, 0, 999999));

            if (pl.matchId) {
                const match = matches.get(pl.matchId);
                if (match && match.phase === 'fight') {
                    const oppWs = match.ws[0] === ws ? match.ws[1] : match.ws[0];
                    sendJson(oppWs, {
                        type: T('opp_action'),
                        matchId: match.id,
                        round: match.round,
                        state: pl.state, st: pl.st, x: pl.x, y: pl.y, aim: pl.aim,
                        dodgeX: pl.dodgeX, dodgeY: pl.dodgeY, attackId: pl.attackId,
                        server_now: now
                    });
                }
            } else if (pl.mode === 'town') {
                const msg = JSON.stringify({
                    type: T('town_action'),
                    id: pl.id,
                    state: pl.state, st: pl.st, x: pl.x, y: pl.y, aim: pl.aim,
                    dodgeX: pl.dodgeX, dodgeY: pl.dodgeY, attackId: pl.attackId
                });
                for (const [w, other] of roomClients.entries()) {
                    if (w === ws || w.readyState !== WebSocket.OPEN) continue;
                    if (other.mode !== 'town' || other.matchId) continue;
                    try { w.send(msg); } catch (e) {}
                }
            }
            return;
        }

        if (action === 'chat') {
            const text = String(data.text || '').trim().slice(0, 60);
            if (!text) return;
            pl.chat = text;
            pl.chatUntil = now + 4500;
            const msg = JSON.stringify({
                type: T('chat'),
                id: pl.id,
                name: pl.name,
                cls: pl.cls || '',
                isStaff: !!pl.isStaff,
                isAdmin: !!pl.isAdmin,
                text,
                x: pl.x,
                y: pl.y,
                ts: now
            });
            for (const [w, other] of roomClients.entries()) {
                if (w === ws || w.readyState !== WebSocket.OPEN) continue;
                if (other.mode !== 'town' || other.matchId) continue;
                try { w.send(msg); } catch (e) {}
            }
            return;
        }

        if (action === 'queue_join') {
            if (pl.matchId || pl.mode !== 'town') return;
            if (!queue.includes(ws)) queue.push(ws);
            tryMatchmake();
            broadcastQueueStatus();
            return;
        }

        if (action === 'queue_leave') {
            removeFromQueue(ws);
            broadcastQueueStatus();
            return;
        }

        if (action === 'duel_req') {
            if (pl.matchId || pl.mode !== 'town') return;
            const targetId = String(data.targetId || '').trim().slice(0, 40);
            if (!targetId || targetId === pl.id) return;
            const targetWs = idToWs.get(targetId);
            const target = targetWs ? roomClients.get(targetWs) : null;
            if (!target || target.matchId || target.mode !== 'town') {
                sendJson(ws, { type: T('duel_error'), message: 'ผู้เล่นเป้าหมายไม่ว่างในขณะนี้' });
                return;
            }
            sendJson(targetWs, {
                type: T('duel_invite'),
                fromId: pl.id,
                fromName: pl.name,
                fromCls: pl.cls || '',
                fromIsStaff: !!pl.isStaff,
                fromIsAdmin: !!pl.isAdmin,
                fromLevel: pl.level,
                fromRating: pl.rating,
                fromGs: pl.gs,
                fromLook: pl.look
            });
            sendJson(ws, { type: T('duel_sent'), targetId: target.id, targetName: target.name });
            return;
        }

        if (action === 'duel_res') {
            const fromId = String(data.fromId || '').trim().slice(0, 40);
            const fromWs = idToWs.get(fromId);
            const challenger = fromWs ? roomClients.get(fromWs) : null;
            if (!challenger) {
                if (data.accept) sendJson(ws, { type: T('duel_error'), message: 'ผู้ท้าชิงออกจากเกมไปแล้ว' });
                return;
            }
            if (!data.accept) {
                sendJson(fromWs, { type: T('duel_declined'), byName: pl.name });
                return;
            }
            if (pl.matchId || pl.mode !== 'town' || challenger.matchId || challenger.mode !== 'town') {
                sendJson(ws, { type: T('duel_error'), message: 'ไม่สามารถเริ่มการประลองได้ในขณะนี้' });
                return;
            }
            createMatch(fromWs, ws, true);
            return;
        }

        if (action === 'hit') {
            if (!pl.matchId) return;
            const match = matches.get(pl.matchId);
            if (!match || match.phase !== 'fight') return;
            const mySide = match.ws[0] === ws ? 0 : 1;
            const oppWs = match.ws[1 - mySide];
            const atkId = Math.round(clamp(data.attackId ?? 0, 0, 999999));
            const dedupKey = `${match.round}:${mySide}:${atkId}`;
            if (match.hitDedup.has(dedupKey)) return;
            match.hitDedup.add(dedupKey);
            const baseHit = {
                type: T('hit'),
                matchId: match.id,
                attackId: atkId,
                rawDmg: Number(clamp(data.rawDmg ?? 1, 1, 99999).toFixed(2)),
                crit: !!data.crit,
                ang: Number(clamp(data.ang ?? 0, -10, 10).toFixed(3)),
                kb: Math.round(clamp(data.kb ?? 50, -800, 400)),
                guardBreak: Number(clamp(data.guardBreak ?? 1, 0.4, 4).toFixed(2)),
                pierceBlock: Number(clamp(data.pierceBlock ?? 0, 0, 0.85).toFixed(2)),
                fixedDmg: Number(clamp(data.fixedDmg ?? 0, 0, 9999).toFixed(2)),
                stunExtra: Number(clamp(data.stunExtra ?? 0, 0, 1.5).toFixed(2)),
                stickyDmg: Math.round(clamp(data.stickyDmg ?? 0, 0, 9999)),
                tag: data.tag ? String(data.tag).slice(0, 28) : ''
            };
            const extraHit = cfg.parseExtraHit ? cfg.parseExtraHit(data) : {};
            sendJson(oppWs, Object.assign(baseHit, extraHit));
            return;
        }

        if (action === 'proj') {
            if (!pl.matchId) return;
            const match = matches.get(pl.matchId);
            if (!match || match.phase !== 'fight') return;
            const mySide = match.ws[0] === ws ? 0 : 1;
            const oppWs = match.ws[1 - mySide];
            const baseProj = {
                type: T('proj'),
                matchId: match.id,
                round: match.round,
                kind: cfg.validProjKinds.includes(data.kind) ? data.kind : cfg.validProjKinds[0],
                x: Number(clamp(data.x ?? pl.x, 0, 1200).toFixed(1)),
                y: Number(clamp(data.y ?? pl.y, 0, 1200).toFixed(1)),
                ang: Number(clamp(data.ang ?? 0, -10, 10).toFixed(3)),
                spd: Math.round(clamp(data.spd ?? 220, cfg.minProjSpd, 450)),
                range: Math.round(clamp(data.range ?? 100, cfg.minProjRange, 250)),
                scale: Math.round(clamp(data.scale ?? 1, 1, 3))
            };
            const extraProj = cfg.parseExtraProj ? cfg.parseExtraProj(data, pl) : {};
            sendJson(oppWs, Object.assign(baseProj, extraProj));
            return;
        }

        if (action === 'hit_confirm') {
            if (!pl.matchId) return;
            const match = matches.get(pl.matchId);
            if (!match) return;
            const mySide = match.ws[0] === ws ? 0 : 1;
            const oppSide = 1 - mySide;
            const oppWs = match.ws[oppSide];
            pl.hp = Math.round(clamp(data.hp ?? pl.hp, 0, 99999));
            pl.maxHp = Math.round(clamp(data.maxHp ?? pl.maxHp, 1, 99999));
            pl.sta = Math.round(clamp(data.sta ?? pl.sta, 0, 9999));
            pl.maxSta = Math.round(clamp(data.maxSta ?? pl.maxSta, 1, 9999));
            pl.dead = !!data.dead;
            pl.deadSide = data.deadSide === -1 ? -1 : 1;
            sendJson(oppWs, {
                type: T('hit_confirm'),
                matchId: match.id,
                attackId: Math.round(clamp(data.attackId ?? 0, 0, 999999)),
                dodged: !!data.dodged,
                dmg: Math.round(clamp(data.dmg ?? 0, 0, 99999)),
                blocked: !!data.blocked,
                crit: !!data.crit,
                guardBroken: !!data.guardBroken,
                stunned: !!data.stunned,
                stunDur: Number(clamp(data.stunDur ?? 0, 0, 5).toFixed(2)),
                ang: Number(clamp(data.ang ?? 0, -10, 10).toFixed(3)),
                kb: Math.round(clamp(data.kb ?? 0, 0, 400)),
                hp: pl.hp,
                maxHp: pl.maxHp,
                sta: pl.sta,
                maxSta: pl.maxSta,
                dead: pl.dead,
                deadSide: pl.deadSide,
                tag: data.tag ? String(data.tag).slice(0, 28) : '',
                isKinsect: !!data.isKinsect
            });
            if (pl.dead && match.phase === 'fight') {
                finishRound(match, oppSide, 'น็อกเอาต์!');
            }
            return;
        }

        if (action === 'arena_leave') {
            if (pl.brRoomId) leaveBrRoom(ws);
            if (pl.matchId) {
                const match = matches.get(pl.matchId);
                if (match) {
                    const mySide = match.ws[0] === ws ? 0 : 1;
                    const otherSide = 1 - mySide;
                    match.score[otherSide] = Math.max(2, match.score[otherSide]);
                    finishMatch(match, otherSide, 'คู่ต่อสู้ออกจากสนาม');
                }
                pl.matchId = null;
            }
            pl.mode = 'town';
            pl.dead = false;
            return;
        }

        // ===== Battle Royale Multi-Room Actions =====
        if (action === 'br_list') {
            const list = [];
            for (const r of brRooms.values()) list.push(packBrRoomSummary(r));
            sendJson(ws, { type: T('br_rooms'), rooms: list });
            return;
        }
        if (action === 'br_create') {
            if (pl.matchId || pl.brRoomId) return;
            const roomId = cfg.matchPrefix + 'BR_' + (brSeq++);
            const name = String(data.name || ('ห้องของ ' + pl.name)).trim().slice(0, 32) || ('ห้องของ ' + pl.name);
            const maxPlayers = Math.round(clamp(data.maxPlayers ?? 16, 2, 30));
            const r = {
                id: roomId, name, maxPlayers, phase: 'lobby',
                hostWs: ws, hostId: pl.id, wsSet: new Set([ws]),
                total: 1, zone: null, timer: null
            };
            brRooms.set(roomId, r);
            pl.brRoomId = roomId;
            sendJson(ws, { type: T('br_room_update'), room: packBrRoomDetail(r) });
            broadcastBrRoomList();
            return;
        }
        if (action === 'br_join') {
            if (pl.matchId || pl.brRoomId) return;
            const r = brRooms.get(String(data.roomId || ''));
            if (!r || r.phase !== 'lobby') {
                sendJson(ws, { type: T('br_error'), message: 'ห้องนี้เริ่มเกมไปแล้วหรือถูกปิดแล้ว' });
                return;
            }
            if (r.wsSet.size >= r.maxPlayers) {
                sendJson(ws, { type: T('br_error'), message: 'ห้องเต็มแล้ว' });
                return;
            }
            r.wsSet.add(ws);
            pl.brRoomId = r.id;
            broadcastToBrRoom(r, { type: T('br_room_update'), room: packBrRoomDetail(r) });
            broadcastBrRoomList();
            return;
        }
        if (action === 'br_leave') {
            leaveBrRoom(ws);
            sendJson(ws, { type: T('br_left') });
            return;
        }
        if (action === 'br_start') {
            if (!pl.brRoomId) return;
            const r = brRooms.get(pl.brRoomId);
            if (!r || r.hostWs !== ws) return;
            if (r.wsSet.size < 2) {
                sendJson(ws, { type: T('br_error'), message: 'ต้องมีผู้เล่นอย่างน้อย 2 คนจึงจะเริ่มได้' });
                return;
            }
            startBrRoom(r);
            return;
        }
        if (action === 'br_hit') {
            if (!pl.brRoomId) return;
            const r = brRooms.get(pl.brRoomId);
            if (!r || r.phase !== 'fight') return;
            const targetWs = idToWs.get(String(data.targetId || ''));
            if (!targetWs || !r.wsSet.has(targetWs)) return;
            const baseHit = {
                type: T('br_hit'), roomId: r.id, attackerId: pl.id,
                attackId: Math.round(clamp(data.attackId ?? 0, 0, 999999)),
                rawDmg: Number(clamp(data.rawDmg ?? 1, 1, 99999).toFixed(2)),
                crit: !!data.crit,
                ang: Number(clamp(data.ang ?? 0, -10, 10).toFixed(3)),
                kb: Math.round(clamp(data.kb ?? 50, -800, 400)),
                guardBreak: Number(clamp(data.guardBreak ?? 1, 0.4, 4).toFixed(2)),
                pierceBlock: Number(clamp(data.pierceBlock ?? 0, 0, 0.85).toFixed(2)),
                fixedDmg: Number(clamp(data.fixedDmg ?? 0, 0, 9999).toFixed(2)),
                stunExtra: Number(clamp(data.stunExtra ?? 0, 0, 1.5).toFixed(2)),
                stickyDmg: Math.round(clamp(data.stickyDmg ?? 0, 0, 9999)),
                tag: data.tag ? String(data.tag).slice(0, 28) : ''
            };
            const extraHit = cfg.parseExtraHit ? cfg.parseExtraHit(data) : {};
            sendJson(targetWs, Object.assign(baseHit, extraHit));
            return;
        }
        if (action === 'br_hit_confirm') {
            if (!pl.brRoomId) return;
            const r = brRooms.get(pl.brRoomId);
            if (!r || r.phase !== 'fight') return;
            pl.hp = Math.round(clamp(data.hp ?? pl.hp, 0, 99999));
            pl.maxHp = Math.round(clamp(data.maxHp ?? pl.maxHp, 1, 99999));
            pl.sta = Math.round(clamp(data.sta ?? pl.sta, 0, 9999));
            pl.maxSta = Math.round(clamp(data.maxSta ?? pl.maxSta, 1, 9999));
            const justDied = !pl.dead && !!data.dead;
            pl.dead = !!data.dead;
            pl.deadSide = data.deadSide === -1 ? -1 : 1;

            const atkWs = idToWs.get(String(data.attackerId || ''));
            if (atkWs && r.wsSet.has(atkWs)) {
                sendJson(atkWs, {
                    type: T('br_hit_confirm'), roomId: r.id, victimId: pl.id,
                    attackId: Math.round(clamp(data.attackId ?? 0, 0, 999999)),
                    dodged: !!data.dodged, dmg: Math.round(clamp(data.dmg ?? 0, 0, 99999)),
                    blocked: !!data.blocked, crit: !!data.crit, guardBroken: !!data.guardBroken,
                    stunned: !!data.stunned, stunDur: Number(clamp(data.stunDur ?? 0, 0, 5).toFixed(2)),
                    ang: Number(clamp(data.ang ?? 0, -10, 10).toFixed(3)),
                    hp: pl.hp, maxHp: pl.maxHp, sta: pl.sta, maxSta: pl.maxSta,
                    dead: pl.dead, deadSide: pl.deadSide, tag: data.tag ? String(data.tag).slice(0, 28) : ''
                });
            }
            if (justDied) {
                const killer = atkWs ? roomClients.get(atkWs) : null;
                if (killer && killer !== pl) killer.brKills = (killer.brKills || 0) + 1;
                let alive = 0;
                for (const w of r.wsSet) { const p = roomClients.get(w); if (p && !p.dead) alive++; }
                const placement = alive + 1;
                sendJson(ws, { type: T('br_end'), roomId: r.id, placement, total: r.total, kills: pl.brKills || 0 });
                broadcastToBrRoom(r, {
                    type: T('br_elim'), roomId: r.id,
                    victimId: pl.id, victimName: pl.name,
                    killerId: killer ? killer.id : '', killerName: killer ? killer.name : '',
                    alive
                });
                if (alive <= 1) finishBrRoom(r);
            }
            return;
        }
        if (action === 'br_proj') {
            if (!pl.brRoomId) return;
            const r = brRooms.get(pl.brRoomId);
            if (!r || r.phase !== 'fight') return;
            const baseProj = {
                type: T('br_proj'), roomId: r.id, ownerId: pl.id,
                kind: cfg.validProjKinds.includes(data.kind) ? data.kind : cfg.validProjKinds[0],
                x: Number(clamp(data.x ?? pl.x, 0, 1200).toFixed(1)),
                y: Number(clamp(data.y ?? pl.y, 0, 1200).toFixed(1)),
                ang: Number(clamp(data.ang ?? 0, -10, 10).toFixed(3)),
                spd: Math.round(clamp(data.spd ?? 220, cfg.minProjSpd, 450)),
                range: Math.round(clamp(data.range ?? 100, cfg.minProjRange, 250)),
                scale: Math.round(clamp(data.scale ?? 1, 1, 3))
            };
            const extraProj = cfg.parseExtraProj ? cfg.parseExtraProj(data, pl) : {};
            broadcastToBrRoom(r, Object.assign(baseProj, extraProj), ws);
            return;
        }
        if (action === 'fx') {
            if (!pl.matchId) return;
            const match = matches.get(pl.matchId);
            if (!match || match.phase !== 'fight') return;
            const oppWs = match.ws[0] === ws ? match.ws[1] : match.ws[0];
            sendJson(oppWs, {
                type: T('fx'), matchId: match.id, ownerId: pl.id,
                fxType: data.fxType === 'obstacle' ? 'obstacle' : 'hazard',
                kind: String(data.kind || '').slice(0, 32),
                x: Number(clamp(data.x ?? pl.x, 0, 1200).toFixed(1)),
                y: Number(clamp(data.y ?? pl.y, 0, 1200).toFixed(1)),
                r: Math.round(clamp(data.r ?? 14, 4, 120)),
                life: Number(clamp(data.life ?? 3, 0.1, 15).toFixed(2)),
                ang: Number(clamp(data.ang ?? 0, -10, 10).toFixed(3)),
                spread: Number(clamp(data.spread ?? 0.45, 0.1, 3.2).toFixed(2)),
                theme: data.theme ? String(data.theme).slice(0, 16) : '',
                color: data.color ? String(data.color).slice(0, 24) : '',
                isExplosion: !!data.isExplosion
            });
            return;
        }
        if (action === 'br_fx') {
            if (!pl.brRoomId) return;
            const r = brRooms.get(pl.brRoomId);
            if (!r || r.phase !== 'fight') return;
            broadcastToBrRoom(r, {
                type: T('br_fx'), roomId: r.id, ownerId: pl.id,
                fxType: data.fxType === 'obstacle' ? 'obstacle' : 'hazard',
                kind: String(data.kind || '').slice(0, 32),
                x: Number(clamp(data.x ?? pl.x, 0, 1200).toFixed(1)),
                y: Number(clamp(data.y ?? pl.y, 0, 1200).toFixed(1)),
                r: Math.round(clamp(data.r ?? 14, 4, 120)),
                life: Number(clamp(data.life ?? 3, 0.1, 15).toFixed(2)),
                ang: Number(clamp(data.ang ?? 0, -10, 10).toFixed(3)),
                spread: Number(clamp(data.spread ?? 0.45, 0.1, 3.2).toFixed(2)),
                theme: data.theme ? String(data.theme).slice(0, 16) : '',
                color: data.color ? String(data.color).slice(0, 24) : '',
                isExplosion: !!data.isExplosion
            }, ws);
            return;
        }
        if (action === 'admin_reset') {
            if (!pl.isAdmin) return;
            // ยุบแมตช์ 1v1 ทั้งหมด
            for (const m of matches.values()) {
                clearTimeout(m.timer);
                clearTimeout(m.roundTimer);
            }
            matches.clear();
            // ยุบห้อง Battle Royale ทั้งหมด
            for (const r of brRooms.values()) {
                clearTimeout(r.timer);
            }
            brRooms.clear();
            // ล้างคิวจับคู่
            queue.length = 0;
            // กระจายคำสั่งรีเซ็ตให้ผู้เล่นทุกคนในห้องนี้ทันที
            const resetMsg = JSON.stringify({
                type: T('force_reset'),
                by: pl.name,
                server_now: now
            });
            for (const [w, p] of roomClients.entries()) {
                p.mode = 'town';
                p.matchId = null;
                p.brRoomId = null;
                p.dead = false;
                if (w.readyState === WebSocket.OPEN) {
                    try { w.send(resetMsg); } catch (e) {}
                }
            }
            return;
        }
    }

    function broadcastTownSnapshot(now) {
        if (roomClients.size === 0) return;
        const townList = [];
        for (const [ws, pl] of roomClients.entries()) {
            if (ws.readyState !== WebSocket.OPEN) {
                removeClient(ws);
                continue;
            }
            if (pl.chatUntil && now > pl.chatUntil) {
                pl.chat = null;
                pl.chatUntil = 0;
            }
            if (pl.mode === 'town' && !pl.matchId) {
                townList.push({
                    id: pl.id,
                    name: pl.name,
                    cls: pl.cls || '',
                    isStaff: !!pl.isStaff,
                    isAdmin: !!pl.isAdmin,
                    level: pl.level,
                    rating: pl.rating,
                    gs: pl.gs,
                    x: pl.x,
                    y: pl.y,
                    aim: pl.aim,
                    dir: pl.dir,
                    moving: pl.moving ? 1 : 0,
                    state: pl.state,
                    st: pl.st,
                    dodgeX: pl.dodgeX,
                    dodgeY: pl.dodgeY,
                    attackId: pl.attackId,
                    sheathed: pl.sheathed ? 1 : 0,
                    look: pl.look,
                    chat: pl.chat
                });
            }
        }
        const payload = JSON.stringify({
            type: T('snapshot'),
            online: roomClients.size,
            queued: queue.length,
            server_now: now,
            players: townList
        });
        for (const [ws, pl] of roomClients.entries()) {
            if (ws.readyState !== WebSocket.OPEN) continue;
            if (pl.mode === 'town' && !pl.matchId) {
                try { ws.send(payload); } catch (e) {}
            }
        }

        // ซิงค์ตำแหน่งและวงบีบในทุกห้อง Battle Royale ที่กำลังเล่นอยู่ (20Hz)
        const dt = TICK_MS / 1000;
        for (const r of brRooms.values()) {
            if (r.phase !== 'fight' && r.phase !== 'countdown') continue;
            if (r.phase === 'fight' && r.zone) {
                const z = r.zone;
                if (z.waitT > 0) z.waitT = Math.max(0, z.waitT - dt);
                else if (z.r > z.minR) {
                    z.r = Math.max(z.minR, z.r - z.shrinkRate * dt);
                    const k = Math.min(1, dt * 0.25);
                    z.x += (z.targetX - z.x) * k;
                    z.y += (z.targetY - z.y) * k;
                }
            }
            const list = [];
            for (const w of r.wsSet) {
                const p = roomClients.get(w);
                if (!p) continue;
                list.push({
                    id: p.id, x: p.x, y: p.y, aim: p.aim, dir: p.dir,
                    moving: p.moving ? 1 : 0, state: p.state, st: p.st,
                    hp: p.hp, maxHp: p.maxHp, sta: p.sta, maxSta: p.maxSta,
                    dead: p.dead ? 1 : 0, deadSide: p.deadSide,
                    dodgeX: p.dodgeX, dodgeY: p.dodgeY, sheathed: p.sheathed ? 1 : 0
                });
            }
            broadcastToBrRoom(r, {
                type: T('br_snapshot'), roomId: r.id,
                zone: r.zone, players: list, server_now: now
            });
        }
    }

    return {
        handleMessage,
        removeClient,
        broadcastTownSnapshot,
        stats: () => ({ online: roomClients.size, queue: queue.length, matches: matches.size })
    };
}

// ---------- ห้อง 1: Pixel Arena Online (pa_*) ----------
const paRoom = createArenaRoom({
    prefix: 'pa_',
    matchPrefix: 'PA_M_',
    defaultName: 'นักรบ',
    defaultWeapon: 'sword',
    defaultArmor: '#9c7e55',
    defaultPants: '#4d3b2c',
    spawnX: 456,
    spawnY: 372,
    minProjSpd: 60,
    minProjRange: 20,
    validStates: ['idle', 'windup', 'swing', 'recover', 'dodge', 'block', 'stun', 'charge', 'tackle', 'foresight', 'perform', 'wyvern', 'turret', 'rapidfire', 'sip', 'sheathing', 'piercer', 'dive', 'spin', 'charge_rush', 'zsd'],
    validProjKinds: ['arrow', 'kinsect', 'gs_wave', 'ls_wave', 'ls_wide', 'saed_wave', 'sw_wave', 'gl_flame', 'gl_chain_shield', 'shield_boom', 'twin_wind', 'lance_beam', 'lance_spear', 'chain_hook', 'hammer_throw', 'hh_big_note', 'xbow_bolt', 'sticky_bolt', 'cb_spark', 'quake_wave', 'sonic_note', 'dragon_piercer', 'arc_rain'],
    parseExtraState: (d) => ({
        demon: !!d.demon,
        swMode: !!d.swMode,
        swAmped: !!d.swAmped,
        pCharge: !!d.pCharge,
        gsLv: Math.round(clamp(d.gsLv ?? 1, 1, 3)),
        saed: !!d.saed,
        shieldOut: !!d.shieldOut,
        spearOut: !!d.spearOut,
        hammerOut: !!d.hammerOut,
        sticky: !!d.sticky
    }),
    parseExtraHit: (d) => ({ isKinsect: !!d.isKinsect }),
    parseExtraProj: (d) => ({
        song: d.song ? String(d.song).slice(0, 10) : '',
        powered: !!d.powered
    })
});

// ---------- ห้อง 2: NSW After Bell — ศึกพิกเซลหลังเลิกเรียน (ab_*) ----------
const abRoom = createArenaRoom({
    prefix: 'ab_',
    matchPrefix: 'AB_M_',
    defaultName: 'นักเรียน',
    defaultWeapon: 'chair',
    defaultArmor: '#eef2f6',
    defaultPants: '#24344d',
    spawnX: 512,
    spawnY: 374,
    minProjSpd: 0,
    minProjRange: 1,
    validStates: ['idle', 'windup', 'swing', 'recover', 'dodge', 'block', 'stun', 'charge', 'chair_slide', 'fork_rush', 'broom_sweep', 'broom_ride', 'cone_rush', 'rapidfire', 'sheathing', 'dive', 'spin', 'leap', 'barrel_roll', 'whirlwind', 'grapple_pull', 'rubik_twist'],
    validProjKinds: ['chair_throw', 'paper_ball', 'bottle', 'banana', 'bin_throw', 'water_drop', 'ice_water', 'soap_stream', 'book_throw', 'soup_splash', 'meatball', 'dust_puff', 'coconut_twig', 'dry_leaf', 'green_leaf', 'ant_nest_lob', 'hard_seed', 'pencil_throw', 'compass_throw', 'rubber_bounce', 'chalk_stick', 'chalk_box', 'duster_lob', 'spitball', 'big_spitball', 'paper_dart', 'rubber_band', 'cone_throw', 'boomerang_broom', 'grapple_rope', 'water_wave', 'bag_bomb_lob', 'pingpong_ball', 'bag_throw_sam', 'rubik_throw', 'rubik_bomb', 'rubik_cubelet', 'rubik_giant_lob', 'giant_pencil_meteor'],
    parseExtraState: (d) => ({
        chairLv: Math.round(clamp(d.chairLv ?? 1, 1, 3)),
        chairOut: !!d.chairOut,
        bucketHead: !!d.bucketHead,
        soupBurn: !!d.soupBurn,
        rooted: !!d.rooted,
        sticky: !!d.sticky,
        forkStacks: Math.round(clamp(d.forkStacks ?? 0, 0, 3)),
        coneHead: !!d.coneHead,
        broomRide: !!d.broomRide
    }),
    parseExtraHit: (d) => ({
        bucketHead: Number(clamp(d.bucketHead ?? 0, 0, 5).toFixed(2)),
        rootDur: Number(clamp(d.rootDur ?? 0, 0, 4).toFixed(2)),
        soupBurn: Number(clamp(d.soupBurn ?? 0, 0, 6).toFixed(2)),
        dustDur: Number(clamp(d.dustDur ?? 0, 0, 6).toFixed(2)),
        slowDur: Number(clamp(d.slowDur ?? 0, 0, 6).toFixed(2)),
        slipDur: Number(clamp(d.slipDur ?? 0, 0, 4).toFixed(2)),
        forkStack: Math.round(clamp(d.forkStack ?? 0, 0, 3)),
        isPencilHit: !!d.isPencilHit
    }),
    parseExtraProj: (d, pl) => ({
        sx: Number(clamp(d.sx ?? pl.x, 0, 1200).toFixed(1)),
        sy: Number(clamp(d.sy ?? pl.y, 0, 1200).toFixed(1)),
        color: typeof d.color === 'string' ? d.color.slice(0, 24) : null,
        delay: Number(clamp(d.delay ?? 0.36, 0.05, 3).toFixed(2)),
        bounces: Math.round(clamp(d.bounces ?? 0, 0, 5))
    })
});

function removeClient(ws) {
    const pl = clients.get(ws);
    if (pl && codeToWs.get(pl.student_code) === ws) {
        codeToWs.delete(pl.student_code);
    }
    clients.delete(ws);
    paRoom.removeClient(ws);
    abRoom.removeClient(ws);
}

// =========================================================================
// 🌐 HTTP Status & WebSocket Server
// =========================================================================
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
    const paSt = paRoom.stats();
    const abSt = abRoom.stats();
    res.end(JSON.stringify({
        status: 'ok',
        service: 'nsw-mini-world-ws',
        online: clients.size,
        main_map: mainCount,
        arena: arenaCount,
        active_rooms: activeRooms.size,
        pa_online: paSt.online,
        pa_queue: paSt.queue,
        pa_matches: paSt.matches,
        ab_online: abSt.online,
        ab_queue: abSt.queue,
        ab_matches: abSt.matches,
        server_now: Date.now()
    }));
});

const wss = new WebSocketServer({ server });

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
        if (raw.length > 16384) return;
        let data;
        try { data = JSON.parse(raw.toString()); } catch (e) { return; }
        if (!data || typeof data !== 'object') return;

        const now = Date.now();

        // แยกเส้นทางข้อความ: Pixel Arena (pa_*) และ NSW After Bell (ab_*)
        if (typeof data.type === 'string') {
            if (data.type.startsWith('pa_')) {
                paRoom.handleMessage(ws, data, now);
                return;
            }
            if (data.type.startsWith('ab_')) {
                abRoom.handleMessage(ws, data, now);
                return;
            }
        }

        // NSW Mini World (คงโครงสร้างเดิม 100%)
        if (data.type === 'state') {
            const code = String(data.code || '').trim().slice(0, 50);
            if (!code) return;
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

    ws.on('close', () => removeClient(ws));
    ws.on('error', () => removeClient(ws));
});

// ส่ง Snapshot ตำแหน่งผู้เล่นทุก 50ms (20Hz) แยกตามระบบ (Mini World + Pixel Arena + After Bell)
setInterval(() => {
    const now = Date.now();

    // 1) NSW Mini World
    if (clients.size > 0) {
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
    }

    // 2) Pixel Arena Online (pa_snapshot)
    paRoom.broadcastTownSnapshot(now);

    // 3) NSW After Bell (ab_snapshot)
    abRoom.broadcastTownSnapshot(now);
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
    console.log(`[NSW Mini World, Pixel Arena & After Bell WS] Listening on port ${PORT}`);
});
