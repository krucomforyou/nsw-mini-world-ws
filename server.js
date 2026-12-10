/**
 * NSW Mini World & Pixel Arena — Realtime WebSocket Server (In-Memory)
 * รองรับทั้ง NSW Mini World (20Hz + 0ms relay) และ Pixel Arena Online (Town 20Hz + Chat + Matchmaking + 1v1 PvP Realtime)
 * โดยยังใช้เว็บ PHP + MySQL เดิมจัดการล็อกอิน แต้ม ร้านค้า และสถานะการแข่งขันของ Mini World ตามปกติ
 */
const http = require('http');
const { WebSocketServer, WebSocket } = require('ws');

const PORT = Number(process.env.PORT || 3001);
const TICK_MS = 50; // 20 ticks/sec (50ms)

// เก็บสถานะผู้เล่น NSW Mini World ทั้งหมดใน RAM
const clients = new Map();  // ws -> playerState
const codeToWs = new Map(); // student_code -> ws (ป้องกันร่างซ้ำเมื่อรีเฟรช/ต่อใหม่ทันที)

// เก็บสถานะผู้เล่น Pixel Arena Online ทั้งหมดใน RAM (แยกจาก Mini World โดยสมบูรณ์)
const paClients = new Map(); // ws -> paPlayer
const paIdToWs = new Map();  // id -> ws
const paQueue = [];          // array of ws ที่กำลังสุ่มหาคู่ PvP
const paMatches = new Map(); // matchId -> match
let paMatchSeq = 1;

function sendJson(ws, obj) {
    if (!ws || ws.readyState !== WebSocket.OPEN) return;
    try { ws.send(JSON.stringify(obj)); } catch (e) {}
}

function removeClient(ws) {
    const pl = clients.get(ws);
    if (pl && codeToWs.get(pl.student_code) === ws) {
        codeToWs.delete(pl.student_code);
    }
    clients.delete(ws);
    removePaClient(ws);
}

// =========================================================================
// ⚔️ Pixel Arena Online — Helpers, Matchmaking & 1v1 Match Lifecycle
// =========================================================================
function paRemoveFromQueue(ws) {
    const idx = paQueue.indexOf(ws);
    if (idx !== -1) paQueue.splice(idx, 1);
}

function paBroadcastQueueStatus() {
    const msg = JSON.stringify({
        type: 'pa_queue_status',
        queued: paQueue.length,
        online: paClients.size
    });
    for (const w of paQueue) {
        if (w.readyState === WebSocket.OPEN) {
            try { w.send(msg); } catch (e) {}
        }
    }
}

function paSanitizeLook(look) {
    if (!look || typeof look !== 'object') return null;
    const str = (v, fb) => (typeof v === 'string' && v.length <= 24) ? v : fb;
    const w = (look.weapon && typeof look.weapon === 'object')
        ? { wtype: str(look.weapon.wtype, 'sword'), color: str(look.weapon.color, '#b8733a') }
        : null;
    return {
        gender: look.gender === 'female' ? 'female' : 'male',
        skin: str(look.skin, '#f2c9a0'),
        hairColor: str(look.hairColor, '#3a2a1e'),
        helmet: look.helmet ? str(look.helmet, null) : null,
        armor: str(look.armor, '#9c7e55'),
        pants: str(look.pants, '#4d3b2c'),
        gloves: look.gloves ? str(look.gloves, null) : null,
        boots: look.boots ? str(look.boots, null) : null,
        necklace: look.necklace ? str(look.necklace, null) : null,
        weapon: w
    };
}

function paSanitizeBaseLook(base) {
    if (!base || typeof base !== 'object') return { skin: '#f2c9a0', hairColor: '#3a2a1e', shirt: '#9c7e55' };
    const str = (v, fb) => (typeof v === 'string' && v.length <= 24) ? v : fb;
    return {
        gender: base.gender === 'female' ? 'female' : 'male',
        skin: str(base.skin, '#f2c9a0'),
        hairColor: str(base.hairColor, '#3a2a1e'),
        shirt: str(base.shirt, '#9c7e55'),
        pants: base.pants ? str(base.pants, '#4d3b2c') : undefined
    };
}

function paSanitizeEquip(equip) {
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

function finishPaMatch(match, winnerSide, reason) {
    if (!match || !paMatches.has(match.id)) return;
    clearTimeout(match.timer);
    clearTimeout(match.roundTimer);
    match.phase = 'done';
    paMatches.delete(match.id);
    const msg = {
        type: 'pa_match_end',
        matchId: match.id,
        winnerSide,
        score: match.score,
        reason: reason || ''
    };
    for (const w of match.ws) {
        sendJson(w, msg);
        const p = paClients.get(w);
        if (p && p.matchId === match.id) {
            p.matchId = null;
            p.dead = false;
        }
    }
}

function finishPaRound(match, winnerSide, reason) {
    if (!match || !paMatches.has(match.id) || match.phase !== 'fight') return;
    clearTimeout(match.timer);
    clearTimeout(match.roundTimer);
    match.phase = 'roundEnd';
    if (winnerSide === 0 || winnerSide === 1) match.score[winnerSide]++;
    const done = match.score[0] >= 2 || match.score[1] >= 2 || match.round >= 5;
    const msg = {
        type: 'pa_round_end',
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
        if (!paMatches.has(match.id)) return;
        if (done) {
            const wSide = match.score[0] > match.score[1] ? 0 : (match.score[1] > match.score[0] ? 1 : -1);
            finishPaMatch(match, wSide, '');
        } else {
            match.round++;
            startPaRound(match);
        }
    }, 2400);
}

function startPaRound(match) {
    if (!match || !paMatches.has(match.id)) return;
    const p0 = paClients.get(match.ws[0]);
    const p1 = paClients.get(match.ws[1]);
    if (!p0 || !p1) {
        finishPaMatch(match, p0 ? 0 : (p1 ? 1 : -1), 'คู่ต่อสู้หลุดการเชื่อมต่อ');
        return;
    }
    match.phase = 'countdown';
    match.hitDedup.clear();
    p0.dead = false; p1.dead = false;
    p0.hp = p0.maxHp || 100; p1.hp = p1.maxHp || 100;
    const startMsg = {
        type: 'pa_round_start',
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
        if (!paMatches.has(match.id) || match.phase !== 'countdown') return;
        match.phase = 'fight';
        const fightMsg = {
            type: 'pa_fight_start',
            matchId: match.id,
            round: match.round,
            timerSec: 60,
            server_now: Date.now()
        };
        sendJson(match.ws[0], fightMsg);
        sendJson(match.ws[1], fightMsg);

        clearTimeout(match.roundTimer);
        match.roundTimer = setTimeout(() => {
            if (!paMatches.has(match.id) || match.phase !== 'fight') return;
            const c0 = paClients.get(match.ws[0]);
            const c1 = paClients.get(match.ws[1]);
            if (!c0 || !c1) return;
            const r0 = (c0.hp || 0) / Math.max(1, c0.maxHp || 100);
            const r1 = (c1.hp || 0) / Math.max(1, c1.maxHp || 100);
            const winSide = Math.abs(r0 - r1) < 0.001 ? -1 : (r0 > r1 ? 0 : 1);
            finishPaRound(match, winSide, 'หมดเวลา — ตัดสินจากพลังชีวิต');
        }, 60500);
    }, 3300);
}

function createPaMatch(ws0, ws1) {
    const p0 = paClients.get(ws0);
    const p1 = paClients.get(ws1);
    if (!p0 || !p1 || ws0 === ws1) return;
    paRemoveFromQueue(ws0);
    paRemoveFromQueue(ws1);

    const matchId = 'PA_M_' + (paMatchSeq++);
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
    paMatches.set(matchId, match);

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
    sendJson(ws0, { type: 'pa_match_found', matchId, side: 0, opponent: packOpp(p1), countdownMs: 3200 });
    sendJson(ws1, { type: 'pa_match_found', matchId, side: 1, opponent: packOpp(p0), countdownMs: 3200 });

    match.timer = setTimeout(() => startPaRound(match), 3200);
    paBroadcastQueueStatus();
}

function paTryMatchmake() {
    // ลบคนที่หลุดหรือไม่ได้อยู่ town ออกจากคิว
    for (let i = paQueue.length - 1; i >= 0; i--) {
        const w = paQueue[i];
        const p = paClients.get(w);
        if (!p || w.readyState !== WebSocket.OPEN || p.matchId || p.mode !== 'town') {
            paQueue.splice(i, 1);
        }
    }
    while (paQueue.length >= 2) {
        const wsA = paQueue.shift();
        const pA = paClients.get(wsA);
        // เลือกคู่ที่แรงค์ใกล้เคียงที่สุดในคิว
        let bestIdx = 0;
        let bestDiff = Infinity;
        for (let i = 0; i < paQueue.length; i++) {
            const pB = paClients.get(paQueue[i]);
            if (!pB) continue;
            const diff = Math.abs((pA.rating || 1000) - (pB.rating || 1000));
            if (diff < bestDiff) { bestDiff = diff; bestIdx = i; }
        }
        const wsB = paQueue.splice(bestIdx, 1)[0];
        if (wsA && wsB) createPaMatch(wsA, wsB);
    }
}

function removePaClient(ws) {
    const pl = paClients.get(ws);
    paRemoveFromQueue(ws);
    if (!pl) return;
    if (paIdToWs.get(pl.id) === ws) {
        paIdToWs.delete(pl.id);
    }
    if (pl.matchId) {
        const match = paMatches.get(pl.matchId);
        if (match) {
            const mySide = match.ws[0] === ws ? 0 : 1;
            const otherSide = 1 - mySide;
            // มอบชัยชนะให้อีกฝ่ายทันทีหากหลุดกลางแมตช์
            match.score[otherSide] = Math.max(2, match.score[otherSide]);
            finishPaMatch(match, otherSide, 'คู่ต่อสู้หลุดการเชื่อมต่อ');
        }
    }
    paClients.delete(ws);
    paBroadcastQueueStatus();
}

function handlePaMessage(ws, data, now) {
    if (data.type === 'pa_hello') {
        const id = String(data.id || '').trim().slice(0, 40);
        if (!id) return;
        const oldWs = paIdToWs.get(id);
        if (oldWs && oldWs !== ws) {
            removePaClient(oldWs);
            try { oldWs.terminate(); } catch (e) {}
        }
        paIdToWs.set(id, ws);
        const prev = paClients.get(ws);
        const pl = prev || {
            id,
            mode: 'town',
            matchId: null,
            x: 456,
            y: 372,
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
            chat: null,
            chatUntil: 0,
            lastSeen: now
        };
        pl.id = id;
        pl.name = String(data.name || 'นักรบ').trim().slice(0, 32) || 'นักรบ';
        pl.cls = String(data.cls || '').trim().slice(0, 30);
        pl.isStaff = !!data.isStaff;
        pl.isAdmin = !!data.isAdmin;
        pl.level = Math.round(clamp(data.level ?? 1, 1, 50));
        pl.rating = Math.round(clamp(data.rating ?? 1000, 0, 99999));
        pl.gs = Math.round(clamp(data.gs ?? 0, 0, 99999));
        pl.baseLook = paSanitizeBaseLook(data.baseLook);
        pl.equip = paSanitizeEquip(data.equip);
        pl.look = paSanitizeLook(data.look);
        pl.lastSeen = now;
        if (data.x !== undefined) pl.x = Number(clamp(data.x, 0, 1200).toFixed(1));
        if (data.y !== undefined) pl.y = Number(clamp(data.y, 0, 1200).toFixed(1));
        if (!pl.matchId && (data.mode === 'town' || data.mode === 'arena')) {
            pl.mode = data.mode;
        }
        paClients.set(ws, pl);
        sendJson(ws, { type: 'pa_welcome', id, online: paClients.size, server_now: now });
        return;
    }

    const pl = paClients.get(ws);
    if (!pl) return;
    pl.lastSeen = now;

    if (data.type === 'pa_state') {
        pl.x = Number(clamp(data.x ?? pl.x, 0, 1200).toFixed(1));
        pl.y = Number(clamp(data.y ?? pl.y, 0, 1200).toFixed(1));
        pl.aim = Number(clamp(data.aim ?? pl.aim, -10, 10).toFixed(3));
        pl.dir = Math.round(clamp(data.dir ?? pl.dir, 0, 3));
        pl.moving = !!data.moving;
        const validStates = ['idle', 'windup', 'swing', 'recover', 'dodge', 'block', 'stun', 'charge', 'tackle', 'foresight', 'perform', 'wyvern', 'turret', 'rapidfire', 'sip', 'sheathing', 'piercer', 'dive', 'spin', 'charge_rush', 'zsd'];
        if (validStates.includes(data.state)) pl.state = data.state;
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
        pl.demon = !!data.demon;
        pl.swMode = !!data.swMode;
        pl.swAmped = !!data.swAmped;
        pl.pCharge = !!data.pCharge;
        pl.gsLv = Math.round(clamp(data.gsLv ?? 1, 1, 3));
        pl.saed = !!data.saed;
        pl.sheathed = !!data.sheathed;
        pl.shieldOut = !!data.shieldOut;
        pl.spearOut = !!data.spearOut;
        pl.hammerOut = !!data.hammerOut;
        pl.sticky = !!data.sticky;
        if (!pl.matchId && (data.mode === 'town' || data.mode === 'arena')) {
            pl.mode = data.mode;
        }

        // ถ้าอยู่ในแมตช์ PvP ส่งต่อไปยังคู่ต่อสู้ทันที (0ms relay)
        if (pl.matchId) {
            const match = paMatches.get(pl.matchId);
            if (match && (match.phase === 'fight' || match.phase === 'roundEnd')) {
                const oppWs = match.ws[0] === ws ? match.ws[1] : match.ws[0];
                sendJson(oppWs, {
                    type: 'pa_opp_state',
                    matchId: match.id,
                    round: match.round,
                    x: pl.x, y: pl.y, aim: pl.aim, dir: pl.dir,
                    moving: pl.moving, state: pl.state, st: pl.st,
                    hp: pl.hp, maxHp: pl.maxHp, sta: pl.sta, maxSta: pl.maxSta,
                    dead: pl.dead, deadSide: pl.deadSide,
                    dodgeX: pl.dodgeX, dodgeY: pl.dodgeY, attackId: pl.attackId,
                    demon: pl.demon, swMode: pl.swMode, swAmped: pl.swAmped,
                    pCharge: pl.pCharge, gsLv: pl.gsLv, saed: pl.saed, sheathed: pl.sheathed, shieldOut: pl.shieldOut,
                    spearOut: pl.spearOut, hammerOut: pl.hammerOut, sticky: pl.sticky,
                    server_now: now
                });
            }
        }
        return;
    }

    if (data.type === 'pa_action') {
        const validStates = ['idle', 'windup', 'swing', 'recover', 'dodge', 'block', 'stun', 'charge', 'tackle', 'foresight', 'perform', 'wyvern', 'turret', 'rapidfire', 'sip', 'sheathing', 'piercer', 'dive', 'spin', 'charge_rush', 'zsd'];
        if (validStates.includes(data.state)) pl.state = data.state;
        pl.st = Number(clamp(data.st ?? 0, 0, 30).toFixed(3));
        if (data.x !== undefined) pl.x = Number(clamp(data.x, 0, 1200).toFixed(1));
        if (data.y !== undefined) pl.y = Number(clamp(data.y, 0, 1200).toFixed(1));
        if (data.aim !== undefined) pl.aim = Number(clamp(data.aim, -10, 10).toFixed(3));
        if (data.dodgeX !== undefined) pl.dodgeX = Number(clamp(data.dodgeX, -2, 2).toFixed(2));
        if (data.dodgeY !== undefined) pl.dodgeY = Number(clamp(data.dodgeY, -2, 2).toFixed(2));
        if (data.attackId !== undefined) pl.attackId = Math.round(clamp(data.attackId, 0, 999999));

        if (pl.matchId) {
            const match = paMatches.get(pl.matchId);
            if (match && match.phase === 'fight') {
                const oppWs = match.ws[0] === ws ? match.ws[1] : match.ws[0];
                sendJson(oppWs, {
                    type: 'pa_opp_action',
                    matchId: match.id,
                    round: match.round,
                    state: pl.state, st: pl.st, x: pl.x, y: pl.y, aim: pl.aim,
                    dodgeX: pl.dodgeX, dodgeY: pl.dodgeY, attackId: pl.attackId,
                    server_now: now
                });
            }
        } else if (pl.mode === 'town') {
            const msg = JSON.stringify({
                type: 'pa_town_action',
                id: pl.id,
                state: pl.state, st: pl.st, x: pl.x, y: pl.y, aim: pl.aim,
                dodgeX: pl.dodgeX, dodgeY: pl.dodgeY, attackId: pl.attackId
            });
            for (const [w, other] of paClients.entries()) {
                if (w === ws || w.readyState !== WebSocket.OPEN) continue;
                if (other.mode !== 'town' || other.matchId) continue;
                try { w.send(msg); } catch (e) {}
            }
        }
        return;
    }

    if (data.type === 'pa_chat') {
        const text = String(data.text || '').trim().slice(0, 60);
        if (!text) return;
        pl.chat = text;
        pl.chatUntil = now + 4500;
        const msg = JSON.stringify({
            type: 'pa_chat',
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
        for (const [w, other] of paClients.entries()) {
            if (w === ws || w.readyState !== WebSocket.OPEN) continue;
            if (other.mode !== 'town' || other.matchId) continue;
            try { w.send(msg); } catch (e) {}
        }
        return;
    }

    if (data.type === 'pa_queue_join') {
        if (pl.matchId || pl.mode !== 'town') return;
        if (!paQueue.includes(ws)) paQueue.push(ws);
        paTryMatchmake();
        paBroadcastQueueStatus();
        return;
    }

    if (data.type === 'pa_queue_leave') {
        paRemoveFromQueue(ws);
        paBroadcastQueueStatus();
        return;
    }

    if (data.type === 'pa_duel_req') {
        if (pl.matchId || pl.mode !== 'town') return;
        const targetId = String(data.targetId || '').trim().slice(0, 40);
        if (!targetId || targetId === pl.id) return;
        const targetWs = paIdToWs.get(targetId);
        const target = targetWs ? paClients.get(targetWs) : null;
        if (!target || target.matchId || target.mode !== 'town') {
            sendJson(ws, { type: 'pa_duel_error', message: 'ผู้เล่นเป้าหมายไม่ว่างในขณะนี้' });
            return;
        }
        sendJson(targetWs, {
            type: 'pa_duel_invite',
            fromId: pl.id,
            fromName: pl.name,
            fromCls: pl.cls || '',
            fromIsStaff: !!pl.isStaff,
            fromIsAdmin: !!pl.isAdmin,
            fromLevel: pl.level,
            fromRating: pl.rating,
            fromGs: pl.gs
        });
        sendJson(ws, { type: 'pa_duel_sent', targetId: target.id, targetName: target.name });
        return;
    }

    if (data.type === 'pa_duel_res') {
        const fromId = String(data.fromId || '').trim().slice(0, 40);
        const fromWs = paIdToWs.get(fromId);
        const challenger = fromWs ? paClients.get(fromWs) : null;
        if (!challenger) {
            if (data.accept) sendJson(ws, { type: 'pa_duel_error', message: 'ผู้ท้าชิงออกจากเกมไปแล้ว' });
            return;
        }
        if (!data.accept) {
            sendJson(fromWs, { type: 'pa_duel_declined', byName: pl.name });
            return;
        }
        if (pl.matchId || pl.mode !== 'town' || challenger.matchId || challenger.mode !== 'town') {
            sendJson(ws, { type: 'pa_duel_error', message: 'ไม่สามารถเริ่มการประลองได้ในขณะนี้' });
            return;
        }
        createPaMatch(fromWs, ws);
        return;
    }

    if (data.type === 'pa_hit') {
        if (!pl.matchId) return;
        const match = paMatches.get(pl.matchId);
        if (!match || match.phase !== 'fight') return;
        const mySide = match.ws[0] === ws ? 0 : 1;
        const oppWs = match.ws[1 - mySide];
        const atkId = Math.round(clamp(data.attackId ?? 0, 0, 999999));
        const dedupKey = `${match.round}:${mySide}:${atkId}`;
        if (match.hitDedup.has(dedupKey)) return;
        match.hitDedup.add(dedupKey);
        sendJson(oppWs, {
            type: 'pa_hit',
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
            tag: data.tag ? String(data.tag).slice(0, 24) : '',
            isKinsect: !!data.isKinsect
        });
        return;
    }

    if (data.type === 'pa_proj') {
        if (!pl.matchId) return;
        const match = paMatches.get(pl.matchId);
        if (!match || match.phase !== 'fight') return;
        const mySide = match.ws[0] === ws ? 0 : 1;
        const oppWs = match.ws[1 - mySide];
        const validKinds = ['arrow', 'kinsect', 'gs_wave', 'ls_wave', 'ls_wide', 'saed_wave', 'sw_wave', 'gl_flame', 'gl_chain_shield', 'shield_boom', 'twin_wind', 'lance_beam', 'lance_spear', 'chain_hook', 'hammer_throw', 'hh_big_note', 'xbow_bolt', 'sticky_bolt', 'cb_spark', 'quake_wave', 'sonic_note', 'dragon_piercer', 'arc_rain'];
        sendJson(oppWs, {
            type: 'pa_proj',
            matchId: match.id,
            round: match.round,
            kind: validKinds.includes(data.kind) ? data.kind : 'arrow',
            x: Number(clamp(data.x ?? pl.x, 0, 1200).toFixed(1)),
            y: Number(clamp(data.y ?? pl.y, 0, 1200).toFixed(1)),
            ang: Number(clamp(data.ang ?? 0, -10, 10).toFixed(3)),
            spd: Math.round(clamp(data.spd ?? 220, 60, 450)),
            range: Math.round(clamp(data.range ?? 135, 20, 250)),
            scale: Math.round(clamp(data.scale ?? 2, 1, 3)),
            song: data.song ? String(data.song).slice(0, 10) : '',
            powered: !!data.powered
        });
        return;
    }

    if (data.type === 'pa_hit_confirm') {
        if (!pl.matchId) return;
        const match = paMatches.get(pl.matchId);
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
            type: 'pa_hit_confirm',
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
            tag: data.tag ? String(data.tag).slice(0, 24) : '',
            isKinsect: !!data.isKinsect
        });
        if (pl.dead && match.phase === 'fight') {
            finishPaRound(match, oppSide, 'น็อกเอาต์!');
        }
        return;
    }

    if (data.type === 'pa_arena_leave') {
        if (pl.matchId) {
            const match = paMatches.get(pl.matchId);
            if (match) {
                const mySide = match.ws[0] === ws ? 0 : 1;
                const otherSide = 1 - mySide;
                match.score[otherSide] = Math.max(2, match.score[otherSide]);
                finishPaMatch(match, otherSide, 'คู่ต่อสู้ออกจากสนาม');
            }
            pl.matchId = null;
        }
        pl.mode = 'town';
        pl.dead = false;
        return;
    }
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
        pa_online: paClients.size,
        pa_queue: paQueue.length,
        pa_matches: paMatches.size,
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
        if (raw.length > 16384) return; // ป้องกันแพ็กเก็ตใหญ่ผิดปกติ
        let data;
        try { data = JSON.parse(raw.toString()); } catch (e) { return; }
        if (!data || typeof data !== 'object') return;

        const now = Date.now();

        // เส้นทางข้อความของ Pixel Arena Online (แยกจาก NSW Mini World)
        if (typeof data.type === 'string' && data.type.startsWith('pa_')) {
            handlePaMessage(ws, data, now);
            return;
        }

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

// ส่ง Snapshot ตำแหน่งผู้เล่นทุก 50ms (20Hz) แยกตามห้อง (NSW Mini World + Pixel Arena Town)
setInterval(() => {
    const now = Date.now();

    // --- 1) NSW Mini World ---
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

    // --- 2) Pixel Arena Online (Town Snapshot 20Hz) ---
    if (paClients.size > 0) {
        const townList = [];
        for (const [ws, pl] of paClients.entries()) {
            if (ws.readyState !== WebSocket.OPEN) {
                removePaClient(ws);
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
        const townPayload = JSON.stringify({
            type: 'pa_snapshot',
            online: paClients.size,
            queued: paQueue.length,
            server_now: now,
            players: townList
        });
        for (const [ws, pl] of paClients.entries()) {
            if (ws.readyState !== WebSocket.OPEN) continue;
            if (pl.mode === 'town' && !pl.matchId) {
                try { ws.send(townPayload); } catch (e) {}
            }
        }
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
    console.log(`[NSW Mini World & Pixel Arena WS] Listening on port ${PORT}`);
});
