import { WebSocketServer } from './ws-lite.mjs';
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const LEADERBOARD_PATH = path.join(__dirname, 'leaderboard.json');

// オンライン対戦は全モード均一：3本先取（3スト）・障害物なし固定
const ONLINE_WINS_TO_MATCH = 3;
const ONLINE_OBSTACLES_ENABLED = false;

const PORT = Number(process.env.PORT || process.env.ONLINE_PORT || 8787);
const wss = new WebSocketServer({ port: PORT });

// ── State ──
const clients = new Map(); // ws -> clientInfo
let nextClientId = 1;

const casualQueue = []; // ws[]
const rankedQueue = []; // { ws, joinedAt }[]
const rooms = new Map(); // code -> Room
const matches = new Map(); // matchId -> Match
const leaderboard = new Map(); // playerId -> LeaderboardEntry

function loadLeaderboard() {
  try {
    if (!fs.existsSync(LEADERBOARD_PATH)) return;
    const raw = fs.readFileSync(LEADERBOARD_PATH, 'utf8');
    const arr = JSON.parse(raw);
    if (!Array.isArray(arr)) return;
    for (const item of arr) {
      if (item && typeof item.playerId === 'string') {
        leaderboard.set(item.playerId, item);
      }
    }
  } catch (err) {
    console.warn('[OnlineServer] Failed to load leaderboard:', err?.message || err);
  }
}

function saveLeaderboard() {
  try {
    const arr = Array.from(leaderboard.values());
    fs.writeFileSync(LEADERBOARD_PATH, JSON.stringify(arr, null, 2), 'utf8');
  } catch (err) {
    console.warn('[OnlineServer] Failed to save leaderboard:', err?.message || err);
  }
}

loadLeaderboard();

function send(ws, msg) {
  if (ws && ws.readyState === 1) {
    ws.send(JSON.stringify(msg));
  }
}

function generateRoomCode() {
  const chars = 'ABCDEFGHJKLMNPQRSTUVWXYZ23456789';
  let code = '';
  for (let i = 0; i < 5; i++) {
    code += chars[Math.floor(Math.random() * chars.length)];
  }
  return rooms.has(code) ? generateRoomCode() : code;
}

function getRankTier(rp) {
  if (rp >= 3000) return '龍虎マスター';
  if (rp >= 2200) return 'ダイヤモンド';
  if (rp >= 1600) return 'プラチナ';
  if (rp >= 1100) return 'ゴールド';
  if (rp >= 600) return 'シルバー';
  return 'ブロンズ';
}

function removeFromQueues(ws) {
  const cIdx = casualQueue.indexOf(ws);
  if (cIdx !== -1) casualQueue.splice(cIdx, 1);

  const rIdx = rankedQueue.findIndex((item) => item.ws === ws);
  if (rIdx !== -1) rankedQueue.splice(rIdx, 1);
}

function cleanupRoomFor(ws, notifyOther = true) {
  const info = clients.get(ws);
  if (!info || !info.roomCode) return;
  const room = rooms.get(info.roomCode);
  info.roomCode = null;
  if (!room) return;

  if (room.host === ws) {
    if (notifyOther && room.guest) {
      const guestInfo = clients.get(room.guest);
      if (guestInfo) guestInfo.roomCode = null;
      send(room.guest, { type: 'room_closed', reason: 'ホストがルームを閉じました' });
    }
    rooms.delete(room.code);
  } else if (room.guest === ws) {
    room.guest = null;
    room.guestReady = false;
    if (notifyOther && room.host) {
      send(room.host, {
        type: 'room_updated',
        room: serializeRoom(room),
      });
    }
  }
}

function serializeRoom(room) {
  const hostInfo = clients.get(room.host);
  const guestInfo = room.guest ? clients.get(room.guest) : null;
  return {
    code: room.code,
    winsToMatch: room.winsToMatch,
    obstaclesEnabled: room.obstaclesEnabled,
    host: hostInfo
      ? {
          id: hostInfo.id,
          name: hostInfo.name,
          charId: hostInfo.charId,
          rp: hostInfo.rp,
          rank: getRankTier(hostInfo.rp),
          ready: room.hostReady,
        }
      : null,
    guest: guestInfo
      ? {
          id: guestInfo.id,
          name: guestInfo.name,
          charId: guestInfo.charId,
          rp: guestInfo.rp,
          rank: getRankTier(guestInfo.rp),
          ready: room.guestReady,
        }
      : null,
  };
}

function applyRankedOutcome(winnerInfo, loserInfo) {
  const diff = loserInfo.rp - winnerInfo.rp;
  const upsetBonus = Math.max(-10, Math.min(20, Math.round(diff / 40)));
  const streakBonus = Math.min(15, winnerInfo.streak * 5);
  const gain = Math.max(15, 28 + upsetBonus + streakBonus);
  const loss = Math.max(10, Math.min(loserInfo.rp, 20 - Math.round(upsetBonus * 0.4)));

  winnerInfo.rp += gain;
  winnerInfo.wins += 1;
  winnerInfo.streak += 1;

  loserInfo.rp = Math.max(0, loserInfo.rp - loss);
  loserInfo.losses += 1;
  loserInfo.streak = 0;

  return { gain, loss };
}

function upsertLeaderboard(info, shouldSave = true) {
  if (!info || !info.playerId) return;
  leaderboard.set(info.playerId, {
    playerId: info.playerId,
    name: info.name,
    charId: info.charId,
    rp: info.rp,
    rank: getRankTier(info.rp),
    wins: info.wins,
    losses: info.losses,
    streak: info.streak,
    updatedAt: Date.now(),
  });
  if (shouldSave) saveLeaderboard();
}

function buildLeaderboardPayload(myPlayerId) {
  const sorted = Array.from(leaderboard.values()).sort((a, b) => {
    if (b.rp !== a.rp) return b.rp - a.rp;
    if (b.wins !== a.wins) return b.wins - a.wins;
    if (a.losses !== b.losses) return a.losses - b.losses;
    return (b.updatedAt || 0) - (a.updatedAt || 0);
  });

  const entries = sorted.slice(0, 50).map((entry, idx) => ({
    position: idx + 1,
    playerId: entry.playerId,
    name: entry.name,
    charId: entry.charId,
    rp: entry.rp,
    rank: entry.rank || getRankTier(entry.rp),
    wins: entry.wins,
    losses: entry.losses,
    streak: entry.streak,
  }));

  const myIdx = sorted.findIndex((e) => e.playerId === myPlayerId);
  return {
    type: 'leaderboard_data',
    entries,
    myRank: myIdx >= 0 ? myIdx + 1 : null,
    totalPlayers: sorted.length,
  };
}

function sendRankedUpdate(ws, subMode, delta, info) {
  send(ws, {
    type: 'ranked_update',
    subMode,
    delta,
    rp: info.rp,
    rank: getRankTier(info.rp),
    wins: info.wins,
    losses: info.losses,
    streak: info.streak,
  });
}

function cleanupMatchFor(ws, notifyOpponent = true) {
  const info = clients.get(ws);
  if (!info || !info.matchId) return;
  const match = matches.get(info.matchId);
  info.matchId = null;
  if (!match) return;

  const opponent = match.p1 === ws ? match.p2 : match.p1;
  if (opponent) {
    const oppInfo = clients.get(opponent);
    if (oppInfo) oppInfo.matchId = null;

    // 決着前に切断／途中退出した場合：切断された側を勝利（RPアップ）、切断した側を敗北（RPダウン）
    if (!match.reported && oppInfo) {
      match.reported = true;
      if (match.subMode === 'ranked') {
        const { gain, loss } = applyRankedOutcome(oppInfo, info);
        sendRankedUpdate(opponent, 'ranked', gain, oppInfo);
        sendRankedUpdate(ws, 'ranked', -loss, info);
      } else {
        oppInfo.wins += 1;
        info.losses += 1;
        sendRankedUpdate(opponent, match.subMode, 0, oppInfo);
      }
      upsertLeaderboard(oppInfo, false);
      upsertLeaderboard(info, true);
    }

    if (notifyOpponent) {
      send(opponent, { type: 'opponent_disconnected' });
    }
  }
  matches.delete(match.id);
}

let nextMatchId = 1;

function createMatch(p1Ws, p2Ws, subMode, winsToMatch, obstaclesEnabled, roomCode = null) {
  const p1Info = clients.get(p1Ws);
  const p2Info = clients.get(p2Ws);
  if (!p1Info || !p2Info) return;

  removeFromQueues(p1Ws);
  removeFromQueues(p2Ws);

  const matchId = `m_${nextMatchId++}`;
  const match = {
    id: matchId,
    subMode, // 'casual' | 'ranked' | 'room'
    p1: p1Ws,
    p2: p2Ws,
    winsToMatch,
    obstaclesEnabled,
    roomCode,
    reported: false,
    rematchVotes: new Set(),
  };

  matches.set(matchId, match);
  p1Info.matchId = matchId;
  p2Info.matchId = matchId;

  const payloadBase = {
    type: 'match_found',
    matchId,
    subMode,
    winsToMatch,
    obstaclesEnabled,
    p1: {
      id: p1Info.id,
      name: p1Info.name,
      charId: p1Info.charId,
      rp: p1Info.rp,
      rank: getRankTier(p1Info.rp),
    },
    p2: {
      id: p2Info.id,
      name: p2Info.name,
      charId: p2Info.charId,
      rp: p2Info.rp,
      rank: getRankTier(p2Info.rp),
    },
  };

  send(p1Ws, { ...payloadBase, role: 'p1' });
  send(p2Ws, { ...payloadBase, role: 'p2' });
}

function tryCasualMatch() {
  while (casualQueue.length >= 2) {
    const p1 = casualQueue.shift();
    const p2 = casualQueue.shift();
    if (!p1 || !p2 || p1.readyState !== 1 || p2.readyState !== 1) {
      if (p1 && p1.readyState === 1) casualQueue.unshift(p1);
      if (p2 && p2.readyState === 1) casualQueue.unshift(p2);
      break;
    }
    createMatch(p1, p2, 'casual', ONLINE_WINS_TO_MATCH, ONLINE_OBSTACLES_ENABLED);
  }
}

function tryRankedMatch() {
  const now = Date.now();
  for (let i = 0; i < rankedQueue.length; i++) {
    const a = rankedQueue[i];
    if (a.ws.readyState !== 1) continue;
    const aInfo = clients.get(a.ws);
    if (!aInfo) continue;

    const waitSecA = (now - a.joinedAt) / 1000;
    const maxDiffA = waitSecA > 10 ? 99999 : 350 + waitSecA * 80;

    for (let j = i + 1; j < rankedQueue.length; j++) {
      const b = rankedQueue[j];
      if (b.ws.readyState !== 1) continue;
      const bInfo = clients.get(b.ws);
      if (!bInfo) continue;

      const waitSecB = (now - b.joinedAt) / 1000;
      const maxDiffB = waitSecB > 10 ? 99999 : 350 + waitSecB * 80;
      const diff = Math.abs(aInfo.rp - bInfo.rp);

      if (diff <= Math.max(maxDiffA, maxDiffB)) {
        rankedQueue.splice(j, 1);
        rankedQueue.splice(i, 1);
        createMatch(a.ws, b.ws, 'ranked', ONLINE_WINS_TO_MATCH, ONLINE_OBSTACLES_ENABLED);
        return true;
      }
    }
  }
  return false;
}

// Periodically try ranked matching so widened search ranges match
setInterval(() => {
  while (tryRankedMatch()) {
    // match as many pairs as ready
  }
}, 1000);

function applyProfileFields(info, msg) {
  if (typeof msg.playerId === 'string' && msg.playerId.trim()) {
    info.playerId = msg.playerId.trim().slice(0, 48);
  }
  if (typeof msg.name === 'string' && msg.name.trim()) {
    info.name = msg.name.trim().slice(0, 16);
  }
  if (typeof msg.charId === 'string') {
    info.charId = msg.charId;
  }
  if (typeof msg.rp === 'number' && Number.isFinite(msg.rp)) {
    info.rp = Math.max(0, Math.round(msg.rp));
  }
  if (typeof msg.wins === 'number' && Number.isFinite(msg.wins)) {
    info.wins = Math.max(0, Math.round(msg.wins));
  }
  if (typeof msg.losses === 'number' && Number.isFinite(msg.losses)) {
    info.losses = Math.max(0, Math.round(msg.losses));
  }
  if (typeof msg.streak === 'number' && Number.isFinite(msg.streak)) {
    info.streak = Math.max(0, Math.round(msg.streak));
  }
}

wss.on('connection', (ws) => {
  const id = `P${nextClientId++}`;
  clients.set(ws, {
    id,
    playerId: id,
    name: `格闘家#${id.slice(1)}`,
    charId: 'soryu',
    rp: 1000,
    wins: 0,
    losses: 0,
    streak: 0,
    roomCode: null,
    matchId: null,
  });

  send(ws, {
    type: 'welcome',
    clientId: id,
    onlineCount: clients.size,
  });

  ws.on('message', (raw) => {
    let msg;
    try {
      msg = JSON.parse(raw.toString());
    } catch {
      return;
    }

    const info = clients.get(ws);
    if (!info) return;

    switch (msg.type) {
      case 'ping': {
        send(ws, { type: 'pong', t: msg.t });
        break;
      }

      case 'update_profile': {
        applyProfileFields(info, msg);
        upsertLeaderboard(info, true);

        // If in room, broadcast update
        if (info.roomCode) {
          const room = rooms.get(info.roomCode);
          if (room) {
            const payload = { type: 'room_updated', room: serializeRoom(room) };
            send(room.host, payload);
            if (room.guest) send(room.guest, payload);
          }
        }
        break;
      }

      case 'get_leaderboard': {
        upsertLeaderboard(info, false);
        send(ws, buildLeaderboardPayload(info.playerId));
        break;
      }

      case 'queue_join': {
        cleanupMatchFor(ws, true);
        cleanupRoomFor(ws, true);
        removeFromQueues(ws);

        applyProfileFields(info, msg);
        upsertLeaderboard(info, true);

        const subMode = msg.subMode === 'ranked' ? 'ranked' : 'casual';
        if (subMode === 'casual') {
          casualQueue.push(ws);
          send(ws, { type: 'queue_status', subMode: 'casual', waitingCount: casualQueue.length });
          tryCasualMatch();
        } else {
          rankedQueue.push({ ws, joinedAt: Date.now() });
          send(ws, { type: 'queue_status', subMode: 'ranked', waitingCount: rankedQueue.length });
          tryRankedMatch();
        }
        break;
      }

      case 'queue_cancel': {
        removeFromQueues(ws);
        send(ws, { type: 'queue_cancelled' });
        break;
      }

      case 'room_create': {
        cleanupMatchFor(ws, true);
        cleanupRoomFor(ws, true);
        removeFromQueues(ws);

        applyProfileFields(info, msg);
        upsertLeaderboard(info, true);

        const code = generateRoomCode();
        const room = {
          code,
          host: ws,
          guest: null,
          hostReady: true,
          guestReady: false,
          winsToMatch: ONLINE_WINS_TO_MATCH,
          obstaclesEnabled: ONLINE_OBSTACLES_ENABLED,
        };
        rooms.set(code, room);
        info.roomCode = code;
        send(ws, { type: 'room_created', room: serializeRoom(room) });
        break;
      }

      case 'room_join': {
        const code = String(msg.code || '').trim().toUpperCase();
        const room = rooms.get(code);
        if (!room) {
          send(ws, { type: 'room_error', message: `ルーム「${code}」が見つかりません` });
          break;
        }
        if (room.guest && room.guest !== ws) {
          send(ws, { type: 'room_error', message: `ルーム「${code}」は満員です` });
          break;
        }
        if (room.host === ws) {
          send(ws, { type: 'room_error', message: '自分が作成したルームです' });
          break;
        }

        cleanupMatchFor(ws, true);
        cleanupRoomFor(ws, true);
        removeFromQueues(ws);

        applyProfileFields(info, msg);
        upsertLeaderboard(info, true);

        room.guest = ws;
        room.guestReady = true;
        info.roomCode = code;

        const serialized = serializeRoom(room);
        send(room.host, { type: 'room_updated', room: serialized });
        send(room.guest, { type: 'room_joined', room: serialized });
        break;
      }

      case 'room_update_settings': {
        if (!info.roomCode) break;
        const room = rooms.get(info.roomCode);
        if (!room || room.host !== ws) break;
        room.winsToMatch = ONLINE_WINS_TO_MATCH;
        room.obstaclesEnabled = ONLINE_OBSTACLES_ENABLED;
        const payload = { type: 'room_updated', room: serializeRoom(room) };
        send(room.host, payload);
        if (room.guest) send(room.guest, payload);
        break;
      }

      case 'room_leave': {
        cleanupRoomFor(ws, true);
        send(ws, { type: 'room_left' });
        break;
      }

      case 'room_start': {
        if (!info.roomCode) break;
        const room = rooms.get(info.roomCode);
        if (!room || room.host !== ws || !room.guest) break;
        createMatch(room.host, room.guest, 'room', ONLINE_WINS_TO_MATCH, ONLINE_OBSTACLES_ENABLED, room.code);
        break;
      }

      case 'p2_input': {
        if (!info.matchId) break;
        const match = matches.get(info.matchId);
        if (!match || match.p2 !== ws) break;
        send(match.p1, {
          type: 'p2_input',
          input: msg.input,
        });
        break;
      }

      case 'state_sync': {
        if (!info.matchId) break;
        const match = matches.get(info.matchId);
        if (!match || match.p1 !== ws) break;
        send(match.p2, {
          type: 'state_sync',
          snapshot: msg.snapshot,
        });
        break;
      }

      case 'match_event': {
        if (!info.matchId) break;
        const match = matches.get(info.matchId);
        if (!match) break;
        const other = match.p1 === ws ? match.p2 : match.p1;
        send(other, {
          type: 'match_event',
          event: msg.event,
        });
        break;
      }

      case 'match_result': {
        if (!info.matchId) break;
        const match = matches.get(info.matchId);
        if (!match || match.p1 !== ws || match.reported) break;
        match.reported = true;

        const winnerRole = msg.winner; // 'p1' | 'p2' | 'draw'
        const p1Info = clients.get(match.p1);
        const p2Info = clients.get(match.p2);
        if (!p1Info || !p2Info) break;

        let p1Delta = 0;
        let p2Delta = 0;

        if (match.subMode === 'ranked' && winnerRole !== 'draw') {
          const p1Won = winnerRole === 'p1';
          const winnerInfo = p1Won ? p1Info : p2Info;
          const loserInfo = p1Won ? p2Info : p1Info;
          const { gain, loss } = applyRankedOutcome(winnerInfo, loserInfo);

          p1Delta = p1Won ? gain : -loss;
          p2Delta = p1Won ? -loss : gain;
        } else if (winnerRole !== 'draw') {
          if (winnerRole === 'p1') {
            p1Info.wins += 1;
            p2Info.losses += 1;
          } else {
            p2Info.wins += 1;
            p1Info.losses += 1;
          }
        }

        sendRankedUpdate(match.p1, match.subMode, p1Delta, p1Info);
        sendRankedUpdate(match.p2, match.subMode, p2Delta, p2Info);
        upsertLeaderboard(p1Info, false);
        upsertLeaderboard(p2Info, true);
        break;
      }

      case 'rematch_request': {
        if (!info.matchId) break;
        const match = matches.get(info.matchId);
        if (!match) break;
        match.rematchVotes.add(ws);
        const other = match.p1 === ws ? match.p2 : match.p1;
        send(other, { type: 'opponent_rematch_requested' });

        if (match.rematchVotes.has(match.p1) && match.rematchVotes.has(match.p2)) {
          match.reported = false;
          match.rematchVotes.clear();
          send(match.p1, { type: 'rematch_start' });
          send(match.p2, { type: 'rematch_start' });
        }
        break;
      }

      case 'leave_match': {
        cleanupMatchFor(ws, true);
        break;
      }
    }
  });

  ws.on('close', () => {
    removeFromQueues(ws);
    cleanupMatchFor(ws, true);
    cleanupRoomFor(ws, true);
    clients.delete(ws);
  });
});

console.log(`[OnlineServer] WebSocket server listening on ws://localhost:${PORT}`);
