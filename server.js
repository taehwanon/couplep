// CouplePet 실시간 중계 서버 (relay)
// - 커플 코드(room)별로 두 클라이언트(고양이/강아지)를 연결합니다.
// - 한쪽이 보낸 상태/프로그램/이모티콘을 다른 쪽으로 그대로 전달합니다.
// - 마지막 상태를 기억해, 새로 접속한 파트너에게 즉시 현재 상태를 보여줍니다.
// - 하트비트 타임아웃 시 파트너에게 'offline'을 통지합니다.

const http = require("http");
const { WebSocketServer } = require("ws");

const PORT = process.env.PORT || 8787;
const HEARTBEAT_TIMEOUT_MS = 15000; // 이 시간 동안 소식 없으면 오프라인 처리

// rooms: code -> { cat: {ws, last, lastSeen}, dog: {...} }
const rooms = new Map();

const server = http.createServer((req, res) => {
  // 헬스체크 (Render/Railway 등 배포 플랫폼용)
  if (req.url === "/" || req.url === "/health") {
    res.writeHead(200, { "Content-Type": "text/plain" });
    res.end("CouplePet relay is running");
    return;
  }
  res.writeHead(404);
  res.end();
});

const wss = new WebSocketServer({ server });

function getRoom(code) {
  if (!rooms.has(code)) rooms.set(code, {});
  return rooms.get(code);
}

function peerRole(role) {
  return role === "cat" ? "dog" : "cat";
}

function send(ws, obj) {
  if (ws && ws.readyState === ws.OPEN) {
    try {
      ws.send(JSON.stringify(obj));
    } catch (_) {}
  }
}

wss.on("connection", (ws) => {
  ws.meta = { code: null, role: null };

  ws.on("message", (raw) => {
    let msg;
    try {
      msg = JSON.parse(raw.toString());
    } catch {
      return;
    }

    // 1) 방 입장: { type:'join', code, role }
    if (msg.type === "join") {
      const code = String(msg.code || "").trim();
      const role = msg.role === "dog" ? "dog" : "cat";
      if (!code) return;

      ws.meta.code = code;
      ws.meta.role = role;
      const room = getRoom(code);

      // 같은 역할로 이미 접속한 이전 연결이 있으면 교체
      if (room[role] && room[role].ws && room[role].ws !== ws) {
        try { room[role].ws.close(); } catch (_) {}
      }
      room[role] = { ws, last: room[role]?.last || null, lastSeen: Date.now() };

      // 입장한 클라이언트에게 파트너의 마지막 상태를 즉시 전달
      const peer = room[peerRole(role)];
      if (peer && peer.last) {
        send(ws, { type: "peer", state: peer.last, online: isFresh(peer) });
      } else {
        send(ws, { type: "peer", state: null, online: false });
      }
      return;
    }

    const { code, role } = ws.meta;
    if (!code || !role) return;
    const room = getRoom(code);
    if (!room[role]) room[role] = { ws, last: null, lastSeen: Date.now() };
    room[role].lastSeen = Date.now();

    // 2) 상태 갱신(하트비트 겸용): { type:'state', state:{...} }
    if (msg.type === "state") {
      room[role].last = msg.state;
      const peer = room[peerRole(role)];
      if (peer) send(peer.ws, { type: "peer", state: msg.state, online: true });
      return;
    }

    // 3) 이모티콘/메시지: { type:'emoji', emoji:'❤️' }
    if (msg.type === "emoji") {
      const peer = room[peerRole(role)];
      if (peer) send(peer.ws, { type: "emoji", emoji: msg.emoji, at: Date.now() });
      return;
    }
  });

  ws.on("close", () => {
    const { code, role } = ws.meta;
    if (!code || !role) return;
    const room = rooms.get(code);
    if (!room || !room[role] || room[role].ws !== ws) return;
    // 연결만 끊고 마지막 상태는 잠시 보존(재접속 대비)
    room[role].ws = null;
    const peer = room[peerRole(role)];
    if (peer) send(peer.ws, { type: "peer-offline" });
  });
});

function isFresh(member) {
  return member && member.ws && Date.now() - member.lastSeen < HEARTBEAT_TIMEOUT_MS;
}

// 하트비트 감시: 타임아웃된 멤버를 오프라인으로 파트너에게 통지
setInterval(() => {
  const now = Date.now();
  for (const [code, room] of rooms) {
    for (const role of ["cat", "dog"]) {
      const m = room[role];
      if (!m) continue;
      if (m.ws && now - m.lastSeen > HEARTBEAT_TIMEOUT_MS) {
        const peer = room[peerRole(role)];
        if (peer) send(peer.ws, { type: "peer-offline" });
      }
    }
    // 양쪽 모두 비고 오래된 방은 정리
    const empty =
      (!room.cat || (!room.cat.ws && now - (room.cat.lastSeen || 0) > 600000)) &&
      (!room.dog || (!room.dog.ws && now - (room.dog.lastSeen || 0) > 600000));
    if (empty) rooms.delete(code);
  }
}, 5000);

server.listen(PORT, () => {
  console.log(`CouplePet relay listening on :${PORT}`);
});
