const WebSocket = require("ws");
const URL = "ws://localhost:8787";
const CODE = "test-room-1";
const results = [];
function log(m) { results.push(m); console.log(m); }

function client(role) {
  const ws = new WebSocket(URL);
  ws.on("open", () => ws.send(JSON.stringify({ type: "join", code: CODE, role })));
  ws.on("message", (raw) => {
    const m = JSON.parse(raw.toString());
    log(`[${role}] <- ${JSON.stringify(m)}`);
  });
  return ws;
}

(async () => {
  const cat = client("cat");
  await new Promise((r) => setTimeout(r, 300));
  const dog = client("dog");
  await new Promise((r) => setTimeout(r, 300));

  // dog가 상태 전송 → cat이 받아야 함
  dog.send(JSON.stringify({ type: "state", state: { role: "dog", nickname: "태환", status: "online", app: "롤", appSince: Date.now() } }));
  await new Promise((r) => setTimeout(r, 300));

  // cat이 이모티콘 전송 → dog가 받아야 함
  cat.send(JSON.stringify({ type: "emoji", emoji: "❤️" }));
  await new Promise((r) => setTimeout(r, 300));

  // 새 클라이언트가 들어오면 즉시 파트너 마지막 상태를 받는지
  const cat2 = client("cat");
  await new Promise((r) => setTimeout(r, 400));

  // 검증
  const catGotDogState = results.some((r) => r.startsWith("[cat] <-") && r.includes('"롤"') && r.includes('"online"'));
  const dogGotEmoji = results.some((r) => r.startsWith("[dog] <-") && r.includes('"emoji":"❤️"'));
  const cat2GotPeer = results.some((r) => r.startsWith("[cat] <-") && r.includes('"app":"롤"'));

  console.log("\n=== 결과 ===");
  console.log("dog 상태가 cat에 전달됨:", catGotDogState ? "✓" : "✗");
  console.log("cat 이모티콘이 dog에 전달됨:", dogGotEmoji ? "✓" : "✗");
  console.log("재접속 시 파트너 상태 즉시 수신:", cat2GotPeer ? "✓" : "✗");

  cat.close(); dog.close(); cat2.close();
  process.exit(catGotDogState && dogGotEmoji && cat2GotPeer ? 0 : 1);
})();
