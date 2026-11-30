// О5.3–О5.4: порядок «підписка → межа → історія → накопичені» без пропусків і дублів (Node 22, без сервера).
// Перевіряється випадок, коли сповіщення створене між установленням підписки та читанням межі,
// і повторна доставка того самого сповіщення.   node client/tests/feed.test.mjs
import assert from "node:assert/strict";

const store = [];          // стрічка сервера: позиції 1..N
const push = (kind) => { const n = {position: store.length + 1, kind, payload: {}, created_at: new Date().toISOString()}; store.push(n); return n; };
push("team.assigned"); push("team.on_way");

let socket;
class FakeWebSocket {
    constructor() { socket = this; setTimeout(() => this.onopen?.(), 5); }
    deliver(n) { this.onmessage?.({data: JSON.stringify(n)}); }
    close(code) { this.onclose?.({code}); }
}

globalThis.fetch = async (url) => {
    const path = new URL(url).pathname + new URL(url).search;
    let body;
    if (path === "/v1/ws-tickets") body = {ticket: "t", expires_at: new Date().toISOString()};
    else if (path === "/v1/me/notifications/head") {
        // сповіщення #3 створено ПІСЛЯ підписки, але ДО читання межі: шлюз доставляє його в буфер
        const n = push("request.done"); socket.deliver(n);
        body = {position: store.length};
    } else if (path.startsWith("/v1/me/notifications")) {
        const after = Number(new URL(url).searchParams.get("after"));
        body = {items: store.filter((n) => n.position > after), next_after: store.length};
    }
    return new Response(JSON.stringify(body), {status: 200, headers: {"content-type": "application/json"}});
};

const {NotificationFeed} = await import("../api.js");
const applied = [];
const feed = new NotificationFeed({WebSocketImpl: FakeWebSocket, onNotification: (n) => applied.push(n.position)});
await feed.start();
socket.deliver(store[2]);                 // повторна доставка #3 — не застосовується вдруге
const n4 = push("team.assigned"); socket.deliver(n4);
assert.deepEqual(applied, [1, 2, 3, 4]);
console.log("стрічка застосована без пропусків і дублів:", applied.join(", "));
feed.stop();
