// Звернення до системи лише через адресу nginx: базова адреса, токен входу, Idempotency-Key, Problem Details.
// Запуск поза Compose:  python -m http.server 8081 --bind 127.0.0.1 --directory client

const memory = new Map();  // для Node (тести): sessionStorage браузера недоступне
const store = globalThis.sessionStorage ?? {getItem: (k) => memory.get(k) ?? null, setItem: (k, v) => memory.set(k, v),
                                            removeItem: (k) => memory.delete(k)};
export const API = store.getItem("api") ?? globalThis.API_URL ?? "http://localhost:8080";
export const WS = API.replace(/^http/, "ws") + "/v1/ws";

export class Problem extends Error {
    constructor(status, body) {
        super(body?.title ?? `HTTP ${status}`);
        this.status = status;
        this.body = body;
    }
}

// ЛР3, О3.3: непрозорий токен зберігається в sessionStorage вкладки (не в cookie): браузер не додає
// його до запитів сторонніх сайтів, тож CSRF неможливий; закриття вкладки забуває токен.
export const getToken = () => store.getItem("token");
export const getMe = () => JSON.parse(store.getItem("me") ?? "null");

export async function login(loginName, password) {
    const {data} = await call("POST", "/v1/auth/login", {body: {login: loginName, password}});
    store.setItem("token", data.access_token);
    store.setItem("me", JSON.stringify(data.user));
    return data.user;
}

export async function logout() {
    try { await call("POST", "/v1/auth/logout"); } finally { store.removeItem("token"); store.removeItem("me"); }
}

export async function call(method, path, {body, idempotencyKey, headers = {}} = {}) {
    const reply = await fetch(API + path, {
        method,
        headers: {
            ...(body !== undefined ? {"Content-Type": "application/json"} : {}),
            ...(getToken() ? {Authorization: `Bearer ${getToken()}`} : {}),
            ...(idempotencyKey ? {"Idempotency-Key": idempotencyKey} : {}),
            ...headers,
        },
        body: body !== undefined ? JSON.stringify(body) : undefined,
    });

    const type = reply.headers.get("content-type") ?? "";
    const data = type.includes("json") ? await reply.json() : await reply.text();
    if (!reply.ok) {
        const problem = new Problem(reply.status, typeof data === "object" ? data : {title: data});
        problem.retryAfter = Number(reply.headers.get("retry-after")) || 0;
        throw problem;
    }

    return {status: reply.status, headers: reply.headers, data};
}

export const newKey = () => crypto.randomUUID();

// Читає всі сторінки списку за next_cursor (О1.5, О1.7).
export async function listAll(path, limit = 20) {
    const items = [];
    let cursor = null;
    let pages = 0;
    do {
        const query = new URLSearchParams({limit: String(limit)});
        if (cursor) query.set("cursor", cursor);
        const {data} = await call("GET", `${path}?${query}`);
        items.push(...data.items);
        cursor = data.next_cursor ?? null;
        pages += 1;
    } while (cursor);
    return {items, pages};
}

// ---------- ЛР2, О2.4: повторні спроби ----------
// Результат невідомий: відповіді так і не отримано (обрив з'єднання, 5xx), тож запит міг бути
// виконаний. Повтор із тим самим ключем безпечний — сервер поверне збережений результат.
export class UnknownResult extends Error {
    constructor(attempts, last) {
        super("Результат невідомий");
        this.attempts = attempts;
        this.last = last;
    }
}

const RETRYABLE = new Set([429, 502, 503, 504]);
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

// Змінювальний запит із повторами: ОДИН ключ ідемпотентності на всі спроби; пауза — експоненційна
// з випадковим розсіюванням (full jitter), не менша за Retry-After; обмежені кількість спроб і загальний час.
export async function callWithRetry(method, path, {body, key = newKey(), maxAttempts = 5, maxTotalMs = 15_000,
                                                   baseMs = 250, capMs = 4_000, onAttempt} = {}) {
    const started = Date.now();
    let last = null;
    for (let attempt = 1; attempt <= maxAttempts; attempt += 1) {
        let retryAfterMs = 0;
        try {
            const reply = await call(method, path, {body, idempotencyKey: key});
            onAttempt?.({attempt, status: reply.status, key});
            return {...reply, attempts: attempt, key};
        } catch (error) {
            const inProgress = error instanceof Problem && error.status === 409 &&
                String(error.body?.type ?? "").endsWith("idempotency-key-in-progress");
            const retryable = !(error instanceof Problem) || RETRYABLE.has(error.status) || inProgress;
            onAttempt?.({attempt, status: error instanceof Problem ? error.status : "мережа", key});
            if (!retryable) throw error;          // 4xx за змістом (404, 409 «немає команди», 422) — не повторюємо
            last = error;
            if (error.retryAfter) retryAfterMs = error.retryAfter * 1000;
        }
        const backoff = Math.random() * Math.min(capMs, baseMs * 2 ** (attempt - 1));
        const pause = Math.max(backoff, retryAfterMs);
        if (attempt === maxAttempts || Date.now() - started + pause > maxTotalMs) break;
        await sleep(pause);
    }
    throw new UnknownResult(maxAttempts, last);
}

// ---------- ЛР4, О4.5: довга операція ----------
// Запуск (202 + Location) і опитування стану з дотриманням Retry-After до кінцевого стану.
export async function runOperation(path, {onState, maxWaitMs = 120_000} = {}) {
    const key = newKey();
    const started = await callWithRetry("POST", path, {key});
    let location = started.headers.get("location");
    let wait = Number(started.headers.get("retry-after") || 1) * 1000;
    const deadline = Date.now() + maxWaitMs;
    let op = started.data;
    onState?.(op);
    while (op.status === "pending" || op.status === "running") {
        if (Date.now() + wait > deadline) throw new UnknownResult(0, null);
        await sleep(wait);
        const reply = await call("GET", location);
        op = reply.data;
        wait = Number(reply.headers.get("retry-after") || 1) * 1000;
        onState?.(op);
    }
    return op;
}

// ---------- ЛР5, О5.3–О5.4: сповіщення наживо зі стрічкою ----------
// Порядок без пропусків: 1) підписка (WebSocket) — нові сповіщення накопичуються в буфері;
// 2) читається межа head; 3) історія після останньої застосованої позиції до межі;
// 4) застосовуються накопичені з позицією > останньої. Повтор (та сама позиція) удруге не застосовується.
// Після розриву — повторне підключення й дочитування від останньої застосованої позиції.
export class NotificationFeed {
    constructor({onNotification, onStatus, WebSocketImpl = globalThis.WebSocket, origin} = {}) {
        this.applied = 0;
        this.onNotification = onNotification ?? (() => {});
        this.onStatus = onStatus ?? (() => {});
        this.WebSocketImpl = WebSocketImpl;
        this.origin = origin;
        this.stopped = false;
        this.retry = 0;
    }

    apply(item) {
        if (item.position <= this.applied) return false;  // дубль або вже прочитане з історії
        this.applied = item.position;
        this.onNotification(item);
        return true;
    }

    async start() {
        this.stopped = false;
        await this.connect();
    }

    stop() {
        this.stopped = true;
        this.socket?.close(1000);
    }

    async connect() {
        const buffer = [];
        let syncing = true;
        const {data: ticket} = await call("POST", "/v1/ws-tickets");
        const options = this.origin ? {headers: {Origin: this.origin}} : undefined;
        const socket = new this.WebSocketImpl(`${WS}?ticket=${encodeURIComponent(ticket.ticket)}`, options);
        this.socket = socket;
        socket.onmessage = (event) => {
            const item = JSON.parse(event.data);
            if (syncing) buffer.push(item); else this.apply(item);
        };
        socket.onclose = (event) => {
            this.onStatus(`з'єднання закрито (${event.code})`);
            if (this.stopped || event.code === 1008) return;  // 1008 — вихід або відмова: не перепідключаємось
            const pause = Math.min(10_000, 500 * 2 ** this.retry++) * (0.5 + Math.random() / 2);
            setTimeout(() => this.connect().catch((e) => this.onStatus(`помилка: ${e.message}`)), pause);
        };
        await new Promise((resolve, reject) => { socket.onopen = resolve; socket.onerror = reject; });
        this.retry = 0;
        this.onStatus("підключено");
        const {data: head} = await call("GET", "/v1/me/notifications/head");
        while (this.applied < head.position) {
            const {data} = await call("GET", `/v1/me/notifications?after=${this.applied}&limit=100`);
            if (!data.items.length) break;
            data.items.forEach((item) => this.apply(item));
        }
        syncing = false;
        buffer.sort((a, b) => a.position - b.position).forEach((item) => this.apply(item));
    }
}
