export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    const corsHeaders = {
      "Access-Control-Allow-Origin": "*",
      "Access-Control-Allow-Methods": "GET, OPTIONS",
      "Access-Control-Allow-Headers": "Content-Type",
    };

    if (request.method === "OPTIONS") {
      return new Response(null, { status: 204, headers: corsHeaders });
    }

    if (url.pathname === "/health") {
      return new Response(JSON.stringify({ ok: true, service: "neon-racing-server" }), {
        headers: { "Content-Type": "application/json", ...corsHeaders },
      });
    }

    if (url.pathname !== "/ws") {
      return new Response("Neon Racing Server is running. Connect via /ws", {
        status: 200,
        headers: corsHeaders,
      });
    }

    const upgradeHeader = request.headers.get("Upgrade");
    if (!upgradeHeader || upgradeHeader.toLowerCase() !== "websocket") {
      return new Response("Expected WebSocket upgrade", { status: 426, headers: corsHeaders });
    }

    if (!env.GAME_ROOM) {
      return new Response(
        JSON.stringify({
          error: "Missing GAME_ROOM Durable Object binding",
          hint: "Bind Durable Object class GameRoom to GAME_ROOM and add a migration.",
        }),
        { status: 500, headers: { "Content-Type": "application/json", ...corsHeaders } }
      );
    }

    const requested = (url.searchParams.get("room") || "").trim();
    const secret = url.searchParams.get("k") || "";

    let roomLabel; // что увидит игрок
    let roomKey; // имя Durable Object
    if (ROOM_CODE.test(requested)) {
      // приватная комната по коду (например AB12CD): всегда одна и та же, максимум 2 игрока
      roomLabel = requested.toUpperCase();
      roomKey = "p-" + roomLabel;
    } else {
      // быстрая игра: ищем комнату, где есть место
      roomLabel = await findAvailableRoom(env, requested, secret);
      roomKey = roomLabel;
    }

    url.searchParams.set("room", roomLabel);
    const stub = env.GAME_ROOM.get(env.GAME_ROOM.idFromName(roomKey));
    return stub.fetch(new Request(url.toString(), request));
  },
};

const ROOM_CODE = /^[A-Za-z0-9]{3,16}$/; // приватный код комнаты
const ROOM_AUTO = /^room-\d+$/i; // комната быстрой игры
const MAX_ROOMS_TO_CHECK = 10; // лимит подзапросов бесплатного плана — 50

async function findAvailableRoom(env, requestedRoom, secret) {
  const candidates = [];
  if (requestedRoom && ROOM_AUTO.test(requestedRoom)) {
    candidates.push(requestedRoom.toLowerCase());
  }
  for (let i = 1; i <= MAX_ROOMS_TO_CHECK; i++) {
    const name = `room-${i}`;
    if (!candidates.includes(name)) candidates.push(name);
  }

  for (const roomName of candidates) {
    const id = env.GAME_ROOM.idFromName(roomName);
    const stub = env.GAME_ROOM.get(id);
    const res = await stub.fetch("https://internal/status?k=" + encodeURIComponent(secret));
    if (res.ok) {
      const status = await res.json();
      // has = этот игрок уже сидит в комнате (переподключение), его место свободно
      if (status.players < 2 || status.has) {
        return roomName;
      }
    }
  }

  return `room-${Date.now()}`;
}

export class GameRoom {
  constructor(state, env) {
    this.state = state;
    this.env = env;
    this.sessions = new Map(); // playerId -> { ws, lastSeen, state, secret }
    this.maxPlayers = 2;
  }

  async fetch(request) {
    const url = new URL(request.url);
    const secret = /^[A-Za-z0-9]{8,64}$/.test(url.searchParams.get("k") || "")
      ? url.searchParams.get("k")
      : "";

    if (url.pathname === "/status") {
      this.cleanupStaleSessions();
      return new Response(
        JSON.stringify({
          players: this.sessions.size,
          maxPlayers: this.maxPlayers,
          full: this.sessions.size >= this.maxPlayers,
          has: !!secret && this.findBySecret(secret) !== null,
        }),
        { headers: { "Content-Type": "application/json" } }
      );
    }

    if (request.headers.get("Upgrade") !== "websocket") {
      return new Response("GameRoom Durable Object", { status: 200 });
    }

    this.cleanupStaleSessions();

    // тот же игрок вернулся после обрыва: старое соединение закрываем, id сохраняем
    let playerId = null;
    if (secret) {
      const old = this.findBySecret(secret);
      if (old !== null) {
        playerId = old;
        const oldSession = this.sessions.get(old);
        this.sessions.delete(old);
        try {
          oldSession.ws.close(4000, "Replaced");
        } catch {}
      }
    }

    if (!playerId && this.sessions.size >= this.maxPlayers) {
      return new Response("Room is full (max 2 real players)", { status: 429 });
    }

    const pair = new WebSocketPair();
    const [client, server] = Object.values(pair);
    playerId = playerId || crypto.randomUUID().slice(0, 8);
    const roomName = url.searchParams.get("room") || "auto";

    server.accept();
    this.sessions.set(playerId, {
      ws: server,
      lastSeen: Date.now(),
      state: null,
      secret,
    });

    server.send(
      JSON.stringify({
        type: "welcome",
        playerId,
        room: roomName,
        playersCount: this.sessions.size,
        maxPlayers: this.maxPlayers,
        npcManagedLocally: true,
      })
    );

    this.broadcast(
      {
        type: "player_joined",
        playerId,
        playersCount: this.sessions.size,
      },
      playerId
    );

    server.addEventListener("message", (event) => {
      const session = this.sessions.get(playerId);
      if (!session || session.ws !== server) return;
      session.lastSeen = Date.now();

      if (typeof event.data !== "string" || event.data.length > 4096) return;

      try {
        const data = JSON.parse(event.data);
        if (data.type === "ping") {
          server.send(JSON.stringify({ type: "pong", t: Date.now(), clientT: data.t }));
          return;
        }
        if (data.type === "state") {
          session.state = data;
          this.broadcast(
            {
              type: "state",
              playerId,
              payload: data,
            },
            playerId
          );
          return;
        }
        if (data.type === "relay") {
          // служебные сообщения игроков друг другу: лобби, готовность, попадания
          this.broadcast({ type: "relay", playerId, payload: data.payload }, playerId);
        }
      } catch {
        // Игнорируем некорректный JSON, чтобы не ронять комнату
      }
    });

    const handleDisconnect = () => {
      const current = this.sessions.get(playerId);
      if (!current || current.ws !== server) return; // это уже заменённое соединение
      this.sessions.delete(playerId);
      this.broadcast({
        type: "player_left",
        playerId,
        playersCount: this.sessions.size,
      });
    };

    server.addEventListener("close", handleDisconnect);
    server.addEventListener("error", handleDisconnect);

    return new Response(null, { status: 101, webSocket: client });
  }

  findBySecret(secret) {
    for (const [id, session] of this.sessions.entries()) {
      if (session.secret && session.secret === secret) return id;
    }
    return null;
  }

  cleanupStaleSessions() {
    const now = Date.now();
    const timeoutMs = 45_000;
    for (const [id, session] of [...this.sessions.entries()]) {
      if (now - session.lastSeen > timeoutMs) {
        this.sessions.delete(id);
        try {
          session.ws.close(1000, "Timeout");
        } catch {}
        this.broadcast({
          type: "player_left",
          playerId: id,
          playersCount: this.sessions.size,
        });
      }
    }
  }

  broadcast(message, excludePlayerId = null) {
    const text = JSON.stringify(message);
    for (const [id, session] of [...this.sessions.entries()]) {
      if (id === excludePlayerId) continue;
      try {
        session.ws.send(text);
      } catch {
        this.sessions.delete(id);
      }
    }
  }
}

