import * as fs from "fs";
import * as path from "path";
import { pack, unpack } from "msgpackr";
import { Publisher, Reply } from "zeromq";

const USERNAME_RE = /^[a-zA-Z0-9_]{3,20}$/;
const CHANNEL_RE = /^[a-z0-9_-]{2,30}$/;

function nowISO(): string {
  return new Date().toISOString().replace(/(\.\d{3})\d*Z/, "$1Z");
}

function envOr(key: string, fallback: string): string {
  return process.env[key] ?? fallback;
}

class Store {
  private channelsFile: string;
  private loginsFile: string;
  private requestsFile: string;
  private responsesFile: string;
  private publicationsFile: string;

  constructor(dataDir: string) {
    fs.mkdirSync(dataDir, { recursive: true });
    this.channelsFile = path.join(dataDir, "channels.txt");
    this.loginsFile = path.join(dataDir, "logins.jsonl");
    this.requestsFile = path.join(dataDir, "requests.jsonl");
    this.responsesFile = path.join(dataDir, "responses.jsonl");
    this.publicationsFile = path.join(dataDir, "publications.jsonl");
    if (!fs.existsSync(this.channelsFile)) {
      fs.writeFileSync(this.channelsFile, "geral\n", "utf8");
    }
  }

  listChannels(): string[] {
    const content = fs.readFileSync(this.channelsFile, "utf8");
    const set = new Set(
      content.split("\n").map(l => l.trim()).filter(l => l.length > 0)
    );
    return Array.from(set).sort();
  }

  createChannel(channel: string): { ok: boolean; errorCode?: string } {
    if (this.listChannels().includes(channel)) {
      return { ok: false, errorCode: "CHANNEL_ALREADY_EXISTS" };
    }
    fs.appendFileSync(this.channelsFile, channel + "\n", "utf8");
    return { ok: true };
  }

  appendLogin(username: string, timestamp: string): void {
    fs.appendFileSync(this.loginsFile, JSON.stringify({ username, timestamp }) + "\n", "utf8");
  }

  appendRequest(request: Record<string, unknown>, receivedAt: string): void {
    fs.appendFileSync(this.requestsFile, JSON.stringify({ received_at: receivedAt, request }) + "\n", "utf8");
  }

  appendResponse(response: Record<string, unknown>, sentAt: string): void {
    fs.appendFileSync(this.responsesFile, JSON.stringify({ sent_at: sentAt, response }) + "\n", "utf8");
  }

  appendPublication(publication: Record<string, unknown>): void {
    fs.appendFileSync(this.publicationsFile, JSON.stringify(publication) + "\n", "utf8");
  }
}

function mkResponse(
  action: string, serverID: string, status: string,
  extra: Record<string, unknown> = {}
): Record<string, unknown> {
  return { version: 1, type: "response", action, timestamp: nowISO(), server_id: serverID, status, ...extra };
}

function toStringValue(value: unknown): string {
  return typeof value === "string" ? value : "";
}

async function handle(
  req: Record<string, unknown>,
  store: Store,
  serverID: string,
  pubSock: Publisher
): Promise<Record<string, unknown>> {
  const action = req["action"] as string | undefined;

  if (action === "login") {
    const username = String(req["username"] ?? "");
    if (!USERNAME_RE.test(username)) {
      return mkResponse("login", serverID, "error", { error_code: "INVALID_USERNAME", error_message: "username must match ^[a-zA-Z0-9_]{3,20}$" });
    }
    store.appendLogin(username, nowISO());
    return mkResponse("login", serverID, "ok");
  }

  if (action === "list_channels") {
    return mkResponse("list_channels", serverID, "ok", { channels: store.listChannels() });
  }

  if (action === "create_channel") {
    const channel = String(req["channel"] ?? "");
    if (!CHANNEL_RE.test(channel)) {
      return mkResponse("create_channel", serverID, "error", { error_code: "INVALID_CHANNEL_NAME", error_message: "channel must match ^[a-z0-9_-]{2,30}$" });
    }
    const result = store.createChannel(channel);
    if (!result.ok) {
      return mkResponse("create_channel", serverID, "error", { error_code: result.errorCode, error_message: "channel already exists" });
    }
    return mkResponse("create_channel", serverID, "ok");
  }

  if (action === "publish_message") {
    const channel = toStringValue(req["channel"]);
    const message = toStringValue(req["message"]);

    if (!CHANNEL_RE.test(channel)) {
      return mkResponse("publish_message", serverID, "error", { error_code: "INVALID_CHANNEL_NAME", error_message: "channel must match ^[a-z0-9_-]{2,30}$" });
    }

    if (!message.trim()) {
      return mkResponse("publish_message", serverID, "error", { error_code: "INVALID_MESSAGE", error_message: "message must not be empty" });
    }

    if (!store.listChannels().includes(channel)) {
      const createResult = store.createChannel(channel);
      if (!createResult.ok && createResult.errorCode !== "CHANNEL_ALREADY_EXISTS") {
        return mkResponse("publish_message", serverID, "error", { error_code: "STORAGE_ERROR", error_message: "could not persist channel" });
      }
    }

    const publication = {
      version: 1,
      type: "publication",
      action: "publish_message",
      timestamp: nowISO(),
      server_id: serverID,
      client_id: toStringValue(req["client_id"]),
      channel,
      message,
      request_timestamp: toStringValue(req["timestamp"])
    };

    await pubSock.send([channel, pack(publication)]);
    store.appendPublication(publication);
    return mkResponse("publish_message", serverID, "ok");
  }

  return mkResponse(String(action ?? "unknown"), serverID, "error", { error_code: "UNKNOWN_ACTION", error_message: "unsupported action" });
}

async function main() {
  const serverID = envOr("SERVER_ID", "server_ts_1");
  const backendAddr = envOr("BROKER_BACKEND_ADDR", "tcp://broker:5556");
  const pubAddr = envOr("PUB_ADDR", "tcp://pubsub_proxy:5557");
  const dataDir = envOr("DATA_DIR", "/app/data");

  const store = new Store(dataDir);
  const repSock = new Reply();
  await repSock.connect(backendAddr);

  const pubSock = new Publisher();
  await pubSock.connect(pubAddr);

  console.log(`[SERVER:${serverID}] connected=${backendAddr}`);
  console.log(`[SERVER:${serverID}] pub_connected=${pubAddr}`);

  for await (const [rawMsg] of repSock) {
    let rep: Record<string, unknown>;
    try {
      const req = unpack(rawMsg) as Record<string, unknown>;
      store.appendRequest(req, nowISO());
      console.log(`[SERVER:${serverID}] RECV`, req);
      rep = await handle(req, store, serverID, pubSock);
    } catch (err) {
      rep = mkResponse("unknown", serverID, "error", { error_code: "BAD_REQUEST", error_message: String(err) });
    }
    store.appendResponse(rep, nowISO());
    console.log(`[SERVER:${serverID}] SEND`, rep);
    await repSock.send(pack(rep));
  }
}

main().catch(err => { console.error(err); process.exit(1); });
