import * as fs from "fs";
import * as path from "path";
import { pack, unpack } from "msgpackr";
import { Reply } from "zeromq";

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

  constructor(dataDir: string) {
    fs.mkdirSync(dataDir, { recursive: true });
    this.channelsFile = path.join(dataDir, "channels.txt");
    this.loginsFile = path.join(dataDir, "logins.jsonl");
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
}

function mkResponse(
  action: string, serverID: string, status: string,
  extra: Record<string, unknown> = {}
): Record<string, unknown> {
  return { version: 1, type: "response", action, timestamp: nowISO(), server_id: serverID, status, ...extra };
}

function handle(req: Record<string, unknown>, store: Store, serverID: string): Record<string, unknown> {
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

  return mkResponse(String(action ?? "unknown"), serverID, "error", { error_code: "UNKNOWN_ACTION", error_message: "unsupported action" });
}

async function main() {
  const serverID = envOr("SERVER_ID", "server_ts_1");
  const backendAddr = envOr("BROKER_BACKEND_ADDR", "tcp://broker:5556");
  const dataDir = envOr("DATA_DIR", "/app/data");

  const store = new Store(dataDir);
  const sock = new Reply();
  await sock.connect(backendAddr);
  console.log(`[SERVER:${serverID}] connected=${backendAddr}`);

  for await (const [rawMsg] of sock) {
    let rep: Record<string, unknown>;
    try {
      const req = unpack(rawMsg) as Record<string, unknown>;
      console.log(`[SERVER:${serverID}] RECV`, req);
      rep = handle(req, store, serverID);
    } catch (err) {
      rep = mkResponse("unknown", serverID, "error", { error_code: "BAD_REQUEST", error_message: String(err) });
    }
    console.log(`[SERVER:${serverID}] SEND`, rep);
    await sock.send(pack(rep));
  }
}

main().catch(err => { console.error(err); process.exit(1); });
