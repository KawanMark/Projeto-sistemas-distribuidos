import * as fs from "fs";
import * as path from "path";
import { pack, unpack } from "msgpackr";
import { Publisher, Reply, Request } from "zeromq";

const USERNAME_RE = /^[a-zA-Z0-9_]{3,20}$/;
const CHANNEL_RE = /^[a-z0-9_-]{2,30}$/;

function parseISO(value: string): Date | null {
  if (!value) {
    return null;
  }
  const parsed = new Date(value);
  if (Number.isNaN(parsed.getTime())) {
    return null;
  }
  return parsed;
}

function envOr(key: string, fallback: string): string {
  return process.env[key] ?? fallback;
}

function sleep(ms: number): Promise<void> {
  return new Promise(resolve => setTimeout(resolve, ms));
}

class LogicalClock {
  private value = 0;

  tick(): number {
    this.value += 1;
    return this.value;
  }

  observe(received: unknown): number {
    const incoming = Number.parseInt(String(received), 10);
    if (Number.isFinite(incoming) && incoming > this.value) {
      this.value = incoming;
    }
    return this.value;
  }
}

class PhysicalClock {
  private offsetMillis = 0;

  nowISO(): string {
    return new Date(Date.now() + this.offsetMillis).toISOString().replace(/(\.\d{3})\d*Z/, "$1Z");
  }

  sync(referenceISO: unknown): boolean {
    const parsed = parseISO(String(referenceISO ?? ""));
    if (!parsed) {
      return false;
    }
    this.offsetMillis = parsed.getTime() - Date.now();
    return true;
  }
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
    const set = new Set(content.split("\n").map(line => line.trim()).filter(line => line.length > 0));
    return Array.from(set).sort();
  }

  createChannel(channel: string): { ok: boolean; errorCode?: string } {
    if (this.listChannels().includes(channel)) {
      return { ok: false, errorCode: "CHANNEL_ALREADY_EXISTS" };
    }
    fs.appendFileSync(this.channelsFile, `${channel}\n`, "utf8");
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

class ReferenceClient {
  constructor(
    private readonly address: string,
    private readonly serverID: string,
    private readonly logicalClock: LogicalClock,
    private readonly physicalClock: PhysicalClock
  ) {}

  async request(action: string, extra: Record<string, unknown> = {}): Promise<Record<string, unknown>> {
    const req = {
      version: 1,
      type: "reference_request",
      action,
      server_name: this.serverID,
      timestamp: this.physicalClock.nowISO(),
      logical_clock: this.logicalClock.tick(),
      ...extra
    };

    const sock = new Request();
    sock.receiveTimeout = 4000;

    try {
      await sock.connect(this.address);
      console.log(`[SERVER:${this.serverID}] REF_SEND`, req);
      await sock.send(pack(req));
      const [rawRep] = await sock.receive();
      const rep = unpack(rawRep) as Record<string, unknown>;
      this.logicalClock.observe(rep["logical_clock"]);
      const synced = this.physicalClock.sync(rep["reference_time"]);
      console.log(`[SERVER:${this.serverID}] REF_RECV`, rep, `synced=${synced}`);
      return rep;
    } finally {
      sock.close();
    }
  }
}

function mkResponse(
  action: string,
  serverID: string,
  status: string,
  logicalClock: LogicalClock,
  physicalClock: PhysicalClock,
  serverRank: number,
  extra: Record<string, unknown> = {}
): Record<string, unknown> {
  return {
    version: 1,
    type: "response",
    action,
    timestamp: physicalClock.nowISO(),
    server_id: serverID,
    server_rank: serverRank,
    status,
    logical_clock: logicalClock.tick(),
    ...extra
  };
}

function toStringValue(value: unknown): string {
  return typeof value === "string" ? value : "";
}

async function publishMessage(
  req: Record<string, unknown>,
  store: Store,
  serverID: string,
  serverRank: number,
  pubSock: Publisher,
  logicalClock: LogicalClock,
  physicalClock: PhysicalClock
): Promise<Record<string, unknown>> {
  const channel = toStringValue(req["channel"]);
  const message = toStringValue(req["message"]);

  if (!CHANNEL_RE.test(channel)) {
    return mkResponse("publish_message", serverID, "error", logicalClock, physicalClock, serverRank, {
      error_code: "INVALID_CHANNEL_NAME",
      error_message: "channel must match ^[a-z0-9_-]{2,30}$"
    });
  }

  if (!message.trim()) {
    return mkResponse("publish_message", serverID, "error", logicalClock, physicalClock, serverRank, {
      error_code: "INVALID_MESSAGE",
      error_message: "message must not be empty"
    });
  }

  if (!store.listChannels().includes(channel)) {
    const createResult = store.createChannel(channel);
    if (!createResult.ok && createResult.errorCode !== "CHANNEL_ALREADY_EXISTS") {
      return mkResponse("publish_message", serverID, "error", logicalClock, physicalClock, serverRank, {
        error_code: "STORAGE_ERROR",
        error_message: "could not persist channel"
      });
    }
  }

  const publication = {
    version: 1,
    type: "publication",
    action: "publish_message",
    timestamp: physicalClock.nowISO(),
    server_id: serverID,
    server_rank: serverRank,
    client_id: toStringValue(req["client_id"]),
    channel,
    message,
    request_timestamp: toStringValue(req["timestamp"]),
    logical_clock: logicalClock.tick()
  };

  await pubSock.send([channel, pack(publication)]);
  store.appendPublication(publication);
  return mkResponse("publish_message", serverID, "ok", logicalClock, physicalClock, serverRank);
}

async function handle(
  req: Record<string, unknown>,
  store: Store,
  serverID: string,
  serverRank: number,
  pubSock: Publisher,
  logicalClock: LogicalClock,
  physicalClock: PhysicalClock
): Promise<Record<string, unknown>> {
  const action = req["action"] as string | undefined;

  if (action === "login") {
    const username = String(req["username"] ?? "");
    if (!USERNAME_RE.test(username)) {
      return mkResponse("login", serverID, "error", logicalClock, physicalClock, serverRank, {
        error_code: "INVALID_USERNAME",
        error_message: "username must match ^[a-zA-Z0-9_]{3,20}$"
      });
    }
    store.appendLogin(username, physicalClock.nowISO());
    return mkResponse("login", serverID, "ok", logicalClock, physicalClock, serverRank);
  }

  if (action === "list_channels") {
    return mkResponse("list_channels", serverID, "ok", logicalClock, physicalClock, serverRank, {
      channels: store.listChannels()
    });
  }

  if (action === "create_channel") {
    const channel = String(req["channel"] ?? "");
    if (!CHANNEL_RE.test(channel)) {
      return mkResponse("create_channel", serverID, "error", logicalClock, physicalClock, serverRank, {
        error_code: "INVALID_CHANNEL_NAME",
        error_message: "channel must match ^[a-z0-9_-]{2,30}$"
      });
    }
    const result = store.createChannel(channel);
    if (!result.ok) {
      return mkResponse("create_channel", serverID, "error", logicalClock, physicalClock, serverRank, {
        error_code: result.errorCode,
        error_message: "channel already exists"
      });
    }
    return mkResponse("create_channel", serverID, "ok", logicalClock, physicalClock, serverRank);
  }

  if (action === "publish_message") {
    return publishMessage(req, store, serverID, serverRank, pubSock, logicalClock, physicalClock);
  }

  return mkResponse(String(action ?? "unknown"), serverID, "error", logicalClock, physicalClock, serverRank, {
    error_code: "UNKNOWN_ACTION",
    error_message: "unsupported action"
  });
}

async function tryGetRank(referenceClient: ReferenceClient, serverID: string): Promise<number> {
  for (let attempt = 1; attempt <= 30; attempt++) {
    try {
      const rep = await referenceClient.request("get_rank", { server_name: serverID });
      if (rep["status"] === "ok") {
        const rank = Number.parseInt(String(rep["rank"] ?? "0"), 10);
        if (Number.isFinite(rank) && rank > 0) {
          console.log(`[SERVER:${serverID}] rank=${rank}`);
          return rank;
        }
      }
    } catch {
      // retry below
    }
    console.log(`[SERVER:${serverID}] get_rank retry=${attempt}`);
    await sleep(1000);
  }
  return 0;
}

async function sendHeartbeat(referenceClient: ReferenceClient, serverID: string, currentRank: number): Promise<number> {
  try {
    const rep = await referenceClient.request("heartbeat", {
      server_name: serverID,
      server_rank: currentRank
    });

    if (rep["status"] !== "ok") {
      console.log(`[SERVER:${serverID}] heartbeat failed`, rep);
      return currentRank;
    }

    const rank = Number.parseInt(String(rep["rank"] ?? String(currentRank)), 10);
    if (Number.isFinite(rank) && rank > 0) {
      console.log(`[SERVER:${serverID}] heartbeat ok rank=${rank}`);
      return rank;
    }
    return currentRank;
  } catch (err) {
    console.log(`[SERVER:${serverID}] heartbeat error=${String(err)}`);
    return currentRank;
  }
}

async function main() {
  const serverID = envOr("SERVER_ID", "server_ts_1");
  const backendAddr = envOr("BROKER_BACKEND_ADDR", "tcp://broker:5556");
  const pubAddr = envOr("PUB_ADDR", "tcp://pubsub_proxy:5557");
  const referenceAddr = envOr("REFERENCE_ADDR", "tcp://reference:5560");
  const dataDir = envOr("DATA_DIR", "/app/data");
  const heartbeatEvery = Number.parseInt(envOr("HEARTBEAT_EVERY_MESSAGES", "10"), 10) || 10;

  const logicalClock = new LogicalClock();
  const physicalClock = new PhysicalClock();

  const store = new Store(dataDir);
  const repSock = new Reply();
  await repSock.connect(backendAddr);

  const pubSock = new Publisher();
  await pubSock.connect(pubAddr);

  const referenceClient = new ReferenceClient(referenceAddr, serverID, logicalClock, physicalClock);

  console.log(`[SERVER:${serverID}] connected=${backendAddr}`);
  console.log(`[SERVER:${serverID}] pub_connected=${pubAddr}`);
  console.log(`[SERVER:${serverID}] ref_connected=${referenceAddr}`);

  let serverRank = await tryGetRank(referenceClient, serverID);
  if (serverRank <= 0) {
    throw new Error(`failed to get rank for ${serverID}`);
  }

  try {
    const rep = await referenceClient.request("list_servers");
    if (rep["status"] === "ok") {
      console.log(`[SERVER:${serverID}] available_servers=`, rep["servers"]);
    }
  } catch {
    // optional on startup
  }

  let receivedMessages = 0;

  for await (const [rawMsg] of repSock) {
    receivedMessages += 1;

    let rep: Record<string, unknown>;
    try {
      const req = unpack(rawMsg) as Record<string, unknown>;
      logicalClock.observe(req["logical_clock"]);
      store.appendRequest(req, physicalClock.nowISO());
      console.log(`[SERVER:${serverID}] RECV`, req);
      rep = await handle(req, store, serverID, serverRank, pubSock, logicalClock, physicalClock);
    } catch (err) {
      rep = mkResponse("unknown", serverID, "error", logicalClock, physicalClock, serverRank, {
        error_code: "BAD_REQUEST",
        error_message: String(err)
      });
    }

    if (receivedMessages % heartbeatEvery === 0) {
      serverRank = await sendHeartbeat(referenceClient, serverID, serverRank);
    }

    store.appendResponse(rep, physicalClock.nowISO());
    console.log(`[SERVER:${serverID}] SEND`, rep);
    await repSock.send(pack(rep));
  }
}

main().catch(err => {
  console.error(err);
  process.exit(1);
});
