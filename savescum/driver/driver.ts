import * as dns from "node:dns/promises";
import * as fs from "node:fs";
import * as os from "node:os";
import * as path from "node:path";
import pg from "pg";
import * as sdk from "./savescum.ts";

const { Client } = pg;

const PG_SRV_NAME = process.env.PG_SRV_NAME ?? "_postgresql._tcp.pg.default";
const PG_PORT_SRV_NAME = process.env.PG_PORT_SRV_NAME ?? "_5432._tcp.pg.default";
const PRIMARY_HOST = process.env.PG_PRIMARY_HOST ?? "pg1";
const REPLICA_HOST = process.env.PG_REPLICA_HOST ?? "pg2";
const PG_USER = process.env.PG_USER ?? "postgres";
const PG_DATABASE = process.env.PG_DATABASE ?? "ledger";

const NUM_ACCOUNTS = 8;
const INITIAL_BALANCE = 1000;
const TOTAL_BALANCE = NUM_ACCOUNTS * INITIAL_BALANCE;
const KV_KEYS = ["k1", "k2", "k3", "k4", "k5"];
const WORKER_COUNT = 3;

interface TxRecord {
  txKey: string;
  fromId: number;
  toId: number;
  amount: number;
  mode: "local" | "remote_apply";
}

let txSeq = 1;
let kvSeq = 1;
let maxPrimaryLsn = 0n;
let maxReplicaLsn = 0n;

const localCommittedTx = new Map<string, TxRecord>();
const remoteApplyCommittedTx = new Map<string, TxRecord>();
const attemptedTx = new Set<string>();
const rolledBackTx = new Set<string>();

const kvModel = new Map<string, { minSeq: number; maxSeq: number }>();
const inFlightKv = new Set<string>();

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function parseLsn(lsn: string | null | undefined): bigint {
  if (!lsn || !lsn.includes("/")) return 0n;
  const [hi, lo] = lsn.split("/");
  try {
    return (BigInt(`0x${hi}`) << 32n) | BigInt(`0x${lo}`);
  } catch {
    return 0n;
  }
}

function isTransientPgError(err: unknown): boolean {
  const msg = err instanceof Error ? err.message : String(err);
  const code = (err as { code?: string } | null)?.code ?? "";
  return (
    /^(08|57|53|40001|40P01|25006)/.test(code) ||
    /ECONNREFUSED|ECONNRESET|ETIMEDOUT|EPIPE|EHOSTUNREACH|ENETUNREACH/i.test(code) ||
    /Connection terminated|timeout|terminating connection|starting up|shutting down|recovery mode|conflict with recovery|could not serialize|deadlock|socket|ECONN|ETIMEDOUT|Client has encountered a connection error/i.test(
      msg
    )
  );
}

interface PgResult<T> {
  ok: true;
  value: T;
  notices: string[];
}

interface PgError {
  ok: false;
  transient: boolean;
  error: string;
  code: string;
}

async function withClient<T>(
  host: string,
  fn: (client: InstanceType<typeof Client>, notices: string[]) => Promise<T>,
  timeoutMs = 2500
): Promise<PgResult<T> | PgError> {
  const client = new Client({
    host,
    port: 5432,
    user: PG_USER,
    database: PG_DATABASE,
    connectionTimeoutMillis: timeoutMs,
    statement_timeout: Math.max(1000, timeoutMs - 300),
    query_timeout: timeoutMs,
  });
  const notices: string[] = [];
  client.on("notice", (n: { message?: string }) => {
    if (n?.message) notices.push(n.message);
  });
  client.on("error", () => {
    // handled via promise rejection
  });

  let timer: ReturnType<typeof setTimeout> | null = null;
  try {
    const work = (async () => {
      await client.connect();
      return await fn(client, notices);
    })();
    const timeout = new Promise<never>((_, reject) => {
      timer = setTimeout(() => {
        try {
          client.end().catch(() => {});
        } catch {
          // ignore
        }
        reject(new Error(`pg operation timeout on ${host}`));
      }, timeoutMs);
    });
    const value = await Promise.race([work, timeout]);
    return { ok: true, value, notices };
  } catch (err) {
    const msg = err instanceof Error ? err.message : String(err);
    const code = (err as { code?: string } | null)?.code ?? "";
    return { ok: false, transient: isTransientPgError(err), error: msg, code };
  } finally {
    if (timer) clearTimeout(timer);
    try {
      await client.end();
    } catch {
      // ignore
    }
  }
}

async function verifyDnsSrv(): Promise<void> {
  const [svcSrvs, portSrvs] = await Promise.all([
    dns.resolveSrv(PG_SRV_NAME),
    dns.resolveSrv(PG_PORT_SRV_NAME),
  ]);
  const svcTargets = svcSrvs.map((r) => `${r.name.replace(/\.$/, "")}:${r.port}`).sort();
  const portTargets = portSrvs.map((r) => `${r.name.replace(/\.$/, "")}:${r.port}`).sort();
  sdk.always("pg_dns_srv_discovered_both_nodes", svcTargets.length === 2, {
    query: PG_SRV_NAME,
    targets: svcTargets,
  });
  sdk.always(
    "pg_dns_srv_port_consistent",
    JSON.stringify(svcTargets) === JSON.stringify(portTargets),
    { svcTargets, portTargets }
  );
  sdk.reachable("pg_dns_srv_ok");
}

async function verifyRuntimeCapabilities(): Promise<void> {
  const readTrim = (p: string): string => {
    try {
      return fs.readFileSync(p, "utf8").trim();
    } catch {
      return "";
    }
  };

  const memMax = readTrim("/sys/fs/cgroup/memory.max");
  const cpuMax = readTrim("/sys/fs/cgroup/cpu.max");
  const cpuOnline = readTrim("/sys/devices/system/cpu/online");
  const maxMapCount = readTrim("/proc/sys/vm/max_map_count");
  const aioMaxNr = readTrim("/proc/sys/fs/aio-max-nr");

  sdk.always("pg_cgroup_v2_memory_limit_visible", /^\d+$/.test(memMax) && Number(memMax) > 0, {
    memMax,
  });
  sdk.always("pg_cgroup_v2_cpu_limit_visible", /^\d+\s+\d+$/.test(cpuMax), { cpuMax });
  sdk.always("pg_sysfs_cpu_visible", cpuOnline.length > 0, { cpuOnline });
  sdk.always("pg_vm_max_map_count_raised", Number(maxMapCount) >= 262144, { maxMapCount });
  sdk.always("pg_fs_aio_max_nr_raised", Number(aioMaxNr) >= 1048576, { aioMaxNr });

  // Verify inotify (AEZ-1053) delivers a live filesystem watch event.
  const tmpFile = path.join(os.tmpdir(), "pg-inotify-probe.conf");
  fs.writeFileSync(tmpFile, "v=1\n");
  const inotifyFired = await new Promise<boolean>((resolve) => {
    let done = false;
    const finish = (ok: boolean) => {
      if (done) return;
      done = true;
      try {
        watcher.close();
      } catch {
        // ignore
      }
      resolve(ok);
    };
    const watcher = fs.watch(tmpFile, () => finish(true));
    watcher.on("error", () => finish(false));
    setTimeout(() => {
      try {
        fs.writeFileSync(tmpFile, "v=2\n");
      } catch {
        finish(false);
      }
    }, 20);
    setTimeout(() => finish(false), 1000);
  });
  sdk.always("pg_inotify_watch_works", inotifyFired, { tmpFile });
}

async function waitForNode(host: string): Promise<void> {
  for (let i = 0; i < 160; i++) {
    const res = await withClient(host, async (c) => {
      const r = await c.query("SELECT 1 AS ok");
      return r.rows[0]?.ok === 1;
    });
    if (res.ok && res.value) return;
    await sleep(250);
  }
  throw new Error(`PostgreSQL node ${host} did not become ready`);
}

async function setupCluster(): Promise<void> {
  await verifyDnsSrv();
  await verifyRuntimeCapabilities();
  await waitForNode(PRIMARY_HOST);
  await waitForNode(REPLICA_HOST);

  // Verify O_DIRECT, data checksums, fsync, full_page_writes, wal_segment_size on primary & replica.
  for (const host of [PRIMARY_HOST, REPLICA_HOST]) {
    const res = await withClient(host, async (c) => {
      const r = await c.query(`
        SELECT
          current_setting('debug_io_direct') AS io_direct,
          current_setting('data_checksums') AS data_checksums,
          current_setting('fsync') AS fsync,
          current_setting('full_page_writes') AS fpw,
          current_setting('wal_segment_size') AS wal_seg,
          pg_is_in_recovery() AS in_recovery
      `);
      return r.rows[0] as {
        io_direct: string;
        data_checksums: string;
        fsync: string;
        fpw: string;
        wal_seg: string;
        in_recovery: boolean;
      };
    });
    if (!res.ok) {
      throw new Error(`Failed to inspect settings on ${host}: ${res.error}`);
    }
    const s = res.value;
    sdk.always(
      `pg_${host}_o_direct_enabled`,
      s.io_direct.includes("data") && s.io_direct.includes("wal"),
      s
    );
    sdk.always(`pg_${host}_data_checksums_enabled`, s.data_checksums === "on", s);
    sdk.always(`pg_${host}_fsync_and_fpw_enabled`, s.fsync === "on" && s.fpw === "on", s);
    if (host === PRIMARY_HOST) {
      sdk.always("pg_primary_not_in_recovery", s.in_recovery === false, s);
    } else {
      sdk.always("pg_replica_in_recovery", s.in_recovery === true, s);
    }
  }

  // Wait until streaming replication is active on pg1.
  let streamingReady = false;
  for (let i = 0; i < 80; i++) {
    const res = await withClient(PRIMARY_HOST, async (c) => {
      const r = await c.query(
        "SELECT state, sync_state FROM pg_stat_replication WHERE application_name = 'pg2'"
      );
      return r.rows[0] as { state: string; sync_state: string } | undefined;
    });
    if (res.ok && res.value && res.value.state === "streaming") {
      streamingReady = true;
      break;
    }
    await sleep(250);
  }
  sdk.always("pg_streaming_replication_active", streamingReady, {});
  if (!streamingReady) {
    throw new Error("Streaming replication from pg1 to pg2 did not reach streaming state");
  }

  // Initialize schema with remote_apply so pg2 has the exact initial schema before faults begin.
  const initRes = await withClient(
    PRIMARY_HOST,
    async (c) => {
      await c.query("BEGIN");
      await c.query("SET LOCAL synchronous_commit = remote_apply");
      await c.query(`
        CREATE TABLE IF NOT EXISTS accounts (
          id INT PRIMARY KEY,
          balance INT NOT NULL CHECK (balance >= 0),
          version INT NOT NULL DEFAULT 0
        )
      `);
      await c.query(`
        CREATE TABLE IF NOT EXISTS tx_log (
          tx_key TEXT PRIMARY KEY,
          from_id INT NOT NULL,
          to_id INT NOT NULL,
          amount INT NOT NULL,
          sync_mode TEXT NOT NULL
        )
      `);
      await c.query(`
        CREATE TABLE IF NOT EXISTS kv_store (
          k TEXT PRIMARY KEY,
          seq INT NOT NULL,
          val TEXT NOT NULL
        )
      `);
      for (let id = 1; id <= NUM_ACCOUNTS; id++) {
        await c.query(
          "INSERT INTO accounts (id, balance, version) VALUES ($1, $2, 0) ON CONFLICT (id) DO NOTHING",
          [id, INITIAL_BALANCE]
        );
      }
      for (const k of KV_KEYS) {
        await c.query(
          "INSERT INTO kv_store (k, seq, val) VALUES ($1, 0, 'init') ON CONFLICT (k) DO NOTHING",
          [k]
        );
        kvModel.set(k, { minSeq: 0, maxSeq: 0 });
      }
      const lsnRes = await c.query("SELECT pg_current_wal_lsn()::text AS lsn");
      await c.query("COMMIT");
      return lsnRes.rows[0]?.lsn as string;
    },
    5000
  );
  if (!initRes.ok) {
    throw new Error(`Schema initialization failed: ${initRes.error}`);
  }
  maxPrimaryLsn = parseLsn(initRes.value);
  sdk.reachable("pg_cluster_setup_complete");
}

async function opTransfer(mode: "local" | "remote_apply", serializable: boolean): Promise<void> {
  const fromId = sdk.drawInt(1, NUM_ACCOUNTS);
  let toId = sdk.drawInt(1, NUM_ACCOUNTS);
  if (toId === fromId) {
    toId = (fromId % NUM_ACCOUNTS) + 1;
  }
  const amount = sdk.drawInt(1, 35);
  const seq = txSeq++;
  const txKey = `tx-${mode}-${seq}`;
  attemptedTx.add(txKey);

  sdk.op("pg_transfer", { txKey, fromId, toId, amount, mode, serializable });

  const lo = Math.min(fromId, toId);
  const hi = Math.max(fromId, toId);

  const res = await withClient(
    PRIMARY_HOST,
    async (c) => {
      await c.query(
        serializable ? "BEGIN ISOLATION LEVEL SERIALIZABLE" : "BEGIN ISOLATION LEVEL READ COMMITTED"
      );
      await c.query(`SET LOCAL synchronous_commit = ${mode}`);
      if (mode === "remote_apply") {
        await c.query("SET LOCAL statement_timeout = '1400ms'");
      }
      const locked = await c.query(
        "SELECT id, balance FROM accounts WHERE id IN ($1, $2) ORDER BY id FOR UPDATE",
        [lo, hi]
      );
      const fromRow = locked.rows.find((r: { id: number }) => r.id === fromId) as
        | { id: number; balance: number }
        | undefined;
      if (!fromRow || fromRow.balance < amount) {
        await c.query("ROLLBACK");
        return { committed: false as const, lsn: "" };
      }
      await c.query(
        "UPDATE accounts SET balance = balance - $1, version = version + 1 WHERE id = $2",
        [amount, fromId]
      );
      await c.query(
        "UPDATE accounts SET balance = balance + $1, version = version + 1 WHERE id = $2",
        [amount, toId]
      );
      await c.query(
        "INSERT INTO tx_log (tx_key, from_id, to_id, amount, sync_mode) VALUES ($1, $2, $3, $4, $5)",
        [txKey, fromId, toId, amount, mode]
      );
      const lsnRes = await c.query("SELECT pg_current_wal_lsn()::text AS lsn");
      await c.query("COMMIT");
      return { committed: true as const, lsn: String(lsnRes.rows[0]?.lsn ?? "") };
    },
    mode === "remote_apply" ? 2200 : 2500
  );

  if (!res.ok) {
    sdk.always("pg_transfer_no_unexpected_error", res.transient, {
      txKey,
      mode,
      code: res.code,
      error: res.error,
    });
    return;
  }

  if (!res.value.committed) {
    rolledBackTx.add(txKey);
    return;
  }

  const syncWaitCanceled = res.notices.some((n) =>
    /canceling wait for synchronous replication|committed locally/i.test(n)
  );
  const rec: TxRecord = { txKey, fromId, toId, amount, mode };
  localCommittedTx.set(txKey, rec);
  sdk.sometimes("pg_local_transfer_committed", true);
  if (serializable) {
    sdk.sometimes("pg_serializable_commit_succeeded", true);
  }
  if (mode === "remote_apply" && !syncWaitCanceled) {
    remoteApplyCommittedTx.set(txKey, rec);
    sdk.sometimes("pg_remote_apply_commit_succeeded", true);
    sdk.explore("pg_sync_commits", String(Math.min(remoteApplyCommittedTx.size, 20)));
  }
}

async function opRollbackProbe(): Promise<void> {
  const fromId = sdk.drawInt(1, NUM_ACCOUNTS);
  const toId = (fromId % NUM_ACCOUNTS) + 1;
  const amount = sdk.drawInt(1, 20);
  const seq = txSeq++;
  const txKey = `tx-rb-${seq}`;
  sdk.op("pg_rollback", { txKey });

  const res = await withClient(PRIMARY_HOST, async (c) => {
    await c.query("BEGIN");
    await c.query("SET LOCAL synchronous_commit = local");
    await c.query(
      "INSERT INTO tx_log (tx_key, from_id, to_id, amount, sync_mode) VALUES ($1, $2, $3, $4, 'rollback')",
      [txKey, fromId, toId, amount]
    );
    await c.query("UPDATE accounts SET balance = balance - $1 WHERE id = $2", [amount, fromId]);
    await c.query("ROLLBACK");
    return true;
  });

  if (res.ok) {
    rolledBackTx.add(txKey);
    sdk.sometimes("pg_explicit_rollback_completed", true);
  } else {
    sdk.always("pg_rollback_no_unexpected_error", res.transient, {
      txKey,
      code: res.code,
      error: res.error,
    });
  }
}

async function opKvCas(): Promise<void> {
  const key = sdk.drawChoice(KV_KEYS);
  if (inFlightKv.has(key)) return;
  inFlightKv.add(key);
  try {
    const model = kvModel.get(key) ?? { minSeq: 0, maxSeq: 0 };
    const next = kvSeq++;
    const prevMax = model.maxSeq;
    model.maxSeq = next;
    kvModel.set(key, model);
    sdk.op("pg_kv_cas", { key, next });

    const res = await withClient(PRIMARY_HOST, async (c) => {
      await c.query("BEGIN");
      await c.query("SET LOCAL synchronous_commit = local");
      const cur = await c.query("SELECT seq FROM kv_store WHERE k = $1 FOR UPDATE", [key]);
      const obs = Number(cur.rows[0]?.seq ?? -1);
      sdk.always("pg_kv_monotonic_before_update", obs >= model.minSeq && obs <= prevMax, {
        key,
        observed: obs,
        minSeq: model.minSeq,
        prevMax,
      });
      await c.query("UPDATE kv_store SET seq = $2, val = $3 WHERE k = $1", [
        key,
        next,
        `val-${next}`,
      ]);
      await c.query("COMMIT");
      return next;
    });

    if (res.ok) {
      model.minSeq = next;
      kvModel.set(key, model);
      sdk.sometimes("pg_kv_cas_committed", true);
    } else {
      sdk.always("pg_kv_cas_no_unexpected_error", res.transient, {
        key,
        code: res.code,
        error: res.error,
      });
    }
  } finally {
    inFlightKv.delete(key);
  }
}

async function opConfigReload(): Promise<void> {
  const workMem = sdk.drawChoice(["2MB", "3MB", "4MB"]);
  sdk.op("pg_config_reload", { workMem });
  const res = await withClient(PRIMARY_HOST, async (c) => {
    await c.query(`ALTER SYSTEM SET work_mem = '${workMem}'`);
    const r = await c.query("SELECT pg_reload_conf() AS reloaded");
    return Boolean(r.rows[0]?.reloaded);
  });
  if (res.ok) {
    sdk.always("pg_reload_conf_returned_true", res.value === true, { workMem });
    sdk.sometimes("pg_config_reloaded", true);
  } else {
    sdk.always("pg_reload_conf_no_unexpected_error", res.transient, {
      workMem,
      code: res.code,
      error: res.error,
    });
  }
}

async function opAuditPrimary(): Promise<void> {
  sdk.op("pg_audit_primary");
  // Snapshot model sets BEFORE issuing the query so concurrent commits after query start aren't falsely flagged.
  const expectedLocal = Array.from(localCommittedTx.keys());
  const expectedRolledBack = Array.from(rolledBackTx);
  const kvSnapshot = new Map<string, { minSeq: number }>();
  for (const [k, m] of kvModel.entries()) {
    kvSnapshot.set(k, { minSeq: m.minSeq });
  }
  const minLsnBefore = maxPrimaryLsn;

  const res = await withClient(PRIMARY_HOST, async (c) => {
    const accRes = await c.query("SELECT id, balance FROM accounts ORDER BY id");
    const txRes = await c.query("SELECT tx_key FROM tx_log");
    const kvRes = await c.query("SELECT k, seq FROM kv_store");
    const statRes = await c.query(`
      SELECT
        pg_current_wal_lsn()::text AS lsn,
        COALESCE(checksum_failures, 0)::int AS checksum_failures
      FROM pg_stat_database
      WHERE datname = current_database()
    `);
    return {
      accounts: accRes.rows as Array<{ id: number; balance: number }>,
      txKeys: new Set((txRes.rows as Array<{ tx_key: string }>).map((r) => r.tx_key)),
      kvRows: kvRes.rows as Array<{ k: string; seq: number }>,
      lsn: String(statRes.rows[0]?.lsn ?? ""),
      checksumFailures: Number(statRes.rows[0]?.checksum_failures ?? 0),
    };
  });

  if (!res.ok) {
    sdk.always("pg_primary_audit_no_unexpected_error", res.transient, {
      code: res.code,
      error: res.error,
    });
    return;
  }

  const { accounts, txKeys, kvRows, lsn, checksumFailures } = res.value;
  const total = accounts.reduce((acc, r) => acc + Number(r.balance), 0);
  const minBal = accounts.reduce((acc, r) => Math.min(acc, Number(r.balance)), Infinity);

  sdk.always("pg_primary_conservation", accounts.length === NUM_ACCOUNTS && total === TOTAL_BALANCE, {
    total,
    expected: TOTAL_BALANCE,
    accountCount: accounts.length,
  });
  sdk.always("pg_primary_non_negative", minBal >= 0, { minBal });
  sdk.always("pg_primary_zero_checksum_failures", checksumFailures === 0, { checksumFailures });

  const missingCommitted = expectedLocal.filter((k) => !txKeys.has(k));
  sdk.always("pg_primary_no_lost_commits", missingCommitted.length === 0, {
    missingCount: missingCommitted.length,
    sample: missingCommitted.slice(0, 5),
  });

  const leakedRolledBack = expectedRolledBack.filter((k) => txKeys.has(k));
  sdk.always("pg_primary_no_aborted_tx", leakedRolledBack.length === 0, {
    leaked: leakedRolledBack.slice(0, 5),
  });

  const phantom = Array.from(txKeys).filter((k) => !attemptedTx.has(k));
  sdk.always("pg_primary_no_phantom_tx", phantom.length === 0, {
    phantom: phantom.slice(0, 5),
  });

  for (const row of kvRows) {
    const snap = kvSnapshot.get(row.k);
    if (snap) {
      sdk.always("pg_primary_kv_no_regression", Number(row.seq) >= snap.minSeq, {
        key: row.k,
        observed: Number(row.seq),
        minSeq: snap.minSeq,
      });
    }
  }

  const parsedLsn = parseLsn(lsn);
  if (parsedLsn > 0n) {
    sdk.always("pg_primary_monotonic_lsn", parsedLsn >= minLsnBefore, {
      observed: lsn,
      minBefore: minLsnBefore.toString(16),
    });
    if (parsedLsn > maxPrimaryLsn) {
      maxPrimaryLsn = parsedLsn;
    }
  }

  sdk.sometimes("pg_primary_audit_succeeded", true);
  sdk.explore("pg_committed_tx_count", String(Math.min(txKeys.size, 30)));
}

async function opAuditReplica(): Promise<void> {
  sdk.op("pg_audit_replica");
  const expectedRemoteApply = Array.from(remoteApplyCommittedTx.keys());
  const expectedRolledBack = Array.from(rolledBackTx);
  const minReplayBefore = maxReplicaLsn;

  const res = await withClient(REPLICA_HOST, async (c) => {
    const accRes = await c.query("SELECT id, balance FROM accounts ORDER BY id");
    const txRes = await c.query("SELECT tx_key FROM tx_log");
    const statRes = await c.query(`
      SELECT
        pg_is_in_recovery() AS in_recovery,
        pg_last_wal_replay_lsn()::text AS replay_lsn,
        COALESCE(checksum_failures, 0)::int AS checksum_failures
      FROM pg_stat_database
      WHERE datname = current_database()
    `);
    return {
      accounts: accRes.rows as Array<{ id: number; balance: number }>,
      txKeys: new Set((txRes.rows as Array<{ tx_key: string }>).map((r) => r.tx_key)),
      inRecovery: Boolean(statRes.rows[0]?.in_recovery),
      replayLsn: String(statRes.rows[0]?.replay_lsn ?? ""),
      checksumFailures: Number(statRes.rows[0]?.checksum_failures ?? 0),
    };
  });

  if (!res.ok) {
    sdk.always("pg_replica_audit_no_unexpected_error", res.transient, {
      code: res.code,
      error: res.error,
    });
    return;
  }

  const { accounts, txKeys, inRecovery, replayLsn, checksumFailures } = res.value;
  const total = accounts.reduce((acc, r) => acc + Number(r.balance), 0);
  const minBal = accounts.reduce((acc, r) => Math.min(acc, Number(r.balance)), Infinity);

  sdk.always("pg_replica_stays_in_recovery", inRecovery === true, { inRecovery });
  sdk.always("pg_replica_conservation", accounts.length === NUM_ACCOUNTS && total === TOTAL_BALANCE, {
    total,
    expected: TOTAL_BALANCE,
    accountCount: accounts.length,
  });
  sdk.always("pg_replica_non_negative", minBal >= 0, { minBal });
  sdk.always("pg_replica_zero_checksum_failures", checksumFailures === 0, { checksumFailures });

  const missingSync = expectedRemoteApply.filter((k) => !txKeys.has(k));
  sdk.always("pg_replica_remote_apply_durable", missingSync.length === 0, {
    missingCount: missingSync.length,
    sample: missingSync.slice(0, 5),
  });

  const leakedRolledBack = expectedRolledBack.filter((k) => txKeys.has(k));
  sdk.always("pg_replica_no_aborted_tx", leakedRolledBack.length === 0, {
    leaked: leakedRolledBack.slice(0, 5),
  });

  const phantom = Array.from(txKeys).filter((k) => !attemptedTx.has(k));
  sdk.always("pg_replica_no_phantom_tx", phantom.length === 0, {
    phantom: phantom.slice(0, 5),
  });

  const parsedReplay = parseLsn(replayLsn);
  if (parsedReplay > 0n) {
    sdk.always("pg_replica_monotonic_replay_lsn", parsedReplay >= minReplayBefore, {
      observed: replayLsn,
      minBefore: minReplayBefore.toString(16),
    });
    if (parsedReplay > maxReplicaLsn) {
      maxReplicaLsn = parsedReplay;
    }
  }

  sdk.sometimes("pg_replica_audit_succeeded", true);
  if (txKeys.size >= localCommittedTx.size && localCommittedTx.size > 0) {
    sdk.sometimes("pg_replica_caught_up_after_writes", true);
  }
}

async function workerLoop(workerId: number): Promise<void> {
  while (true) {
    const choice = sdk.drawWeighted<string>([
      [25, "transfer_local"],
      [25, "transfer_remote_apply"],
      [10, "transfer_serializable"],
      [10, "rollback"],
      [10, "kv_cas"],
      [5, "config_reload"],
      [10, "audit_primary"],
      [10, "audit_replica"],
    ]);
    try {
      switch (choice) {
        case "transfer_local":
          await opTransfer("local", false);
          break;
        case "transfer_remote_apply":
          await opTransfer("remote_apply", false);
          break;
        case "transfer_serializable":
          await opTransfer("local", true);
          break;
        case "rollback":
          await opRollbackProbe();
          break;
        case "kv_cas":
          await opKvCas();
          break;
        case "config_reload":
          await opConfigReload();
          break;
        case "audit_primary":
          await opAuditPrimary();
          break;
        case "audit_replica":
          await opAuditReplica();
          break;
      }
    } catch (err) {
      sdk.always("pg_worker_no_uncaught_error", false, {
        workerId,
        choice,
        error: err instanceof Error ? err.message : String(err),
      });
    }
    await sleep(sdk.drawInt(15, 60));
  }
}

async function main(): Promise<void> {
  await setupCluster();
  sdk.setupComplete();
  await sdk.flush();
  await Promise.all(Array.from({ length: WORKER_COUNT }, (_, i) => workerLoop(i)));
}

main().catch((err) => {
  console.error("[pg-driver] fatal:", err);
  process.exit(1);
});
