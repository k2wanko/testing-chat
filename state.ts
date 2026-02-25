import { DurableObject } from "cloudflare:workers";
import type { Lock, StateAdapter } from "chat";

export class ChatStateObject extends DurableObject<Env> {
	constructor(ctx: DurableObjectState, env: Env) {
		super(ctx, env);

		this.ctx.blockConcurrencyWhile(async () => {
			this.ctx.storage.sql.exec(`
        CREATE TABLE IF NOT EXISTS kv_store (
          key TEXT PRIMARY KEY,
          value TEXT NOT NULL,
          expires_at INTEGER
        )
      `);
			this.ctx.storage.sql.exec(`
        CREATE TABLE IF NOT EXISTS subscriptions (
          thread_id TEXT PRIMARY KEY
        )
      `);
			this.ctx.storage.sql.exec(`
        CREATE TABLE IF NOT EXISTS locks (
          thread_id TEXT PRIMARY KEY,
          token TEXT NOT NULL,
          expires_at INTEGER NOT NULL
        )
      `);

			const alarm = await this.ctx.storage.getAlarm();
			if (alarm === null) {
				const tomorrow = Date.now() + 24 * 60 * 60 * 1000;
				await this.ctx.storage.setAlarm(tomorrow);
			}
		});
	}

	override async alarm(): Promise<void> {
		const now = Date.now();
		this.ctx.storage.sql.exec(
			`DELETE FROM kv_store WHERE expires_at IS NOT NULL AND expires_at <= ?`,
			now,
		);
		this.ctx.storage.sql.exec(`DELETE FROM locks WHERE expires_at <= ?`, now);

		const tomorrow = Date.now() + 24 * 60 * 60 * 1000;
		await this.ctx.storage.setAlarm(tomorrow);
	}

	async stateConnect(): Promise<void> {
		// No-op for DO-backed state
	}

	async stateDisconnect(): Promise<void> {
		// No-op for DO-backed state
	}

	async subscribe(threadId: string): Promise<void> {
		this.ctx.storage.sql.exec(
			`INSERT OR IGNORE INTO subscriptions (thread_id) VALUES (?)`,
			threadId,
		);
	}

	async unsubscribe(threadId: string): Promise<void> {
		this.ctx.storage.sql.exec(
			`DELETE FROM subscriptions WHERE thread_id = ?`,
			threadId,
		);
	}

	async isSubscribed(threadId: string): Promise<boolean> {
		const rows = this.ctx.storage.sql
			.exec(`SELECT thread_id FROM subscriptions WHERE thread_id = ?`, threadId)
			.toArray();
		return rows.length > 0;
	}

	async acquireLock(threadId: string, ttlMs: number): Promise<Lock | null> {
		const now = Date.now();

		// Clean up expired lock if any
		this.ctx.storage.sql.exec(
			`DELETE FROM locks WHERE thread_id = ? AND expires_at <= ?`,
			threadId,
			now,
		);

		const token = crypto.randomUUID();
		const expiresAt = now + ttlMs;

		const result = this.ctx.storage.sql.exec(
			`INSERT OR IGNORE INTO locks (thread_id, token, expires_at) VALUES (?, ?, ?)`,
			threadId,
			token,
			expiresAt,
		);

		if (result.rowsWritten === 0) {
			return null;
		}

		return { threadId, token, expiresAt };
	}

	async releaseLock(lock: Lock): Promise<void> {
		this.ctx.storage.sql.exec(
			`DELETE FROM locks WHERE thread_id = ? AND token = ?`,
			lock.threadId,
			lock.token,
		);
	}

	async extendLock(lock: Lock, ttlMs: number): Promise<boolean> {
		const now = Date.now();
		const newExpiresAt = now + ttlMs;

		const result = this.ctx.storage.sql.exec(
			`UPDATE locks SET expires_at = ? WHERE thread_id = ? AND token = ? AND expires_at > ?`,
			newExpiresAt,
			lock.threadId,
			lock.token,
			now,
		);

		return result.rowsWritten > 0;
	}

	async kvGet(key: string): Promise<unknown> {
		const now = Date.now();
		const rows = this.ctx.storage.sql
			.exec(
				`SELECT value FROM kv_store WHERE key = ? AND (expires_at IS NULL OR expires_at > ?)`,
				key,
				now,
			)
			.toArray();

		if (rows.length === 0) return null;

		const row = rows[0];
		if (!row) return null;

		return JSON.parse(row.value as string);
	}

	async kvSet(key: string, value: unknown, ttlMs?: number): Promise<void> {
		const expiresAt = ttlMs != null ? Date.now() + ttlMs : null;
		this.ctx.storage.sql.exec(
			`INSERT OR REPLACE INTO kv_store (key, value, expires_at) VALUES (?, ?, ?)`,
			key,
			JSON.stringify(value),
			expiresAt,
		);
	}

	async kvDelete(key: string): Promise<void> {
		this.ctx.storage.sql.exec(`DELETE FROM kv_store WHERE key = ?`, key);
	}
}

export function createDurableObjectState(
	namespace: DurableObjectNamespace<ChatStateObject>,
	name: string,
): StateAdapter {
	const id = namespace.idFromName(name);
	const stub = namespace.get(id);

	return {
		async connect(): Promise<void> {
			await stub.stateConnect();
		},

		async disconnect(): Promise<void> {
			await stub.stateDisconnect();
		},

		async subscribe(threadId: string): Promise<void> {
			await stub.subscribe(threadId);
		},

		async unsubscribe(threadId: string): Promise<void> {
			await stub.unsubscribe(threadId);
		},

		async isSubscribed(threadId: string): Promise<boolean> {
			return await stub.isSubscribed(threadId);
		},

		async acquireLock(threadId: string, ttlMs: number): Promise<Lock | null> {
			return await stub.acquireLock(threadId, ttlMs);
		},

		async releaseLock(lock: Lock): Promise<void> {
			await stub.releaseLock(lock);
		},

		async extendLock(lock: Lock, ttlMs: number): Promise<boolean> {
			return await stub.extendLock(lock, ttlMs);
		},

		async get<T = unknown>(key: string): Promise<T | null> {
			return (await stub.kvGet(key)) as T | null;
		},

		async set<T = unknown>(
			key: string,
			value: T,
			ttlMs?: number,
		): Promise<void> {
			await stub.kvSet(key, value as unknown, ttlMs);
		},

		async delete(key: string): Promise<void> {
			await stub.kvDelete(key);
		},
	};
}
