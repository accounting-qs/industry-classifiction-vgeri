/**
 * API keys for outside agents (the read-only /api/v1 API and its MCP
 * endpoint). Separate from the team password: a bot gets a key, never the
 * password, and a key only opens /api/v1.
 *
 * There can be several keys, one per bot or app, each with a name, so one
 * can be removed without cutting off the others. They are made in the
 * Connectors tab. Only each key's SHA-256 is stored (as a JSON list in
 * app_settings), so a key is shown once, when it is made. An AGENT_API_KEY
 * env var also works and shows up as one more, read-only, key.
 *
 * The first version kept one key in AGENT_API_KEY_SHA256 / _HINT. That key
 * is moved into the list as "Grok bot" the first time the list is read, so
 * it keeps working.
 *
 * Callers send a key as `Authorization: Bearer <key>` or `X-API-Key: <key>`.
 */

import crypto from 'crypto';
import type { RequestHandler } from 'express';
import type { SupabaseClient } from '@supabase/supabase-js';
import { getSetting, setSetting } from './appSettings';

const KEYS_SETTING = 'AGENT_API_KEYS';
const LEGACY_HASH_SETTING = 'AGENT_API_KEY_SHA256';
const LEGACY_HINT_SETTING = 'AGENT_API_KEY_HINT';
const LEGACY_KEY_NAME = 'Grok bot';
const KEY_PREFIX = 'qsk_';
const MAX_NAME_LENGTH = 60;
const MAX_KEYS = 50;

// Wrong keys allowed per IP per window, to slow down guessing.
const MAX_FAILURES = 20;
const FAILURE_WINDOW_MS = 15 * 60 * 1000;

interface StoredKey {
    id: string;
    name: string;
    sha256: string;
    hint: string;
    created_at: string | null;
}

export interface AgentKeyInfo {
    id: string;
    name: string;
    hint: string;
    created_at: string | null;
    source: 'app_settings' | 'env';
}

export class AgentKeyError extends Error {
    constructor(public status: number, message: string) { super(message); }
}

const sha256Hex = (s: string) => crypto.createHash('sha256').update(s).digest('hex');

function safeEqualHex(a: string, b: string): boolean {
    const ab = Buffer.from(a, 'hex');
    const bb = Buffer.from(b, 'hex');
    return ab.length === bb.length && ab.length > 0 && crypto.timingSafeEqual(ab, bb);
}

function hintFor(key: string): string {
    return `${key.slice(0, KEY_PREFIX.length + 4)}…${key.slice(-4)}`;
}

function cleanName(name: unknown): string {
    const n = typeof name === 'string' ? name.replace(/\s+/g, ' ').trim() : '';
    if (!n) throw new AgentKeyError(400, 'Give the key a name, e.g. the bot or app it is for.');
    if (n.length > MAX_NAME_LENGTH) throw new AgentKeyError(400, `Name is too long (max ${MAX_NAME_LENGTH} characters).`);
    return n;
}

function readPresentedKey(authorization: string | undefined, apiKeyHeader: string | undefined): string | null {
    const m = (authorization ?? '').match(/^Bearer\s+(\S+)\s*$/i);
    if (m) return m[1];
    const k = (apiKeyHeader ?? '').trim();
    return k || null;
}

function parseKeys(raw: string | null): StoredKey[] {
    if (!raw) return [];
    try {
        const v = JSON.parse(raw);
        return Array.isArray(v)
            ? v.filter(k => k && typeof k.id === 'string' && typeof k.sha256 === 'string')
            : [];
    } catch {
        console.error(`[agent-api] ${KEYS_SETTING} is not valid JSON; treating it as empty`);
        return [];
    }
}

export function createAgentKeyStore(supabase: SupabaseClient) {
    const envKey = (process.env.AGENT_API_KEY || '').trim();
    const envHash = envKey ? sha256Hex(envKey) : null;

    // Changes to the list run one after another, so two at once can't
    // drop each other's key.
    let queue: Promise<unknown> = Promise.resolve();
    const serial = <T>(fn: () => Promise<T>): Promise<T> => {
        const run = queue.then(fn, fn);
        queue = run.catch(() => undefined);
        return run;
    };

    const save = (keys: StoredKey[]) => setSetting(supabase, KEYS_SETTING, keys.length ? JSON.stringify(keys) : null);

    // Reads the list, first moving the old single key into it if needed.
    async function load(): Promise<StoredKey[]> {
        const [raw, legacyHash] = await Promise.all([
            getSetting(supabase, KEYS_SETTING),
            getSetting(supabase, LEGACY_HASH_SETTING),
        ]);
        const keys = parseKeys(raw);
        if (!legacyHash) return keys;
        return serial(async () => {
            const current = parseKeys(await getSetting(supabase, KEYS_SETTING));
            if (!current.some(k => k.sha256 === legacyHash)) {
                const hint = await getSetting(supabase, LEGACY_HINT_SETTING);
                current.unshift({
                    id: crypto.randomUUID(),
                    name: LEGACY_KEY_NAME,
                    sha256: legacyHash,
                    hint: hint || 'qsk_…',
                    created_at: null,
                });
                await save(current);
                console.log(`[agent-api] moved the single agent key into the key list as "${LEGACY_KEY_NAME}"`);
            }
            await setSetting(supabase, LEGACY_HASH_SETTING, null);
            await setSetting(supabase, LEGACY_HINT_SETTING, null);
            return current;
        });
    }

    async function list(): Promise<AgentKeyInfo[]> {
        const keys = await load();
        const out: AgentKeyInfo[] = keys.map(k => ({
            id: k.id, name: k.name, hint: k.hint, created_at: k.created_at, source: 'app_settings',
        }));
        if (envKey) {
            out.push({ id: 'env', name: 'AGENT_API_KEY env var', hint: hintFor(envKey), created_at: null, source: 'env' });
        }
        return out;
    }

    // Makes a new key. The plain key is returned only here; the database
    // keeps its hash.
    async function create(name: unknown): Promise<{ key: string; info: AgentKeyInfo }> {
        const n = cleanName(name);
        await load();
        return serial(async () => {
            const keys = parseKeys(await getSetting(supabase, KEYS_SETTING));
            if (keys.length >= MAX_KEYS) throw new AgentKeyError(400, `There are already ${MAX_KEYS} keys. Remove one first.`);
            const key = KEY_PREFIX + crypto.randomBytes(32).toString('base64url');
            const stored: StoredKey = {
                id: crypto.randomUUID(),
                name: n,
                sha256: sha256Hex(key),
                hint: hintFor(key),
                created_at: new Date().toISOString(),
            };
            await save([...keys, stored]);
            return {
                key,
                info: { id: stored.id, name: stored.name, hint: stored.hint, created_at: stored.created_at, source: 'app_settings' },
            };
        });
    }

    async function rename(id: string, name: unknown): Promise<void> {
        const n = cleanName(name);
        await load();
        await serial(async () => {
            const keys = parseKeys(await getSetting(supabase, KEYS_SETTING));
            const k = keys.find(x => x.id === id);
            if (!k) throw new AgentKeyError(404, 'No key with that id.');
            k.name = n;
            await save(keys);
        });
    }

    async function remove(id: string): Promise<void> {
        await load();
        await serial(async () => {
            const keys = parseKeys(await getSetting(supabase, KEYS_SETTING));
            const rest = keys.filter(x => x.id !== id);
            if (rest.length === keys.length) throw new AgentKeyError(404, 'No key with that id.');
            await save(rest);
        });
    }

    // The name of the key that matches, or null.
    async function match(presented: string): Promise<string | null> {
        const given = sha256Hex(presented);
        const keys = await load();
        let found: string | null = null;
        // Compare against every key so timing doesn't say which one matched.
        for (const k of keys) if (safeEqualHex(given, k.sha256) && !found) found = k.name;
        const okEnv = !!envHash && safeEqualHex(given, envHash);
        return found ?? (okEnv ? 'AGENT_API_KEY env var' : null);
    }

    const failures = new Map<string, { count: number; resetAt: number }>();

    const requireAgentKey: RequestHandler = async (req, res, next) => {
        const ip = req.ip || 'unknown';
        const now = Date.now();
        const record = failures.get(ip);
        if (record && record.resetAt > now && record.count >= MAX_FAILURES) {
            return res.status(429).json({ error: 'Too many requests with a wrong API key. Try again in 15 minutes.' });
        }
        const presented = readPresentedKey(req.get('authorization'), req.get('x-api-key'));
        let keyName: string | null = null;
        try {
            keyName = presented ? await match(presented) : null;
        } catch (err: any) {
            console.error('[agent-api] key check failed:', err?.message || err);
            return res.status(503).json({ error: 'API key check unavailable' });
        }
        if (!keyName) {
            if (failures.size > 1000) {
                for (const [k, v] of failures) if (v.resetAt <= now) failures.delete(k);
            }
            const current = record && record.resetAt > now ? record : { count: 0, resetAt: now + FAILURE_WINDOW_MS };
            current.count++;
            failures.set(ip, current);
            res.set('WWW-Authenticate', 'Bearer');
            return res.status(401).json({
                error: presented
                    ? 'Invalid API key'
                    : 'Missing API key. Send it as "Authorization: Bearer <key>" or "X-API-Key: <key>".',
            });
        }
        failures.delete(ip);
        res.locals.agentKeyName = keyName;
        next();
    };

    return { list, create, rename, remove, requireAgentKey };
}
