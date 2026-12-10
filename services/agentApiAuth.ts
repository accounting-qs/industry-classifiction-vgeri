/**
 * API key for outside agents (the read-only /api/v1 API and its MCP
 * endpoint). Separate from the team password: a bot gets this key, never
 * the password, and the key only opens /api/v1.
 *
 * The key is made in the Connectors tab. Only its SHA-256 is stored (in
 * app_settings), so it is shown once, when it is created. Creating a new
 * one replaces the old one at once; removing it turns the API off. An
 * AGENT_API_KEY env var also works, for setups that prefer env config.
 *
 * Callers send it as `Authorization: Bearer <key>` or `X-API-Key: <key>`.
 */

import crypto from 'crypto';
import type { RequestHandler } from 'express';
import type { SupabaseClient } from '@supabase/supabase-js';
import { getSetting, setSetting } from './appSettings';

const HASH_SETTING = 'AGENT_API_KEY_SHA256';
const HINT_SETTING = 'AGENT_API_KEY_HINT';
const KEY_PREFIX = 'qsk_';

// Wrong keys allowed per IP per window, to slow down guessing.
const MAX_FAILURES = 20;
const FAILURE_WINDOW_MS = 15 * 60 * 1000;

const sha256Hex = (s: string) => crypto.createHash('sha256').update(s).digest('hex');

function safeEqualHex(a: string, b: string): boolean {
    const ab = Buffer.from(a, 'hex');
    const bb = Buffer.from(b, 'hex');
    return ab.length === bb.length && ab.length > 0 && crypto.timingSafeEqual(ab, bb);
}

function hintFor(key: string): string {
    return `${key.slice(0, KEY_PREFIX.length + 4)}…${key.slice(-4)}`;
}

function readPresentedKey(authorization: string | undefined, apiKeyHeader: string | undefined): string | null {
    const m = (authorization ?? '').match(/^Bearer\s+(\S+)\s*$/i);
    if (m) return m[1];
    const k = (apiKeyHeader ?? '').trim();
    return k || null;
}

export function createAgentKeyStore(supabase: SupabaseClient) {
    const envKey = (process.env.AGENT_API_KEY || '').trim();
    const envHash = envKey ? sha256Hex(envKey) : null;

    async function status() {
        const [hash, hint] = await Promise.all([
            getSetting(supabase, HASH_SETTING),
            getSetting(supabase, HINT_SETTING),
        ]);
        return {
            configured: !!hash || !!envHash,
            source: hash ? 'app_settings' as const : (envHash ? 'env' as const : 'none' as const),
            hint: hash ? hint : (envKey ? hintFor(envKey) : null),
        };
    }

    // Makes a new key, replacing any stored one. The plain key is returned
    // only here; the database keeps its hash.
    async function rotate() {
        const key = KEY_PREFIX + crypto.randomBytes(32).toString('base64url');
        const hint = hintFor(key);
        await setSetting(supabase, HASH_SETTING, sha256Hex(key));
        await setSetting(supabase, HINT_SETTING, hint);
        return { key, hint };
    }

    async function revoke() {
        await setSetting(supabase, HASH_SETTING, null);
        await setSetting(supabase, HINT_SETTING, null);
    }

    async function isValid(presented: string): Promise<boolean> {
        const given = sha256Hex(presented);
        const stored = await getSetting(supabase, HASH_SETTING);
        // Evaluate both so timing doesn't say which one is set.
        const okStored = !!stored && safeEqualHex(given, stored);
        const okEnv = !!envHash && safeEqualHex(given, envHash);
        return okStored || okEnv;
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
        let ok = false;
        try {
            ok = !!presented && await isValid(presented);
        } catch (err: any) {
            console.error('[agent-api] key check failed:', err?.message || err);
            return res.status(503).json({ error: 'API key check unavailable' });
        }
        if (!ok) {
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
        next();
    };

    return { status, rotate, revoke, requireAgentKey };
}
