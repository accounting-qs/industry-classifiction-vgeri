
import './loadEnv';

import express from 'express';
import compression from 'compression';
import path from 'path';
import fs from 'fs';
import fsp from 'fs/promises';
import crypto from 'crypto';
import zlib from 'zlib';
import { Transform, Readable } from 'node:stream';
import { pipeline as streamPipeline } from 'node:stream/promises';
import { fileURLToPath } from 'url';
import Papa from 'papaparse';
import { type PoolClient } from 'pg';
import pgCopyStreams from 'pg-copy-streams';
import { getPgPool, cancelHeavyStatements, callHeavyRpc, heavyQuery } from './services/pgClient';
import { startMemoryMonitor, memorySnapshot, memoryHistory, writeHeapSnapshotTo, setMemoryContextProvider } from './services/memoryMonitor';
const { to: copyTo, from: copyFrom } = pgCopyStreams;
import { createServiceRoleClient } from './services/supabaseServiceRole';
import { getPaginatedContacts, FILTER_OPERATORS } from './services/contactsQuery';
import { JobProcessor } from './services/jobProcessor';
import { runTaxonomyProposal, applyTaxonomyEdits, runAssignment, recalculateTaxonomyWithLibrary, finalizeTaxonomyAgainstLibrary, runBucketAssignment, BucketingCancelledError, debugTagSingleIndustry, suggestProposalRoutings, loadRunProposals } from './services/bucketingService';
import {
    listLibrary,
    upsertLibraryBucket,
    archiveLibraryBucket,
    deleteLibraryBucket,
    bulkDeleteLibraryBuckets,
    renameLibraryBucket,
    LibraryRenameConflictError,
    saveRunBucketsToLibrary,
    bulkImportLibraryFromText
} from './services/bucketLibraryService';
import { getSetting, setSetting, maskSecret } from './services/appSettings';
import { createPasswordGate, LOGIN_PATH, INTERNAL_API_HEADER, INTERNAL_API_TOKEN } from './services/requireAuth';
import { createAgentKeyStore, AgentKeyError } from './services/agentApiAuth';
import { createAgentApi } from './services/agentApi';
import { createAgentRouter, agentSetupGuideTemplate } from './services/agentRoutes';

const __filename = fileURLToPath(import.meta.url);
const __dirname = path.dirname(__filename);

// Structured Log Type
interface LogEntry {
    id?: string;
    timestamp: string;
    instance_id: string;
    module: string;
    message: string;
    level: 'info' | 'warn' | 'error' | 'phase';
}

const INSTANCE_ID = Math.random().toString(36).substring(2, 7); // e.g. "pp9n9"

const app = express();
const PORT = process.env.PORT || 3001;

// Supabase: service_role only. createServiceRoleClient() refuses to start
// the process without SUPABASE_SERVICE_ROLE_KEY. There is no anon-key
// fallback any more: the anon role has no access to the database.
const supabase = createServiceRoleClient();
console.log('🔍 Server Supabase Config Check:', { url: 'PRESENT', role: 'service_role' });

// Direct Postgres connection pool used exclusively by the CSV export
// streaming path (runCsvExportJob). Everything else goes through
// PostgREST via the supabase client. Lazy-initialized so the server
// still boots in environments that don't set DATABASE_URL — exports
// will fail with a clear error instead of crashing at startup.
//
// MUST be the session-mode pooler (port 5432). The transaction-mode
// pooler (port 6543) closes connections mid-COPY because each query
// gets its own backend; pg-copy-streams needs a sticky session.
// The direct-Postgres pool now lives in services/pgClient.ts so the
// bucketing service can share it — its rollup and per-contact explosion
// are far too slow to survive PostgREST's ~60 s gateway limit at volume
// (39 s and 76 s respectively at 109k contacts). One pool, one place to
// reason about connection count.

// --- Real-time Status Tracking ---
let currentJobLogs: LogEntry[] = []; // Cache for current session
let jobStats = {
    total: 0,
    completed: 0,
    failed: 0,
    isProcessing: false,
    queueingPhase: false,
    queued: 0
};

// Enrich clicks whose background enqueue is still running in this process
// (resolving contacts or filling job_items). Counted from the click until
// backgroundEnqueue settles, including its error handler. Several lists can
// fill at once, so the shared queueing flags belong to all of them.
let activeEnqueues = 0;

// One enqueue is done (queued, nothing to queue, or failed). Clear the
// shared flags only if no other enqueue is still filling; otherwise the
// first list to finish would mark the pipeline idle under the others.
// Call it while this enqueue is still counted in activeEnqueues.
function endQueueingPhase(clearProcessing: boolean) {
    const othersStillQueueing = activeEnqueues > 1;
    jobStats.queueingPhase = othersStillQueueing;
    if (clearProcessing && !othersStillQueueing) jobStats.isProcessing = false;
}

const addServerLog = async (msg: string, module: string = 'Pipeline', level: LogEntry['level'] = 'info') => {
    const entry: LogEntry = {
        timestamp: new Date().toISOString(),
        instance_id: INSTANCE_ID,
        module,
        message: msg,
        level
    };

    console.log(`[${module}] ${msg}`);

    // 1. Internal cache (latest 100) — Fix #7: ring buffer instead of spread+slice
    currentJobLogs.unshift(entry);
    if (currentJobLogs.length > 100) currentJobLogs.length = 100;

    // 2. Persist to Supabase logs table (fire-and-forget)
    supabase.from('pipeline_logs').insert(entry).then(({ error }) => {
        if (error) console.error("Log persistence failure:", error.message);
    });

    // 3. Sync stats singleton for high-level progress tracking
    if (level === 'phase' || msg.includes('✨') || msg.includes('🚀')) {
        persistPipelineState();
    }
};

async function persistPipelineState() {
    try {
        await supabase.from('pipeline_state').upsert({
            id: 1,
            total: jobStats.total,
            completed: jobStats.completed,
            failed: jobStats.failed,
            is_processing: jobStats.isProcessing,
            updated_at: new Date().toISOString()
        });
    } catch (e) {
        console.error("Failed to persist job stats:", e);
    }
}

async function restorePipelineState() {
    try {
        const { data, error } = await supabase.from('pipeline_state').select('*').eq('id', 1).single();
        if (data && !error) {
            jobStats = {
                total: data.total || 0,
                completed: data.completed || 0,
                failed: data.failed || 0,
                isProcessing: data.is_processing || false,
                queueingPhase: false,
                queued: 0
            };
            console.log("🟢 Restored pipeline stats from Supabase");
        }
    } catch (e) {
        console.warn("Could not restore pipeline state");
    }
}

// Render terminates HTTPS at one proxy hop. Trusting it makes req.secure
// (Secure cookie flag) and req.ip (sign-in rate limit) reflect the client.
app.set('trust proxy', 1);

// No cors(): the UI is served from this same origin (and through the
// Vite proxy in dev), so nothing legitimate needs cross-origin access.
app.use(compression());

// Public liveness check (e.g. for Render's health check path).
app.get('/api/health', (_req, res) => {
    res.json({ ok: true });
});

// Read-only API + MCP endpoint for outside agents, behind its own API key
// (made in the Connectors tab), not the team password. Mounted before the
// password gate so a bot never needs the password. See services/agentApi.ts.
const agentKeys = createAgentKeyStore(supabase);
const agentApi = createAgentApi({
    supabase,
    readLiveJobStats: () => readLiveJobStats(),
    kickStatsRefresh: (lists, reason) => kickStatsRefresh(lists, reason),
});
app.use('/api/v1', createAgentRouter(agentApi, agentKeys.requireAgentKey));

// One shared team password (APP_PASSWORD), see services/requireAuth.ts.
// Only the sign-in page, /api/health and /api/v1 (own key) are reachable without it; the
// gate runs before express.static so the built JS is protected too, and
// before express.json so an unauthenticated body is never parsed.
const passwordGate = createPasswordGate(process.env.APP_PASSWORD);
app.get(LOGIN_PATH, passwordGate.loginPage);
app.post(LOGIN_PATH, express.urlencoded({ extended: false, limit: '4kb' }), passwordGate.login);
app.use(passwordGate.requireAuth);

// Serve static files from Vite build
app.use(express.static(path.join(__dirname, 'dist')));

app.use(express.json({ limit: '50mb' }));

/**
 * Background Enrichment Logic (Ported from App.tsx)
 */
/* Legacy runBackgroundEnrichment removed in favor of JobProcessor */

// Live pipeline numbers for /api/status.
//
// Never count job_items by terminal status here. That count is a seq
// scan over every job_item ever written (6.4M rows, 60-120 s under
// load) the moment ANY job is pending/processing — and the old code ran
// it twice per 2.5 s poll per open tab. On 2026-09-28 three empty
// 'pending' jobs left by restart-killed enqueues were enough to turn it
// on: 32 concurrent copies of that query sat on the pooler, and every
// enqueue INSERT died with "Timed out acquiring connection from
// connection pool" — the Enrich button silently did nothing.
//
// Completed/failed now come from the per-job counters the worker keeps
// via increment_job_counters (O(live jobs), no job_items touch). Only
// the open-item counts hit job_items, and they ride the partial index
// idx_job_items_active_status. With no live job nothing is counted.
//
// Single-flight memo: N polling tabs share one DB round-trip. 2 s is
// under the client's 2.5 s poll, so a lone tab still sees every tick.
interface LiveJobStats {
    completed: number;
    failed: number;
    total: number;
    inQueue: number;
    processing: number;
    liveJobs: number;
}
const ACTIVE_PARENT_STATUSES = ['pending', 'processing'];
const LIVE_STATS_MEMO_MS = 2_000;
let liveStatsMemo: { at: number; promise: Promise<LiveJobStats> } | null = null;

function readLiveJobStats(): Promise<LiveJobStats> {
    const now = Date.now();
    if (liveStatsMemo && now - liveStatsMemo.at < LIVE_STATS_MEMO_MS) return liveStatsMemo.promise;

    const promise = (async (): Promise<LiveJobStats> => {
        const { data: jobRows, error: jobsErr } = await supabase
            .from('jobs')
            .select('id, total_items, completed_items, failed_items')
            .in('status', ACTIVE_PARENT_STATUSES);
        if (jobsErr) throw jobsErr;

        const rows = (jobRows || []) as Array<{ total_items: number | null; completed_items: number | null; failed_items: number | null }>;
        if (rows.length === 0) {
            return { completed: 0, failed: 0, total: 0, inQueue: 0, processing: 0, liveJobs: 0 };
        }

        let completed = 0, failed = 0, total = 0;
        for (const r of rows) {
            completed += Number(r.completed_items) || 0;
            failed += Number(r.failed_items) || 0;
            total += Number(r.total_items) || 0;
        }

        const [openRes, procRes] = await Promise.all([
            supabase.from('job_items').select('jobs!inner(status)', { count: 'exact', head: true })
                .in('status', ['pending', 'retrying']).in('jobs.status', ACTIVE_PARENT_STATUSES),
            supabase.from('job_items').select('jobs!inner(status)', { count: 'exact', head: true })
                .eq('status', 'processing').in('jobs.status', ACTIVE_PARENT_STATUSES),
        ]);
        if (openRes.error) throw openRes.error;
        if (procRes.error) throw procRes.error;

        return {
            completed,
            failed,
            total,
            inQueue: openRes.count || 0,
            processing: procRes.count || 0,
            liveJobs: rows.length,
        };
    })();

    liveStatsMemo = { at: now, promise };
    // A failed read must not be served from the memo for the next 2 s.
    promise.catch(() => { if (liveStatsMemo?.promise === promise) liveStatsMemo = null; });
    return promise;
}

app.get('/api/status', async (req, res) => {
    const { timeRange } = req.query;

    let query = supabase
        .from('pipeline_logs')
        .select('*')
        .order('timestamp', { ascending: false });

    // Apply time filter if requested (e.g. '1h', '24h', '7d')
    if (timeRange && timeRange !== 'live') {
        const hoursMatch = (timeRange as string).match(/(\d+)h/);
        const daysMatch = (timeRange as string).match(/(\d+)d/);

        let msToSubtract = 0;
        if (hoursMatch) msToSubtract = parseInt(hoursMatch[1]) * 60 * 60 * 1000;
        else if (daysMatch) msToSubtract = parseInt(daysMatch[1]) * 24 * 60 * 60 * 1000;

        if (msToSubtract > 0) {
            const cutoff = new Date(Date.now() - msToSubtract).toISOString();
            query = query.gte('timestamp', cutoff);
        }
        query = query.limit(1000); // Allow more logs for historical views
    } else {
        query = query.limit(200); // Standard live tail limit
    }

    const { data: dbLogs } = await query;

    // FETCH LIVE JOB STATS FROM DB — see readLiveJobStats() for why this
    // reads per-job counters instead of counting job_items.
    let liveStats = { ...jobStats };
    let live: LiveJobStats | null = null;
    try {
        live = await readLiveJobStats();
    } catch (err: any) {
        // Serve the in-memory numbers rather than 500-ing the poll; the
        // next tick retries.
        console.warn(`[status] live stats read failed: ${err?.message || 'unknown'}`);
    }
    const inQueue = live?.inQueue || 0;

    // If processing, use DB counts; if not, use whatever memory has (which may be stale but matches last known state)
    if (live && (jobStats.isProcessing || inQueue > 0)) {
        liveStats.completed = live.completed;
        liveStats.failed = live.failed;
        // jobs.total_items is the full resolved count from the moment the
        // job row exists, so the denominator is right even mid-enqueue.
        liveStats.total = live.total > 0 ? live.total : live.completed + live.failed + inQueue;

        // Sync memory
        jobStats.completed = liveStats.completed;
        jobStats.failed = liveStats.failed;
        jobStats.total = liveStats.total;

        // Auto-detect if processing actually finished. Scoped to live
        // parents so a lingering 'processing' job_item on a 'completed'
        // parent (legacy orphan) can't keep isProcessing stuck on.
        if (inQueue === 0 && !jobStats.queueingPhase && live.processing === 0) {
            jobStats.isProcessing = false;
            liveStats.isProcessing = false;
            await supabase.from('pipeline_state').update({ is_processing: false, updated_at: new Date().toISOString() }).eq('id', 1).then();
        }
    }

    res.json({
        logs: dbLogs || currentJobLogs,
        stats: {
            ...liveStats,
            queueingPhase: jobStats.queueingPhase || false,
            queued: jobStats.queued || 0,
            inQueue
        }
    });
});

/**
 * Endpoints
 */

app.post('/api/enrich', async (req, res) => {
    const { contactIds, filters, searchQuery } = req.body;

    if (!contactIds && !filters) {
        return res.status(400).json({ error: 'Provide contactIds or filters' });
    }

    // A 'pending' job with no items is an enqueue that a restart killed
    // between the jobs insert and the first job_items insert. It is
    // never processed, never cleaned up, and it is enough to flip every
    // "live jobs" query in the app into its expensive shape. Close any
    // such job before this click adds a new one.
    await JobProcessor.cancelEmptyPendingJobs();

    // One enqueue per list at a time. On 2026-09-29 three clicks 20 s apart
    // started three concurrent resolves of a 302k list; each held a pooler
    // connection for minutes and two of them died. The Import row is
    // disabled while this state exists, so this only fires from a stale
    // tab or a double-click — but it must never start a second run.
    const clickedList = leadListNameFromFilters(filters);
    if (clickedList) {
        const inFlight = enqueueStateFor(clickedList);
        if (inFlight && inFlight.phase !== 'failed') {
            return res.status(409).json({
                error: `"${clickedList}" is already being queued (${inFlight.phase}) — wait for the row to switch to Pause / Cancel.`,
                enqueue: inFlight,
            });
        }
    }

    // Multi-list serial queueing. The processNextChunk SELECT in JobProcessor
    // already orders by job_items.id ASC, so each list's items (inserted as a
    // contiguous bigserial range) fully drain before the next list's items
    // get claimed — FIFO across jobs without code changes there.
    //
    // Behavior:
    //   - If no job is running: start fresh (reset stats, blank log buffer,
    //     queue this list, start the processor).
    //   - If a job IS running: append this list to the existing queue
    //     (additive jobStats.total, keep log buffer, processor already up).
    // Either way we 202 immediately and run the heavy enqueue work in the
    // background, so a 100k-contact resolve+insert doesn't block the response.
    //
    // Self-heal kept: if both in-memory flags say "busy" but the DB shows zero
    // active items AND no enqueue is running in this process, the flags got
    // stuck (crash mid-queueing, etc.) — clear them so the request goes
    // through cleanly.
    //
    // The activeEnqueues check matters: an enqueue has no job_items for its
    // first seconds (resolve + count + first 25k-row batch). On 2026-11-09
    // three Enrich clicks ~10 s apart each landed in that window, so clicks
    // 2 and 3 "cleared stale state" under list 1's live fill and all three
    // ran as fresh starts, overwriting each other's totals.
    let joiningExisting = false;
    let clearedStaleState = false;
    if (activeEnqueues > 0) {
        // Another click's enqueue is still resolving/filling — join it.
        joiningExisting = true;
    } else if (jobStats.isProcessing || jobStats.queueingPhase) {
        const { count } = await supabase
            .from('job_items')
            .select('*', { count: 'exact', head: true })
            .in('status', ['pending', 'processing', 'retrying']);

        if ((count && count > 0) || activeEnqueues > 0) {
            // Real active queue (or a click that started while we counted)
            // — join it serially.
            joiningExisting = true;
        } else {
            // Stale flags — reset and start fresh.
            addServerLog(
                `⚠️ Stale pipeline state cleared (isProcessing=${jobStats.isProcessing}, queueingPhase=${jobStats.queueingPhase}); no active job_items.`,
                'Pipeline',
                'warn'
            );
            jobStats.isProcessing = false;
            jobStats.queueingPhase = false;
            jobStats.queued = 0;
            clearedStaleState = true;
        }
    }

    // Count this enqueue before the next await, so a click that arrives
    // while we persist sees it in flight and joins instead of resetting.
    // Released in the .finally below, after the error handler has run.
    activeEnqueues++;
    if (clearedStaleState) await persistPipelineState();

    if (joiningExisting) {
        // Mark queueing phase but DON'T reset totals — backgroundEnqueue will
        // add this list's count to whatever's already running.
        jobStats.queueingPhase = true;
        res.status(202).json({
            message: 'Enrichment queued — will start after current list finishes (FIFO serial)',
            joined_existing_queue: true
        });
    } else {
        // Fresh start: reset stats + log buffer.
        jobStats = { total: 0, completed: 0, failed: 0, isProcessing: true, queueingPhase: true, queued: 0 };
        currentJobLogs = [];
        res.status(202).json({ message: 'Enrichment queueing started in background' });
    }

    backgroundEnqueue(contactIds, filters, searchQuery, joiningExisting).catch(err => {
        console.error('Background enqueue fatal error:', err);
        addServerLog(`❌ Fatal enqueue error: ${err.message}`, 'Pipeline', 'error');
        setEnqueueState(leadListNameFromFilters(filters), { phase: 'failed', error: err.message });
        // Only clear flags if no other queueing/processing remains. The
        // background processor's poll loop will clear them naturally when
        // the queue drains, so just leave them alone here on a single-list
        // failure inside a multi-list queue.
        endQueueingPhase(!joiningExisting);
    }).finally(() => {
        activeEnqueues--;
    });
});

// Per-list enqueue progress, so the Import History row can show what the
// click is doing. POST /api/enrich answers 202 before a single contact
// is resolved; until now the only trace of a failed enqueue was a line
// in the Pipeline log, and the row just kept offering "Enrich" as if the
// click never happened. Keyed by lead_list_name; only single-list
// enqueues (the Import row button) are tracked — raw-contactIds and
// multi-list enqueues have no row to report to.
//
// Lifecycle: resolving → queueing (queued/total advance per chunk) →
// cleared on success (the row then shows the queue badge from
// get_list_enrichment_queue_state) or 'failed' with the error, which
// the row shows for ENQUEUE_FAILED_TTL_MS or until the next click.
interface EnqueueState {
    phase: 'resolving' | 'queueing' | 'failed';
    queued: number;
    total: number;
    error?: string;
    updatedAt: number;
}
const ENQUEUE_FAILED_TTL_MS = 10 * 60_000;
const enqueueByList = new Map<string, EnqueueState>();

function leadListNameFromFilters(filters: any): string | null {
    const leadListFilter = (Array.isArray(filters) ? filters : []).find((f: any) => f.column === 'lead_list_name' && f.operator === 'in');
    return leadListFilter && Array.isArray(leadListFilter.value) && leadListFilter.value.length === 1
        ? String(leadListFilter.value[0])
        : null;
}

function setEnqueueState(listName: string | null, patch: Partial<Omit<EnqueueState, 'updatedAt'>>) {
    if (!listName) return;
    const prev = enqueueByList.get(listName) || { phase: 'resolving' as const, queued: 0, total: 0 };
    enqueueByList.set(listName, { ...prev, ...patch, updatedAt: Date.now() });
}

function clearEnqueueState(listName: string | null) {
    if (listName) enqueueByList.delete(listName);
}

function enqueueStateFor(listName: string): Omit<EnqueueState, 'updatedAt'> | null {
    const st = enqueueByList.get(listName);
    if (!st) return null;
    if (st.phase === 'failed' && Date.now() - st.updatedAt > ENQUEUE_FAILED_TTL_MS) {
        enqueueByList.delete(listName);
        return null;
    }
    return { phase: st.phase, queued: st.queued, total: st.total, error: st.error };
}

// ---- Direct-Postgres enqueue (Import-row Enrich / Resume / Re-enrich) ----
//
// The REST enqueue resolves every contact_id into a JSON array through
// PostgREST (24 MB for a 634k list), then issues one 2,000-row insert per
// chunk: 300+ round trips, each racing the pooler's 10 s acquisition
// timeout and the 8 s / 120 s statement ceilings, and the whole run is
// lost if any one of them gives up. On 2026-09-29 a 302k list died twice
// that way, at 6% and 5%. Here the list is queued with a handful of
// set-based INSERT … SELECT statements over the direct connection: no
// gateway, our own statement_timeout, no id array in Node. Measured on
// prod: ~1 ms/row, so 300k queues in ~5 min and 634k in ~10.
//
// Only the shape the Import row sends qualifies — one lead_list_name,
// optionally status=['new'] (Resume), no search, no explicit ids. Every
// other caller (Contacts page filters, raw ids) keeps the generic path.
type DirectEnqueueMode = 'resume' | 'reenrich';

function directEnqueueMode(rawContactIds: string[] | undefined, filters: any, searchQuery: string | undefined): DirectEnqueueMode | null {
    if (rawContactIds || !Array.isArray(filters) || filters.length === 0) return null;
    if (searchQuery && searchQuery.trim()) return null;
    let listFilters = 0;
    let mode: DirectEnqueueMode = 'reenrich';
    for (const f of filters) {
        if (f?.column === 'lead_list_name' && f.operator === 'in' && Array.isArray(f.value) && f.value.length === 1) {
            listFilters++;
            continue;
        }
        if (f?.column === 'status' && f.operator === 'in' && Array.isArray(f.value) && f.value.length === 1 && f.value[0] === 'new') {
            mode = 'resume';
            continue;
        }
        return null;
    }
    return listFilters === 1 ? mode : null;
}

const DIRECT_ENQUEUE_BATCH = 25_000;
const DIRECT_ENQUEUE_OPTS = {
    statementTimeoutMs: 10 * 60 * 1000,
    lockTimeoutMs: 30_000,
    retries: 3,
    ownerKey: 'enrich-enqueue',
};

// One list fill at a time, process-wide. Each fill holds a connection from
// the shared pg pool (max 6, also used by bucketing and CSV COPY) for every
// statement. On 2026-12-15 ~10 Enrich clicks within 30 s started ~10 fills
// at once; the last three waited past the pool's 10 s connect timeout and
// failed with "timeout exceeded when trying to connect". The worker drains
// lists FIFO anyway, so filling them one after another costs nothing: a
// waiting list shows "Resolving contacts…" until its turn.
let directEnqueueChain: Promise<unknown> = Promise.resolve();
function runDirectEnqueueSerially<T>(fn: () => Promise<T>): Promise<T> {
    const run = directEnqueueChain.then(fn, fn);
    directEnqueueChain = run.catch(() => undefined);
    return run;
}

async function enqueueListDirect(listName: string, mode: DirectEnqueueMode, joiningExisting: boolean): Promise<void> {
    const ZERO_UUID = '00000000-0000-0000-0000-000000000000';

    // Progress denominator: every contact in the list. Resume mode skips
    // contacts that already have an enrichment row, so total_items is
    // corrected to the real inserted count at the end.
    const { rows: cntRows } = await heavyQuery<{ n: string }>(
        `SELECT count(*)::text AS n FROM contacts WHERE lead_list_name = $1`,
        [listName], DIRECT_ENQUEUE_OPTS);
    const listSize = Number(cntRows[0]?.n) || 0;
    if (listSize === 0) {
        addServerLog(`⚠️ No contacts found for list "${listName}".`, 'Pipeline', 'warn');
        setEnqueueState(listName, { phase: 'failed', error: 'No contacts found for this list.' });
        endQueueingPhase(!joiningExisting);
        await persistPipelineState();
        return;
    }
    addServerLog(`📊 Total contacts to enrich: up to ${listSize.toLocaleString()} (${mode === 'resume' ? 'contacts without an enrichment row' : 'every contact in the list'})`, 'Pipeline', 'phase');

    // The job row stays 'pending' while it fills. The FIFO walker only
    // claims 'processing' jobs, and the orphan-rescue path only promotes a
    // pending job once it has items — by then the fill is far ahead of the
    // worker (~1,000 rows/s in vs ~5/s out), so the job cannot drain to a
    // premature 'completed' underneath us. If this process dies mid-fill,
    // the rescue promotes what landed, the worker drains it, and the rest
    // of the list is still 'new' for the next Resume click.
    const { rows: jobRows } = await heavyQuery<{ id: string }>(
        `INSERT INTO jobs (status, total_items, started_at, lead_list_name)
         VALUES ('pending', $1, now(), $2) RETURNING id`,
        [listSize, listName], DIRECT_ENQUEUE_OPTS);
    const jobId = jobRows[0].id;
    addServerLog(`🆔 Job created (pending): ${jobId} (up to ${listSize.toLocaleString()} items)`, 'Pipeline', 'info');
    if (joiningExisting) {
        jobStats.total = (jobStats.total || 0) + listSize;
        addServerLog(`📥 Appending "${listName}" to the active queue (will start after the current list completes).`, 'Pipeline', 'phase');
    } else {
        // Additive even on a fresh start (the click zeroed jobStats): a list
        // that joined while this one was still counting its contacts has
        // already added its share.
        jobStats.total = (jobStats.total || 0) + listSize;
    }
    setEnqueueState(listName, { phase: 'queueing', queued: 0, total: listSize });
    addServerLog(`📦 Starting queue insertion for "${listName}" — direct Postgres, ${DIRECT_ENQUEUE_BATCH.toLocaleString()} rows per statement...`, 'Pipeline', 'phase');

    let cursor = ZERO_UUID;
    let inserted = 0;
    while (true) {
        // Cancel mid-fill (Import row → Cancel) flips the job to 'cancelled'
        // and deletes its open items; stop, and drop anything that landed
        // after that delete. A job the orphan-rescue path already promoted
        // to 'processing' is fine — keep filling it.
        const { rows: st } = await heavyQuery<{ status: string }>(
            `SELECT status FROM jobs WHERE id = $1`, [jobId], DIRECT_ENQUEUE_OPTS);
        const jobStatus = st[0]?.status;
        if (jobStatus !== 'pending' && jobStatus !== 'processing') {
            addServerLog(`🚫 Job ${jobId} is '${jobStatus ?? 'gone'}' — stopping queue insertion for "${listName}" at ${inserted.toLocaleString()} rows.`, 'Pipeline', 'warn');
            if (jobStatus === 'cancelled') {
                await heavyQuery(
                    `DELETE FROM job_items WHERE job_id = $1 AND status IN ('pending','retrying','processing')`,
                    [jobId], DIRECT_ENQUEUE_OPTS);
            }
            clearEnqueueState(listName);
            endQueueingPhase(!joiningExisting);
            await persistPipelineState();
            return;
        }

        // Keyset on contact_id over idx_contacts_list_contactid: each batch
        // is an ordered index-only scan starting after the last row we
        // took. Rows the NOT EXISTS excludes are skipped for good because
        // the cursor only ever moves forward past them. Idempotent — the
        // partial unique index turns a re-run into DO NOTHING — so a
        // transient failure just retries the same batch.
        let rows: Array<{ scanned: string; inserted: string; last_id: string | null }> = [];
        for (let attempt = 1; ; attempt++) {
            try {
                ({ rows } = await heavyQuery<{ scanned: string; inserted: string; last_id: string | null }>(
                    `WITH batch AS (
                         SELECT c.contact_id, c.lead_list_name
                         FROM contacts c
                         WHERE c.lead_list_name = $1
                           AND c.contact_id > $2::uuid
                           AND ($3::boolean OR NOT EXISTS (SELECT 1 FROM enrichments e WHERE e.contact_id = c.contact_id))
                         ORDER BY c.contact_id
                         LIMIT $4
                     ), ins AS (
                         INSERT INTO job_items (job_id, contact_id, status, attempt_count, lead_list_name)
                         SELECT $5::uuid, b.contact_id, 'pending', 0, b.lead_list_name
                         FROM batch b
                         ON CONFLICT (contact_id) WHERE status IN ('pending','retrying','processing') DO NOTHING
                         RETURNING 1
                     )
                     SELECT (SELECT count(*) FROM batch)::text AS scanned,
                            (SELECT count(*) FROM ins)::text AS inserted,
                            (SELECT contact_id FROM batch ORDER BY contact_id DESC LIMIT 1)::text AS last_id`,
                    [listName, cursor, mode === 'reenrich', DIRECT_ENQUEUE_BATCH, jobId], DIRECT_ENQUEUE_OPTS));
                break;
            } catch (err: any) {
                if (attempt >= 3 || !isTransientImportError(err)) throw err;
                addServerLog(`↻ Queue insertion transient (${err.message}); retry ${attempt}/2 in ${5 * attempt}s`, 'Pipeline', 'warn');
                await new Promise(r => setTimeout(r, 5000 * attempt));
            }
        }

        const got = Number(rows[0]?.scanned) || 0;
        const ins = Number(rows[0]?.inserted) || 0;
        if (got === 0) break;
        inserted += ins;
        cursor = rows[0].last_id as string;
        jobStats.queued = (jobStats.queued || 0) + ins;
        setEnqueueState(listName, { queued: inserted });
        addServerLog(`📥 Queued ${inserted.toLocaleString()} / up to ${listSize.toLocaleString()}`, 'Sync');
        if (got < DIRECT_ENQUEUE_BATCH) break;
    }

    if (inserted === 0) {
        await heavyQuery(
            `DELETE FROM jobs WHERE id = $1 AND status = 'pending'
               AND NOT EXISTS (SELECT 1 FROM job_items WHERE job_id = $1)`,
            [jobId], DIRECT_ENQUEUE_OPTS);
        const why = mode === 'resume'
            ? 'No contacts to queue — every contact in this list already has an enrichment row (or is queued in another run).'
            : 'No contacts to queue — every contact in this list is already queued in another run.';
        addServerLog(`⚠️ ${why}`, 'Pipeline', 'warn');
        setEnqueueState(listName, { phase: 'failed', error: why });
        // Take back only this list's share: other lists may be filling too.
        jobStats.total = Math.max(0, (jobStats.total || 0) - listSize);
        endQueueingPhase(!joiningExisting);
        await persistPipelineState();
        return;
    }

    // Every item is in: record the real total and hand the job to the
    // FIFO walker. If the orphan-rescue path promoted it already, leave
    // the status alone and only fix the total.
    await heavyQuery(
        `UPDATE jobs
            SET total_items = $2,
                status = CASE WHEN status = 'pending' THEN 'processing' ELSE status END
          WHERE id = $1 AND status IN ('pending','processing')`,
        [jobId, inserted], DIRECT_ENQUEUE_OPTS);

    jobStats.total = Math.max(0, (jobStats.total || 0) - listSize + inserted);
    endQueueingPhase(false);
    await persistPipelineState();
    if (joiningExisting) {
        addServerLog(`✅ ${inserted.toLocaleString()} records queued behind the active list (FIFO). They'll start as soon as the in-flight list completes.`, 'Pipeline', 'phase');
    } else {
        addServerLog(`✅ All ${inserted.toLocaleString()} records queued. Starting enrichment...`, 'Pipeline', 'phase');
        addServerLog(`📊 Pipeline summary: ${inserted.toLocaleString()} submitted → ${inserted.toLocaleString()} queued → 0 completed, 0 failed`, 'Pipeline', 'info');
    }
    JobProcessor.start();
    // Items are in the DB, so the row now reports its state through
    // get_list_enrichment_queue_state (queued/running badge).
    clearEnqueueState(listName);
}

/**
 * Background enqueue: resolves contact IDs from filters, creates job + job_items.
 * Runs AFTER the HTTP response is sent, so there's no timeout risk.
 * Uses the server's service-role supabase client for ID resolution.
 */
async function backgroundEnqueue(
    rawContactIds: string[] | undefined,
    filters: any | undefined,
    searchQuery: string | undefined,
    joiningExisting: boolean = false
) {
    let contactIds = rawContactIds;

    // Denormalize the list name onto the job row so the per-list run
    // controls (pause/continue/cancel) can target this job directly.
    // Every enqueue is single-list (the list-modal button sends exactly one
    // lead_list_name via the `in` filter); a multi-list or raw-contactIds
    // enqueue leaves this null and simply opts out of per-list controls
    // and of the row-level enqueue progress.
    const jobLeadListName: string | null = leadListNameFromFilters(filters);
    setEnqueueState(jobLeadListName, { phase: 'resolving', queued: 0, total: 0, error: undefined });

    // Fast path for the Import-row button: queue the whole list with a few
    // set-based statements over the direct Postgres connection. See
    // enqueueListDirect for why the REST path below cannot be made
    // reliable at 300k–600k contacts.
    const directMode = directEnqueueMode(rawContactIds, filters, searchQuery);
    if (directMode && jobLeadListName) {
        if (!process.env.DATABASE_URL) {
            addServerLog(`⚠️ DATABASE_URL is not set — queueing "${jobLeadListName}" through PostgREST instead (slow and fragile at volume).`, 'Pipeline', 'warn');
        } else {
            try {
                await runDirectEnqueueSerially(() => enqueueListDirect(jobLeadListName, directMode, joiningExisting));
            } catch (err: any) {
                console.error('Direct enqueue error:', err);
                addServerLog(`❌ Fatal enqueue error: ${err.message}`, 'Pipeline', 'error');
                setEnqueueState(jobLeadListName, { phase: 'failed', error: err.message });
                endQueueingPhase(!joiningExisting);
                await persistPipelineState();
            }
            return;
        }
    }

    // Step 1: Resolve IDs from filters if needed
    if (filters && !contactIds) {
        addServerLog(`🔍 Resolving contacts from filters...`, 'Pipeline', 'phase');
        try {
            contactIds = await resolveFilteredContactIds(filters, searchQuery);
        } catch (e: any) {
            addServerLog(`❌ Failed to resolve filters: ${e.message}`, 'Pipeline', 'error');
            setEnqueueState(jobLeadListName, { phase: 'failed', error: `Could not resolve the list's contacts: ${e.message}` });
            endQueueingPhase(!joiningExisting);
            return;
        }
    }

    // Never hand job_items a duplicate contact_id: the partial unique
    // index job_items_open_contact_uniq rejects the whole 2,000-row chunk
    // and the enqueue rolls back. Callers can pass raw ids, and the
    // paginated resolver could historically return overlaps.
    if (contactIds && contactIds.length > 0) {
        const before = contactIds.length;
        contactIds = [...new Set(contactIds)];
        if (contactIds.length < before) {
            addServerLog(`⚠️ Dropped ${(before - contactIds.length).toLocaleString()} duplicate contact id(s) before queueing.`, 'Pipeline', 'warn');
        }
    }

    if (!contactIds || contactIds.length === 0) {
        addServerLog(`⚠️ No contacts found matching filters.`, 'Pipeline', 'warn');
        setEnqueueState(jobLeadListName, { phase: 'failed', error: 'No contacts to queue — every contact in this list already has an enrichment row.' });
        endQueueingPhase(!joiningExisting);
        return;
    }

    const totalToEnrich = contactIds.length;
    if (joiningExisting) {
        // Additive: don't trash list 1's in-flight totals while appending
        // list 2. The DB-backed /api/import-lists/stats endpoint shows the
        // authoritative per-list progress; jobStats.total is just the
        // aggregate hint for the Pipeline Monitor's combined progress bar.
        jobStats.total = (jobStats.total || 0) + totalToEnrich;
        addServerLog(`📥 Appending ${totalToEnrich.toLocaleString()} contacts to the active queue (will start after the current list completes).`, 'Pipeline', 'phase');
    } else {
        // Additive for the same reason as enqueueListDirect.
        jobStats.total = (jobStats.total || 0) + totalToEnrich;
        addServerLog(`📊 Total contacts to enrich: ${totalToEnrich.toLocaleString()}`, 'Pipeline', 'phase');
    }
    addServerLog(`📦 Starting queue insertion for ${totalToEnrich.toLocaleString()} records...`, 'Pipeline', 'phase');
    setEnqueueState(jobLeadListName, { phase: 'queueing', queued: 0, total: totalToEnrich });

    let jobId: string | null = null;
    try {
        // Step 2: Create a new job in status='pending'. The worker's
        // FIFO walker only claims jobs in 'processing', so a brand-new
        // empty job can't be raced into a premature 'completed' state
        // while its first chunks are mid-insert. After the LAST chunk
        // lands (below) we explicitly promote it to 'processing'. The
        // orphan-rescue path is the safety net if that promotion update
        // fails — list_jobs_with_open_items still surfaces this job once
        // any item is inserted, and the rescue loop in jobProcessor will
        // promote it on the next tick.
        const { data: jobRaw, error: errJob } = await importSupabaseRetry(
            'Enqueue.jobInsert',
            () => supabase.from('jobs').insert({
                status: 'pending',
                total_items: totalToEnrich,
                started_at: new Date().toISOString(),
                lead_list_name: jobLeadListName
            }).select('id').single()
        );

        if (errJob) throw errJob;
        jobId = jobRaw.id;
        addServerLog(`🆔 Job created (pending): ${jobId} (${totalToEnrich.toLocaleString()} items)`, 'Pipeline', 'info');

        // Step 3: Insert job_items in chunks (with progress updates).
        // Chunks are small (2000) so a single INSERT stays well under
        // Supabase's 8s statement_timeout. importSupabaseRetry handles
        // both Postgres transients (57014/40001/40P01) AND undici fetch
        // failures, ECONNRESET, EAI_AGAIN, etc. — previously a single
        // undici blip mid-enqueue would silently kill the loop after N
        // chunks, leaving a job row with total_items set to the full
        // count but only the first N×2000 job_items actually queued.
        // The FIFO would then drain those N×2000, mark the job complete,
        // and move on with the rest of the list orphaned.
        const ENQUEUE_CHUNK_SIZE = 2000;
        let enqueued = 0;
        for (let i = 0; i < contactIds.length; i += ENQUEUE_CHUNK_SIZE) {
            const chunk = contactIds.slice(i, i + ENQUEUE_CHUNK_SIZE);
            const items = chunk.map(id => ({
                job_id: jobId,
                contact_id: id,
                status: 'pending',
                attempt_count: 0
            }));

            const { error: errItems } = await importSupabaseRetry(
                'Enqueue.itemsInsert',
                () => supabase.from('job_items').insert(items) as any
            );
            if (errItems) throw errItems;

            enqueued += chunk.length;
            // Additive too — for a joining list, jobStats.queued already
            // reflects the previous list's queued count, so we increment
            // by the chunk size rather than overwriting with this list's
            // running tally.
            jobStats.queued = (jobStats.queued || 0) + chunk.length;
            setEnqueueState(jobLeadListName, { queued: enqueued });
            addServerLog(`📥 Queued ${enqueued.toLocaleString()} / ${totalToEnrich.toLocaleString()} (${Math.round(enqueued / totalToEnrich * 100)}%)`, 'Sync');
        }

        // Step 3.5: All chunks landed. Promote the job from 'pending' to
        // 'processing' so the FIFO walker picks it up. We don't need to
        // bail on failure here — the orphan-rescue fallback in the
        // worker promotes any 'pending' job with open items on its next
        // tick (at most one POLL_INTERVAL_MS later). Use retry so a
        // transport blip doesn't cost us that whole interval.
        if (jobId) {
            const { error: promErr } = await importSupabaseRetry(
                'Enqueue.promote',
                () => supabase.from('jobs')
                    .update({ status: 'processing', started_at: new Date().toISOString() })
                    .eq('id', jobId)
                    .eq('status', 'pending') as any
            );
            if (promErr) {
                addServerLog(`⚠️ Job ${jobId} promotion to 'processing' failed (${promErr.message}); orphan-rescue will pick it up.`, 'Pipeline', 'warn');
            }
        }

        // Step 4: Queueing complete — switch to processing phase
        endQueueingPhase(false);
        await persistPipelineState();

        if (joiningExisting) {
            addServerLog(`✅ ${totalToEnrich.toLocaleString()} additional records queued behind the active list (FIFO). They'll start as soon as the in-flight list completes.`, 'Pipeline', 'phase');
        } else {
            addServerLog(`✅ All ${totalToEnrich.toLocaleString()} records queued. Starting enrichment...`, 'Pipeline', 'phase');
            addServerLog(`📊 Pipeline summary: ${totalToEnrich.toLocaleString()} submitted → ${totalToEnrich.toLocaleString()} queued → 0 completed, 0 failed`, 'Pipeline', 'info');
        }

        // Step 5: Start the Background Processor (idempotent — returns early
        // if already running, so this is safe to call on every enqueue).
        JobProcessor.start();
        // Items are in the DB, so the row now reports its state through
        // get_list_enrichment_queue_state (queued/running badge).
        clearEnqueueState(jobLeadListName);
    } catch (err: any) {
        console.error('Enqueue error:', err);
        addServerLog(`❌ Fatal enqueue error: ${err.message}`, 'Pipeline', 'error');
        setEnqueueState(jobLeadListName, { phase: 'failed', error: err.message });

        // Roll back the job row and any partially-inserted job_items so
        // the FIFO doesn't see a corrupted job (total_items set to the
        // full count, but only the first N chunks actually queued). Left
        // alone, the worker would drain the partial set, mark the job
        // complete, and move on — silently orphaning every contact whose
        // chunk hadn't been inserted yet. The user clicks Enrich again to
        // re-queue cleanly; resume-mode skips the contacts already done.
        if (jobId) {
            try {
                // Delete order: items first, then the jobs row. A failure
                // between the two leaves an empty 'processing' jobs row
                // that the orphan reaper (commit 2) or the worker's drain
                // path will close out cleanly. Reversing the order would
                // leave the items pointing at a vanished parent — a state
                // no read site currently tolerates. importSupabaseRetry
                // gives transport blips a chance instead of silently
                // leaving the partial state for the reaper.
                const { error: itemDelErr } = await importSupabaseRetry(
                    'Enqueue.rollbackItems',
                    () => supabase.from('job_items').delete().eq('job_id', jobId) as any
                );
                if (itemDelErr) throw itemDelErr;
                const { error: jobDelErr } = await importSupabaseRetry(
                    'Enqueue.rollbackJob',
                    () => supabase.from('jobs').delete().eq('id', jobId) as any
                );
                if (jobDelErr) throw jobDelErr;
                addServerLog(`🧹 Rolled back partial job ${jobId} — re-click Enrich to queue the list again.`, 'Pipeline', 'warn');
            } catch (rbErr: any) {
                addServerLog(`⚠️ Rollback of partial job ${jobId} failed: ${rbErr.message}. Manual cleanup: DELETE FROM job_items WHERE job_id='${jobId}'; DELETE FROM jobs WHERE id='${jobId}';`, 'Pipeline', 'error');
            }
        }

        // Same logic as the wrapper's catch: don't kill the in-flight list's
        // isProcessing flag when a later list's enqueue fails. The current
        // list keeps draining; the failing one is just dropped.
        endQueueingPhase(!joiningExisting);
    }
}

// Escape a free-text term for use inside a PostgREST or= ilike value.
// Two layers: LIKE metacharacters (\ % _) so the term matches literally,
// then PostgREST's double-quoted-value metacharacters (" and the
// backslashes introduced by the first pass) so a stray quote/backslash
// can't break out of the or= grammar. Wrapped by the caller as "%term%".
function escapeSearchTerm(raw: string): string {
    return raw
        .replace(/([\\%_])/g, '\\$1')
        .replace(/(["\\])/g, '\\$1');
}

/**
 * Resolves contact IDs from filters.
 * Strategy 1: Try the `resolve_enrichment_targets` RPC (runs in DB with 120s timeout, no row limits)
 * Strategy 2: Fall back to paginated PostgREST queries (1000 rows per page due to max-rows)
 */
async function resolveFilteredContactIds(filters: any, searchQuery?: string): Promise<string[]> {
    // --- Strategy 1: RPC (preferred — runs in DB, no row limits, 120s timeout) ---
    try {
        const leadListFilter = (filters || []).find((f: any) => f.column === 'lead_list_name' && f.operator === 'in');
        const statusFilter = (filters || []).find((f: any) => f.column === 'status');

        const rpcParams: any = {};
        if (leadListFilter) rpcParams.p_lead_list_names = leadListFilter.value;
        if (statusFilter) rpcParams.p_statuses = statusFilter.value;
        if (searchQuery) rpcParams.p_search = searchQuery;

        addServerLog(`🔍 Trying RPC resolve_enrichment_targets...`, 'Pipeline', 'info');
        const { data: rpcData, error: rpcError } = await supabase.rpc('resolve_enrichment_targets', rpcParams);

        // An empty array is a real answer (nothing left to enrich), not a
        // missing RPC. Treating it as a fallback trigger sent every
        // "already fully enriched" click through the offset-paginated
        // PostgREST path — a minute of pointless load per click.
        if (!rpcError && Array.isArray(rpcData)) {
            addServerLog(`✅ RPC resolved ${rpcData.length} contact IDs.`, 'Pipeline', 'info');
            return rpcData as string[];
        }

        if (rpcError) {
            addServerLog(`⚠️ RPC not available (${rpcError.message}), falling back to pagination...`, 'Pipeline', 'warn');
        }
    } catch (e: any) {
        addServerLog(`⚠️ RPC call failed (${e.message}), falling back to pagination...`, 'Pipeline', 'warn');
    }

    // --- Strategy 2: Paginated PostgREST fallback ---
    const allIds: string[] = [];
    const PAGE_SIZE = 1000; // Supabase PostgREST max-rows cap
    // Keyset on contact_id, not OFFSET: with OFFSET, page N re-reads the
    // N×1000 rows before it, so a 300k list costs ~45M row visits and a
    // 634k list ~200M — every page slower than the last until one times out.
    let lastId: string | null = null;

    const enrichmentCols = ['status', 'classification', 'confidence', 'cost', 'processed_at'];
    const hasEnrichmentFilter = (filters || []).some((f: any) => enrichmentCols.includes(f.column));
    const statusFilter = (filters || []).find((f: any) => f.column === 'status');
    const isNewOnly = statusFilter && Array.isArray(statusFilter.value) && statusFilter.value.includes('new') && statusFilter.value.length === 1;

    while (true) {
        let selectStr = 'contact_id';
        if (hasEnrichmentFilter && !isNewOnly) {
            selectStr = 'contact_id, enrichments!inner(status)';
        } else if (isNewOnly) {
            selectStr = 'contact_id, enrichments(status)';
        }

        // Sort on a UNIQUE key. Offset paging over a non-unique sort is
        // nondeterministic inside ties, and an imported list shares a
        // handful of created_at values (the IT Services list: 53,249 rows,
        // 32 distinct timestamps, up to 2,513 rows on one). Pages then
        // overlap and skip rows — the resolved set carried duplicate
        // contact_ids and the first job_items chunk died on
        // job_items_open_contact_uniq (2026-09-24, 2026-09-25).
        let query: any = supabase
            .from('contacts')
            .select(selectStr)
            .order('contact_id', { ascending: true })
            .limit(PAGE_SIZE);
        if (lastId) query = query.gt('contact_id', lastId);

        const trimmedSearch = searchQuery?.trim();
        if (trimmedSearch) {
            const q = `"%${escapeSearchTerm(trimmedSearch)}%"`;
            query = query.or(`first_name.ilike.${q},last_name.ilike.${q},email.ilike.${q},company_website.ilike.${q},company_name.ilike.${q},industry.ilike.${q},lead_list_name.ilike.${q}`);
        }

        for (const f of (filters || [])) {
            // Skip incomplete scalar filters so we never send an empty string
            // to eq/ilike/gt/lt (Postgres rejects '' on numeric/timestamp cols).
            if (f.value === '' || f.value === null || f.value === undefined) continue;

            const isEnrichmentCol = enrichmentCols.includes(f.column);
            const colPath = isEnrichmentCol ? `enrichments.${f.column}` : f.column;

            if (f.column === 'status' && Array.isArray(f.value)) {
                const statuses = f.value;
                const hasNew = statuses.includes('new');
                const others = statuses.filter((s: string) => s !== 'new');
                if (hasNew && others.length === 0) {
                    query = query.filter('enrichments', 'is', 'null');
                } else if (!hasNew && others.length > 0) {
                    query = query.in('enrichments.status', others);
                }
            } else {
                switch (f.operator) {
                    case 'equals': query = query.eq(colPath, f.value); break;
                    case 'contains': query = query.ilike(colPath, `%${f.value}%`); break;
                    case 'starts_with': query = query.ilike(colPath, `${f.value}%`); break;
                    case 'greater_than': query = query.gt(colPath, f.value); break;
                    case 'less_than': query = query.lt(colPath, f.value); break;
                    case 'in': {
                        // Same PostgREST quirk as services/contactsQuery.ts: `in.("quoted")`
                        // loses the index. Collapse 1-element `in` → `eq`.
                        const vals = Array.isArray(f.value) ? f.value : [f.value];
                        if (vals.length === 1) query = query.eq(colPath, vals[0]);
                        else query = query.in(colPath, vals);
                        break;
                    }
                    case 'not_in': {
                        const vals = Array.isArray(f.value) ? f.value : [f.value];
                        if (vals.length === 1) query = query.neq(colPath, vals[0]);
                        else if (vals.length > 0) query = query.not(colPath, 'in', `(${vals.join(',')})`);
                        break;
                    }
                }
            }
        }

        const { data, error } = await query;
        if (error) {
            addServerLog(`⚠️ Filter resolve page error (after=${lastId ?? 'start'}): ${error.message}`, 'Pipeline', 'warn');
            throw error;
        }
        if (!data || data.length === 0) break;

        allIds.push(...data.map((d: any) => d.contact_id));
        lastId = (data[data.length - 1] as any).contact_id;

        if (allIds.length % 10000 < PAGE_SIZE) {
            addServerLog(`🔍 Resolved ${allIds.length} contact IDs so far...`, 'Pipeline', 'info');
        }

        if (data.length < PAGE_SIZE) break;
    }

    addServerLog(`✅ Resolved ${allIds.length} total contact IDs from filters.`, 'Pipeline', 'info');
    return allIds;
}

// OpenAI auto-pause state for the page's warning banner. In-memory and
// cheap, so every page polls it — unlike /api/status, which only the
// Pipeline tab polls.
app.get('/api/worker/openai-halt', (_req, res) => {
    res.json({ halt: JobProcessor.getOpenAIHalt() });
});

// "Try now" on the banner: skip the rest of the auto-resume wait.
// (/api/resume can't do this: it refuses while jobStats.isProcessing,
// which stays true during the pause because items are still queued.)
app.post('/api/worker/openai-halt/retry', (_req, res) => {
    const started = JobProcessor.retryOpenAINow();
    if (started) addServerLog('▶️ OpenAI pause: trying again now (requested from the page).', 'Pipeline', 'phase');
    res.json({ started, halt: JobProcessor.getOpenAIHalt() });
});

app.post('/api/stop', async (req, res) => {
    addServerLog(`⚠️ Stop command received. Halting background pipeline...`, 'Pipeline', 'warn');
    JobProcessor.stop();
    jobStats.isProcessing = false;
    await persistPipelineState();

    // Attempt to mark the currently active jobs as cancelled
    await supabase.from('jobs').update({ status: 'cancelled' }).eq('status', 'processing').then();

    res.json({ message: 'Pipeline stopping gracefully...' });
});

// Hard reset: delete every pending/processing/retrying job_item, cancel active
// jobs, and zero the in-memory stats. Use this when you want to kick off a fresh
// enrichment without colliding with leftover state from a previously stopped job.
// Completed/failed job_items and their enrichments are left untouched.
app.post('/api/reset', async (_req, res) => {
    addServerLog(`🧹 Reset command received. Clearing queued/processing items...`, 'Pipeline', 'warn');
    JobProcessor.stop();

    try {
        const { count: beforeCount } = await supabase
            .from('job_items')
            .select('*', { count: 'exact', head: true })
            .in('status', ['pending', 'processing', 'retrying']);

        const { error: delErr } = await supabase
            .from('job_items')
            .delete()
            .in('status', ['pending', 'processing', 'retrying']);
        if (delErr) throw delErr;

        const { error: cancelErr } = await supabase
            .from('jobs')
            .update({ status: 'cancelled' })
            .in('status', ['pending', 'processing']);
        if (cancelErr) throw cancelErr;

        jobStats = { total: 0, completed: 0, failed: 0, isProcessing: false, queueingPhase: false, queued: 0 };
        currentJobLogs = [];
        await persistPipelineState();

        const cleared = beforeCount || 0;
        addServerLog(`✅ Pipeline reset: ${cleared.toLocaleString()} queued items cleared.`, 'Pipeline', 'phase');
        res.json({ cleared });
    } catch (err: any) {
        console.error('Reset error:', err);
        addServerLog(`❌ Reset failed: ${err.message}`, 'Pipeline', 'error');
        res.status(500).json({ error: err.message });
    }
});

app.post('/api/resume', async (req, res) => {
    if (jobStats.isProcessing) {
        return res.status(409).json({ error: 'Pipeline is already running' });
    }

    try {
        // 1. Find jobs that were cancelled or still have pending items
        const { data: stoppedJobs, error: jobErr } = await supabase
            .from('jobs')
            .select('id, total_items')
            .in('status', ['cancelled', 'pending', 'processing'])
            .order('created_at', { ascending: false })
            .limit(1)
            .single();

        if (jobErr || !stoppedJobs) {
            // No existing jobs to resume, check if there are any pending job_items orphaned
            const { count: orphanCount } = await supabase.from('job_items')
                .select('*', { count: 'exact', head: true })
                .in('status', ['pending', 'retrying', 'processing']);

            if (!orphanCount || orphanCount === 0) {
                return res.json({ message: 'No pending jobs to resume', resumed: 0 });
            }
        }

        // 2. Reset any stuck processing items back to pending
        await supabase.from('job_items')
            .update({ status: 'pending', locked_at: null })
            .eq('status', 'processing');

        // 3. Mark the job as processing again
        if (stoppedJobs) {
            await supabase.from('jobs')
                .update({ status: 'processing' })
                .eq('id', stoppedJobs.id);
        }

        // 4. Count remaining items to process
        const { count: remainingCount } = await supabase.from('job_items')
            .select('*', { count: 'exact', head: true })
            .in('status', ['pending', 'retrying']);

        const remaining = remainingCount || 0;

        // 5. Update pipeline state and restart processor
        jobStats.isProcessing = true;
        jobStats.total = stoppedJobs?.total_items || remaining;
        await persistPipelineState();

        addServerLog(`▶️ Resuming pipeline: ${remaining} items remaining.`, 'Pipeline', 'phase');
        JobProcessor.start();

        res.json({ message: `Pipeline resumed with ${remaining} pending items`, resumed: remaining });
    } catch (err: any) {
        console.error('Resume error:', err);
        addServerLog(`❌ Resume failed: ${err.message}`, 'Pipeline', 'error');
        res.status(500).json({ error: err.message });
    }
});

// Per-list run controls: pause / continue / cancel a single list's
// enrichment run. The global /api/stop|reset|resume act on the whole
// pipeline; these are scoped to one lead_list_name via jobs.lead_list_name
// (set at enqueue time). See 20260713_list_run_controls.sql for the model.
app.post('/api/enrich/control', async (req, res) => {
    const { listName, action } = req.body || {};
    if (!listName || typeof listName !== 'string') {
        return res.status(400).json({ error: 'listName is required' });
    }
    if (!['pause', 'continue', 'cancel'].includes(action)) {
        return res.status(400).json({ error: "action must be 'pause', 'continue', or 'cancel'" });
    }

    // Fire-and-forget targeted stats recompute so the row's badge/counts
    // flip promptly without waiting for the next poll cycle.
    const refreshStats = () => {
        Promise.resolve(supabase.rpc('request_list_stats_refresh', { p_lists: [listName] }))
            .then(({ error }: { error: any }) => {
                if (error) console.warn(`[enrich/control] stats refresh failed: ${error.message}`);
            })
            .catch(() => { /* poll-driven refresh is the backstop */ });
    };

    try {
        if (action === 'pause') {
            // Park the list's active job. The FIFO walker only claims
            // 'processing' jobs and list_jobs_with_open_items() only returns
            // pending/cancelled/completed jobs — so a 'paused' job is skipped
            // by both claim paths with no worker change. Its job_items stay
            // 'pending', ready for continue. Other queued lists keep running.
            const { data, error } = await supabase.from('jobs')
                .update({ status: 'paused' })
                .eq('lead_list_name', listName)
                .eq('status', 'processing')
                .select('id');
            if (error) throw error;
            addServerLog(`⏸ Paused enrichment for list "${listName}" (${data?.length || 0} job(s)).`, 'Pipeline', 'warn');
            refreshStats();
            return res.json({ message: `Paused "${listName}"`, paused_jobs: data?.length || 0 });
        }

        if (action === 'continue') {
            const { data, error } = await supabase.from('jobs')
                .update({ status: 'processing' })
                .eq('lead_list_name', listName)
                .eq('status', 'paused')
                .select('id');
            if (error) throw error;
            // Ensure the worker is up to drain the resumed (still-pending)
            // items — the un-enriched contacts that were queued at pause time.
            jobStats.isProcessing = true;
            await persistPipelineState();
            JobProcessor.start();
            addServerLog(`▶️ Continuing enrichment for list "${listName}" (${data?.length || 0} job(s)).`, 'Pipeline', 'phase');
            refreshStats();
            return res.json({ message: `Continuing "${listName}"`, resumed_jobs: data?.length || 0 });
        }

        // action === 'cancel'
        // Delete the list's OPEN job_items first (mirrors /api/reset) so the
        // orphan-rescue path can't resurrect the job, then mark the job(s)
        // cancelled — that cancelled row is the persistent signal the UI uses
        // to offer "Re-Run enrichment". Completed/failed items + their
        // enrichments are left untouched.
        const { count: openBefore } = await supabase.from('job_items')
            .select('*', { count: 'exact', head: true })
            .eq('lead_list_name', listName)
            .in('status', ['pending', 'retrying', 'processing']);

        const { error: delErr } = await supabase.from('job_items')
            .delete()
            .eq('lead_list_name', listName)
            .in('status', ['pending', 'retrying', 'processing']);
        if (delErr) throw delErr;

        const { error: cancelErr } = await supabase.from('jobs')
            .update({ status: 'cancelled' })
            .eq('lead_list_name', listName)
            .in('status', ['processing', 'paused', 'pending']);
        if (cancelErr) throw cancelErr;

        addServerLog(`🚫 Cancelled enrichment for list "${listName}" — ${(openBefore || 0).toLocaleString()} queued item(s) cleared. Completed rows kept.`, 'Pipeline', 'phase');
        refreshStats();
        return res.json({ message: `Cancelled "${listName}"`, cleared: openBefore || 0 });
    } catch (err: any) {
        console.error(`[enrich/control:${action}] error:`, err);
        addServerLog(`❌ ${action} failed for "${listName}": ${err.message}`, 'Pipeline', 'error');
        return res.status(500).json({ error: err.message });
    }
});

// Human-friendly labels for the reuse bucket. Keep in sync with the
// "Enrichment `source` values" section of README.md.
const REUSE_LABELS: Record<string, string> = {
    'domain_intelligence': 'Domain Intelligence',
    'digest_cache': 'Digest Cache'
};
// Human-friendly labels for error:* sources. Any unknown error:* key falls
// back to a Title-Cased version of whatever follows the colon.
const ERROR_LABELS: Record<string, string> = {
    'error:no_domain': 'No Domain',
    'error:personal_email': 'Personal Email (Skipped)',
    'error:scrape': 'Scrape Failure',
    'error:ai': 'AI Failure'
};

app.get('/api/stats/proxies', async (req, res) => {
    try {
        const startDate = req.query.startDate as string | undefined;
        const endDate = req.query.endDate as string | undefined;

        const { data, error } = await supabase.rpc('get_enrichment_source_stats', {
            start_ts: startDate || null,
            end_ts: endDate || null
        });

        if (error) throw error;

        const byProxy: { source: string; count: number }[] = [];
        const byReuse: { source: string; label: string; count: number }[] = [];
        const byError: { source: string; label: string; count: number }[] = [];
        let unknown = 0;
        let total = 0;

        for (const row of (data || [])) {
            const src: string = row.source;
            const n = Number(row.count);
            total += n;

            if (src === 'unknown' || !src) {
                unknown += n;
            } else if (REUSE_LABELS[src]) {
                byReuse.push({ source: src, label: REUSE_LABELS[src], count: n });
            } else if (src.startsWith('error:')) {
                const label = ERROR_LABELS[src] || src.replace(/^error:/, '').replace(/_/g, ' ');
                byError.push({ source: src, label, count: n });
            } else {
                // Proxy name (known or new/unmapped).
                byProxy.push({ source: src, count: n });
            }
        }

        byProxy.sort((a, b) => b.count - a.count);
        byError.sort((a, b) => b.count - a.count);
        byReuse.sort((a, b) => b.count - a.count);

        return res.json({ byProxy, byReuse, byError, unknown, total });
    } catch (e: any) {
        res.status(500).json({ error: e.message });
    }
});

// One page of the Contacts table (Contacts tab): filters, list pill and
// search box, estimated count. The browser used to run this query itself
// with the anon key; it now comes through here, behind the password gate,
// so the anon role can have no access to the database. POST because the
// filter list (e.g. many list names) can outgrow a query string.
const CONTACTS_PAGE_MAX = 1000; // the page-size menu's largest option and PostgREST's max-rows
const FILTER_COLUMN_RE = /^[a-z_][a-z0-9_]*$/;
app.post('/api/contacts/page', async (req, res) => {
    const { page, pageSize, filters = [], search } = req.body || {};
    if (!Number.isInteger(page) || page < 1) {
        return res.status(400).json({ error: 'page must be a positive integer' });
    }
    if (!Number.isInteger(pageSize) || pageSize < 1 || pageSize > CONTACTS_PAGE_MAX) {
        return res.status(400).json({ error: `pageSize must be an integer from 1 to ${CONTACTS_PAGE_MAX}` });
    }
    if (search !== undefined && search !== null && typeof search !== 'string') {
        return res.status(400).json({ error: 'search must be a string' });
    }
    if (!Array.isArray(filters) || !filters.every((f: any) =>
        f && typeof f.column === 'string' && FILTER_COLUMN_RE.test(f.column)
        && (FILTER_OPERATORS as readonly string[]).includes(f.operator))) {
        return res.status(400).json({ error: 'filters must be a list of { column, operator, value }' });
    }
    try {
        res.json(await getPaginatedContacts(supabase, page, pageSize, filters, search ?? undefined));
    } catch (err: any) {
        console.error('[Contacts] page query failed:', err?.message || err);
        res.status(500).json({ error: err?.message || 'Contacts query failed' });
    }
});

// Fetch distinct values for a column (single efficient query)
app.get('/api/distinct/:column', async (req, res) => {
    const allowedColumns = ['lead_list_name', 'industry', 'company_name'];
    const column = req.params.column;

    if (!allowedColumns.includes(column)) {
        return res.status(400).json({ error: 'Column not allowed' });
    }

    try {
        // Use Supabase RPC for instant DISTINCT queries (single SQL roundtrip)
        if (column === 'lead_list_name') {
            const { data, error } = await supabase.rpc('get_distinct_lead_list_names');
            if (error) throw error;
            const unique = (data || []).map((r: any) => r.name).filter(Boolean);
            console.log(`[Distinct] ${column}: ${unique.length} values (via RPC)`);
            return res.json(unique);
        }

        // Fallback: cursor-based pagination for other columns
        const allValues = new Set<string>();
        let lastId = 0;

        while (true) {
            const { data: rows, error } = await supabase
                .from('contacts')
                .select(`id, ${column}`)
                .not(column, 'is', null)
                .neq(column, '')
                .gt('id', lastId)
                .order('id', { ascending: true })
                .limit(1000);

            if (error) throw error;
            if (!rows || rows.length === 0) break;

            (rows as any[]).forEach((d: any) => { if (d[column]) allValues.add(d[column]); });
            lastId = (rows as any[])[rows.length - 1].id;
        }

        const unique = [...allValues].sort();
        console.log(`[Distinct] ${column}: ${unique.length} values (via cursor scan)`);
        res.json(unique);
    } catch (err: any) {
        console.error(`[Distinct] Error fetching ${column}:`, err.message);
        res.status(500).json({ error: err.message });
    }
});

// Treat transient transport / Postgres errors as retryable. The Postgres
// codes are statement_timeout (57014) and the two serialization conflicts
// (40001, 40P01). The string matches catch undici's "fetch failed", DNS
// blips (EAI_AGAIN), socket resets (ECONNRESET), and pooler hangs
// (ETIMEDOUT, "socket hang up"). Render → Supabase has all of these
// fire intermittently under load, and the original code only retried the
// Postgres ones — every other transient turned into a 500 that dropped
// the whole 2000-row chunk on the floor.
const isTransientImportError = (err: any): boolean => {
    if (!err) return false;
    // 53300 = too_many_connections. The pooler's own "Timed out acquiring
    // connection from connection pool" carries no SQLSTATE and is matched
    // by message below — it killed a 53k-item enqueue after 4,000 rows on
    // 2026-09-28 because nothing here recognised it as retryable.
    if (err.code === '57014' || err.code === '40001' || err.code === '40P01' || err.code === '53300') return true;
    const msg = String(err?.message || err || '').toLowerCase();
    return /fetch failed|econnreset|etimedout|eai_again|enotfound|socket hang up|network|aborted|connection reset|timed out acquiring|connection pool|too many connections|remaining connection slots|connection terminated|terminating connection|timeout exceeded when trying to connect/.test(msg);
};

// Wraps a Supabase builder call so transport throws and tuple-shaped
// errors are funneled through the same retry path. supabase-js usually
// returns transport errors via the {data, error} tuple, but TypeError
// fetch failures from undici can throw out of `await` directly — we have
// to handle both shapes or one of them slips past. The factory returns
// PromiseLike (not Promise) because Supabase's PostgrestFilterBuilder is
// thenable but isn't a real Promise; await coerces it either way.
async function importSupabaseRetry(
    label: string,
    fn: () => PromiseLike<{ data: any; error: any }>,
    maxRetries = 5
): Promise<{ data: any; error: any }> {
    let attempt = 0;
    while (true) {
        let result: { data: any; error: any };
        try {
            result = await fn();
        } catch (thrown: any) {
            result = { data: null, error: thrown };
        }
        if (!result.error || !isTransientImportError(result.error) || attempt >= maxRetries) {
            return result;
        }
        attempt++;
        // Capped exponential backoff. 8s ceiling so a stuck pooler doesn't
        // park the whole import waiting tens of seconds per chunk.
        const backoff = Math.min(8000, 500 * Math.pow(2, attempt));
        console.warn(`[${label}] transient error (${result.error?.message || 'unknown'}); retry ${attempt}/${maxRetries} in ${backoff}ms`);
        await new Promise(r => setTimeout(r, backoff));
    }
}

app.post('/api/import', async (req, res) => {
    const { contacts, overwriteDuplicates } = req.body;

    if (!contacts || !Array.isArray(contacts) || contacts.length === 0) {
        return res.status(400).json({ error: 'No contacts provided' });
    }

    // Email validation: reject emails with disallowed characters
    const DISALLOWED_CHARS = /[()<>\[\]:;,\\"!#$%^&*=+{}|?~`\s]/;
    const validateEmail = (email: string): string | null => {
        if (!email || email.trim() === '') return 'No email address';
        const trimmed = email.trim();
        if (DISALLOWED_CHARS.test(trimmed)) {
            const bad = trimmed.match(DISALLOWED_CHARS);
            return `Contains invalid character: "${bad?.[0]}"`;
        }
        if (!trimmed.includes('@')) return 'Missing @ symbol';
        const [local, domain] = trimmed.split('@');
        if (!local || local.length === 0) return 'Missing local part before @';
        if (!domain || !domain.includes('.')) return 'Invalid domain (missing dot)';
        return null; // valid
    };

    try {
        // 1. Validate emails and separate valid from invalid.
        // failedContacts is only a *sample* for the wizard's detail modal —
        // capped so a file full of blank-email rows can't balloon the JSON
        // response or freeze the browser rendering hundreds of thousands of
        // table rows. The authoritative totals are invalidCount /
        // invalidByReason, which count every skip regardless of the cap.
        const FAILED_SAMPLE_CAP = 1000;
        const failedContacts: { email: string; row: number; reason: string }[] = [];
        const validContacts: any[] = [];
        const invalidByReason: Record<string, number> = {};
        let invalidCount = 0;

        contacts.forEach((c: any, idx: number) => {
            const email = c.email?.trim();
            // Always validate — a missing/blank email is itself a skip
            // reason, not a free pass. The old `if (email)` guard let
            // emailless rows fall straight through into validContacts, so
            // contacts with no email were inserted with a NULL email. NULLs
            // don't collide on the unique-email index, so every such row
            // became a fresh, un-dedupable contact. We now reject them like
            // any other invalid email and report "No email address" back to
            // the wizard's failed-contacts modal + the dedup-stats modal.
            const validationError = validateEmail(email);
            if (validationError) {
                invalidCount++;
                if (failedContacts.length < FAILED_SAMPLE_CAP) {
                    failedContacts.push({ email: email || '(no email)', row: idx + 1, reason: validationError });
                }
                invalidByReason[validationError] = (invalidByReason[validationError] || 0) + 1;
                return; // Skip — never insert an emailless contact
            }
            validContacts.push(c);
        });

        // 2. Extract all valid emails for duplicate check
        const allEmails = validContacts
            .map((c: any) => c.email?.trim()?.toLowerCase())
            .filter(Boolean);

        // 3. Check which emails already exist in the database. Retry
        // on Postgres statement_timeout (57014) with a smaller batch —
        // shared-pooler contention can push a 500-email IN query past
        // the 8s limit even though the column is indexed. Transport
        // errors (undici "fetch failed", ECONNRESET, etc.) are retried
        // in importSupabaseRetry without shrinking the batch.
        //
        // CRITICAL: this stage soft-fails. If a batch can't be checked
        // even after retries, we skip duplicate detection for that batch
        // and continue. The downstream upsert uses `onConflict: 'email'`
        // which is idempotent — duplicates become no-ops, never bad
        // inserts. The only side-effect of giving up here is a slightly
        // undercounted "duplicates" tile in the UI. That is *vastly*
        // preferable to throwing (the previous behavior), which surfaced
        // a 500 to the client and dropped all 2000 contacts in the chunk.
        // existingByEmail maps lowercased email → the existing contact's
        // current lead_list_name. We need the name to attribute each
        // duplicate to its source list in the dedup-stats breakdown — a
        // bare set of emails would only let us tell "this is a duplicate,"
        // not "this duplicate came from List A."
        const existingByEmail = new Map<string, string | null>();
        let emailCheckChunk = 500;
        let preCheckSkipped = 0;
        for (let i = 0; i < allEmails.length;) {
            const emailBatch = allEmails.slice(i, i + emailCheckChunk);
            const { data: existing, error } = await importSupabaseRetry(
                'Import.preCheck',
                () => supabase.from('contacts').select('email, lead_list_name').in('email', emailBatch)
            );
            if (error) {
                if (error.code === '57014' && emailCheckChunk > 50) {
                    emailCheckChunk = Math.max(50, Math.floor(emailCheckChunk / 2));
                    console.warn(`[Import] Email pre-check timeout; retrying at chunk=${emailCheckChunk}`);
                    continue;
                }
                console.warn(`[Import] Email pre-check gave up for batch of ${emailBatch.length} after retries (${error.message || 'unknown'}); skipping dedup, upsert will still be safe.`);
                preCheckSkipped += emailBatch.length;
                i += emailBatch.length;
                continue;
            }
            if (existing) existing.forEach((r: any) => {
                const e = r.email?.toLowerCase();
                if (e) existingByEmail.set(e, r.lead_list_name ?? null);
            });
            i += emailBatch.length;
        }
        if (preCheckSkipped > 0) {
            addServerLog(`⚠️ Import: pre-check soft-failed for ${preCheckSkipped} emails — duplicates may be undercounted but no data is lost.`, 'Sync', 'warn');
        }

        // 4. Separate new vs existing contacts
        let duplicates = 0;
        let withinFileDupes = 0;
        let crossListDupes = 0;
        // breakdown[sourceListName] = count of duplicates whose existing
        // contact carried that lead_list_name. Excludes within-file dupes
        // (same email twice in the upload, or already inserted by an
        // earlier chunk of the same upload) — those go in withinFileDupes.
        const crossListBreakdown: Record<string, number> = {};
        const newContacts: any[] = [];
        const updateContacts: any[] = [];

        const buildRow = (c: any) => {
            const row: any = {};
            row.contact_id = crypto.randomUUID();
            if (c.email) row.email = c.email.trim();
            if (c.first_name) row.first_name = c.first_name;
            if (c.last_name) row.last_name = c.last_name;
            if (c.company_website) row.company_website = c.company_website;
            if (c.company_name) row.company_name = c.company_name;
            if (c.industry) row.industry = c.industry;
            if (c.linkedin_url) row.linkedin_url = c.linkedin_url;
            if (c.title) row.title = c.title;
            if (c.lead_list_name) row.lead_list_name = c.lead_list_name;
            // Apollo firmographic passthrough fields (all TEXT). Empty
            // cells are dropped so they stay NULL rather than "".
            if (c.contact_country) row.contact_country = c.contact_country;
            if (c.employees_count) row.employees_count = c.employees_count;
            if (c.seniority) row.seniority = c.seniority;
            if (c.company_founded_year) row.company_founded_year = c.company_founded_year;
            if (c.company_total_funding) row.company_total_funding = c.company_total_funding;
            if (c.company_annual_revenue) row.company_annual_revenue = c.company_annual_revenue;
            if (c.company_country) row.company_country = c.company_country;
            return row;
        };

        // Tracks emails already seen in *this chunk* so two rows of the
        // same CSV with the same email count as a within-file dupe rather
        // than getting silently swallowed by the upsert.
        const seenInChunk = new Set<string>();

        validContacts.forEach((c: any) => {
            const email = c.email?.trim()?.toLowerCase();
            const currentListName = (c.lead_list_name || '').trim();

            // Within-chunk dupe: same email twice in this CSV chunk.
            if (email && seenInChunk.has(email)) {
                withinFileDupes++;
                duplicates++;
                return;
            }
            if (email) seenInChunk.add(email);

            if (email && existingByEmail.has(email)) {
                const sourceList = existingByEmail.get(email) || '';
                // If the existing contact's lead_list_name matches the
                // CSV's lead_list_name, this is a cross-chunk within-file
                // dupe: an earlier chunk of *this* upload already inserted
                // it. Attributing that to "List D had it from before" would
                // be misleading.
                const isWithinFile = !!currentListName && sourceList === currentListName;
                if (isWithinFile) {
                    withinFileDupes++;
                } else {
                    crossListDupes++;
                    const key = sourceList || '(unknown list)';
                    crossListBreakdown[key] = (crossListBreakdown[key] || 0) + 1;
                }
                if (overwriteDuplicates) {
                    updateContacts.push(buildRow(c));
                } else {
                    duplicates++;
                }
                return;
            }
            newContacts.push(buildRow(c));
        });

        // 5. Insert new contacts + upsert existing (if overwrite enabled).
        //
        // Write helper with adaptive chunking: starts at 1000, halves on
        // Postgres statement_timeout (57014) or serialization conflicts
        // (40001/40P01), retries a few times, drifts back up after a
        // clean write. We use `upsert` with `ignoreDuplicates` instead of
        // a bare `insert` so the operation is idempotent — a concurrent
        // import that beat us to an email just makes our row a no-op
        // instead of blowing up the whole chunk with a unique-violation.
        const INITIAL_CHUNK = 1000;
        const MIN_CHUNK = 100;
        const MAX_RETRIES = 4;
        let inserted = 0;
        let updated = 0;
        let dbFailed = 0;
        const errors: string[] = [];

        const writeAll = async (
            rows: any[],
            kind: 'insert' | 'upsert'
        ): Promise<number> => {
            let written = 0;
            let chunkSize = INITIAL_CHUNK;
            let i = 0;
            while (i < rows.length) {
                const chunk = rows.slice(i, i + chunkSize);
                let attempts = 0;
                let success = false;
                while (true) {
                    // importSupabaseRetry handles the transport-level retries
                    // (fetch failed, ECONNRESET, etc). The outer loop here
                    // owns the chunk-shrinking strategy for Postgres
                    // statement_timeout, which transport retry alone can't
                    // cure — a 1000-row upsert that times out at 8s will
                    // time out again unless we cut the size.
                    const { error } = await importSupabaseRetry(
                        `Import.${kind}`,
                        () => kind === 'insert'
                            ? supabase.from('contacts').upsert(chunk, { onConflict: 'email', ignoreDuplicates: true })
                            : supabase.from('contacts').upsert(chunk, { onConflict: 'email' })
                    );
                    if (!error) { success = true; break; }

                    // Only Postgres statement_timeout / serialization
                    // benefits from chunk-halving. Transport errors that
                    // survived importSupabaseRetry are genuinely terminal.
                    const sizeRetryable = error.code === '57014' || error.code === '40001' || error.code === '40P01';
                    attempts++;
                    if (!sizeRetryable || attempts >= MAX_RETRIES || chunkSize <= MIN_CHUNK) {
                        console.error(`${kind} chunk error at row ${i}:`, error);
                        errors.push(`Chunk ${i}: ${error.message}`);
                        dbFailed += chunk.length;
                        break;
                    }
                    const nextChunk = Math.max(MIN_CHUNK, Math.floor(chunkSize / 2));
                    console.warn(`[Import] ${kind} chunk timeout at size=${chunkSize}; retry ${attempts}/${MAX_RETRIES} at size=${nextChunk}`);
                    chunkSize = nextChunk;
                    chunk.length = chunkSize; // shrink in place; remainder re-enters on next outer iteration
                    await new Promise(r => setTimeout(r, 500 * attempts));
                }
                if (success) written += chunk.length;
                i += chunk.length;
                if (chunkSize < INITIAL_CHUNK) chunkSize = Math.min(INITIAL_CHUNK, chunkSize * 2);
            }
            return written;
        };

        inserted = await writeAll(newContacts, 'insert');
        updated = await writeAll(updateContacts, 'upsert');

        const totalFailed = invalidCount + dbFailed;
        addServerLog(`📥 Import complete: ${inserted} new, ${updated} updated, ${duplicates} duplicates, ${totalFailed} failed (${invalidCount} invalid emails).`, 'Sync', 'info');
        res.json({
            inserted,
            updated,
            duplicates,
            failed: totalFailed,
            errors,
            failedContacts, // capped sample (see FAILED_SAMPLE_CAP); `invalid` carries the true total
            // Dedup-stats extras (consumed by the import-history dedup modal):
            withinFileDupes,
            crossListDupes,
            crossListBreakdown,
            invalid: invalidCount,
            invalidByReason,
        });
    } catch (err: any) {
        console.error('Import error:', err);
        res.status(500).json({ error: err.message });
    }
});

// ============================================
// IMPORT LISTS (history)
// ============================================

// Fast path: returns list rows + the cheap `bucketed` flag and nothing
// else. The expensive completed/failed/total aggregate moved to
// `/api/import-lists/stats` so the table can render immediately even
// when the RPC is slow or unavailable — previously a single 60s+
// timeout on the stats RPC blocked the whole import history view and
// flipped every row into "approximate stats" fallback mode.
app.get('/api/import-lists', async (_req, res) => {
    try {
        const { data, error } = await supabase
            .from('import_lists')
            .select('*')
            .order('created_at', { ascending: false });

        if (error) return res.status(500).json({ error: error.message });

        const lists = data || [];

        const bucketedCountByList = new Map<string, number>();
        try {
            const { data: runRows } = await supabase
                .from('bucketing_runs')
                .select('list_names');
            for (const row of (runRows || []) as { list_names: string[] | null }[]) {
                for (const name of (row.list_names || [])) {
                    bucketedCountByList.set(name, (bucketedCountByList.get(name) || 0) + 1);
                }
            }
        } catch (err: any) {
            // Soft-fail: if the bucketing_runs query errors (e.g. RLS
            // hiccup), fall through with no flags rather than 500-ing
            // the whole list page.
            console.warn(`[import-lists] bucketed-flag query failed: ${err.message}`);
        }

        const withFlags = lists.map((l: any) => {
            const bucketingRunCount = bucketedCountByList.get(l.name) || 0;
            // `bucketed` is true if either source says so — actual run
            // membership OR the manual override on import_lists. The
            // client gets both so it can decide whether unmark is
            // available (only the manual flag is user-toggleable).
            return {
                ...l,
                bucketed: bucketingRunCount > 0 || !!l.manually_bucketed,
                bucketing_run_count: bucketingRunCount,
                manually_bucketed: !!l.manually_bucketed,
            };
        });
        // Object response (kept for back-compat with the older
        // {lists, stats_source} client). `stats_source` is reported by
        // the separate /stats endpoint now; we omit it here so the
        // client doesn't latch onto a stale value.
        res.json({ lists: withFlags });
    } catch (err: any) {
        res.status(500).json({ error: err.message });
    }
});

// ---------------------------------------------------------------
// List-stats cache orchestration (20260612_list_stats_cache.sql).
//
// Page loads NEVER aggregate the base tables anymore. They read
// list_enrichment_stats_cache (via the get_list_enrichment_stats
// reader RPC, ~5ms) and this server decides — out of band — when the
// cache needs recomputing via refresh_list_enrichment_stats:
//   * targeted (p_lists=[...], ~0.3-1s/list): lists actively being
//     enriched whose snapshot is older than STATS_ACTIVE_TTL_MS, lists
//     that just left the queue (so DONE lands promptly), lists with no
//     snapshot yet, and lists touched by import/rename/delete.
//   * full (p_lists=null, ~9s at 2.6M enrichments): safety net every
//     STATS_FULL_TTL_MS, or when too many lists need recompute at once.
//
// Single-flight: at most ONE refresh runs at a time, no matter how
// many tabs poll. The previous design ran the full 9s aggregate on
// every 5s poll tick — queries overlapped, stacked load, periodically
// hit statement_timeout, and the endpoint then served PostgREST
// count=estimated approximations whose totals came from
// import_lists.contact_count (pre-dedup CSV row count) instead of the
// live contacts count. The UI flipped between those two realities on
// every refresh — including the Resume/Re-enrich/DONE button states.
// ---------------------------------------------------------------

const STATS_ACTIVE_TTL_MS = 10_000;
const STATS_FULL_TTL_MS = 10 * 60_000;
// Above this many stale lists a single full pass beats N index scans.
const STATS_TARGETED_MAX_LISTS = 10;
const STATS_REFRESH_FAILURE_BACKOFF_MS = 60_000;

let statsRefreshInFlight = false;
let statsRefreshLastFailureAt = 0;
// Lists seen with a queue badge on the previous poll — the diff against
// the current poll tells us which lists just drained so their final
// (DONE) counts get computed immediately instead of at the full TTL.
let statsPrevQueueLists = new Set<string>();

function kickStatsRefresh(lists: string[] | null, reason: string) {
    if (statsRefreshInFlight) return;
    if (Date.now() - statsRefreshLastFailureAt < STATS_REFRESH_FAILURE_BACKOFF_MS) return;
    statsRefreshInFlight = true;
    const label = lists ? `${lists.length} list(s)` : 'all lists';
    // request_list_stats_refresh (not the raw refresh RPC): the wrapper is
    // self-gating — advisory-lock single-flight + skips rows refreshed
    // within the last 5s (targeted) / 30s (full).
    Promise.resolve(supabase.rpc('request_list_stats_refresh', { p_lists: lists }))
        .then(({ error }: { error: any }) => {
            if (error) {
                statsRefreshLastFailureAt = Date.now();
                console.warn(`[list-stats] refresh of ${label} (${reason}) failed: ${error.message}`);
            }
        })
        .catch((err: any) => {
            statsRefreshLastFailureAt = Date.now();
            console.warn(`[list-stats] refresh of ${label} (${reason}) threw: ${err?.message || 'unknown'}`);
        })
        .finally(() => { statsRefreshInFlight = false; });
}

// Rename/delete leave a cache row keyed by a name that no longer
// exists. The full-TTL refresh would prune it eventually; doing it
// inline keeps the history table from showing a ghost row for up to
// ten minutes. Soft-fail by design — the pruning pass is the backstop.
async function renameStatsCacheRow(oldName: string | null, newName: string | null) {
    try {
        if (oldName) {
            await supabase.from('list_enrichment_stats_cache')
                .delete().eq('lead_list_name', oldName);
        }
    } catch (err: any) {
        console.warn(`[list-stats] cache row cleanup for "${oldName}" failed: ${err?.message || 'unknown'}`);
    }
    if (newName) kickStatsRefresh([newName], 'list renamed');
}

// Aggregate enrichment progress per list. Split off /api/import-lists
// so the list table can render before the counts land. Serves the
// cached snapshot — consistent and instant — and schedules any
// recompute in the background. No approximate fallback: stale-but-real
// numbers beat estimated ones that disagree with the next load.
app.get('/api/import-lists/stats', async (_req, res) => {
    try {
        const [statsRes, queueRes] = await Promise.all([
            supabase.rpc('get_list_enrichment_stats'),
            supabase.rpc('get_list_enrichment_queue_state'),
        ]);

        if (statsRes.error || !Array.isArray(statsRes.data)) {
            console.error(`[import-lists/stats] cache reader RPC failed (code=${(statsRes.error as any)?.code || 'n/a'}): ${statsRes.error?.message || 'no rows'}`);
            return res.status(503).json({ error: 'list stats unavailable — is 20260612_list_stats_cache.sql applied?' });
        }

        // Per-list enrichment-queue state. With multi-list FIFO, more
        // than one list can have job_items pending at the same time —
        // exactly one runs, the rest sit queued behind it.
        const queueByList = new Map<string, 'running' | 'queued' | 'paused' | 'cancelled'>();
        if (!queueRes.error && Array.isArray(queueRes.data)) {
            for (const r of queueRes.data as Array<{ lead_list_name: string; queue_state: string }>) {
                if (r.queue_state === 'running' || r.queue_state === 'queued' ||
                    r.queue_state === 'paused' || r.queue_state === 'cancelled') {
                    queueByList.set(r.lead_list_name, r.queue_state);
                }
            }
        } else if (queueRes.error) {
            // Soft-fail: rendering without the badge is fine.
            console.warn(`[import-lists/stats] queue-state RPC unavailable: ${queueRes.error.message}`);
        }

        const now = Date.now();
        const rows = (statsRes.data as any[]).map(row => ({
            lead_list_name: row.lead_list_name as string,
            completed: Number(row.completed_count) || 0,
            failed: Number(row.failed_count) || 0,
            total: Number(row.total_count) || 0,
            queue_state: queueByList.get(row.lead_list_name as string) || null,
            refreshed_at: (row.refreshed_at as string | null) || null,
            // In-flight / failed enqueue for this list (null when idle).
            enqueue: enqueueStateFor(row.lead_list_name as string),
        }));

        // ---- background refresh scheduling (never blocks the response) ----
        // Only the RUNNING list's counts move (the FIFO worker writes one
        // job at a time; queued lists sit untouched), so only running
        // lists age out on the short TTL. The queue diff still tracks
        // running∪queued so a drained/cancelled list gets one final
        // recompute the moment it leaves the queue (DONE lands promptly).
        const inQueueSet = new Set(queueByList.keys());
        const justFinished = [...statsPrevQueueLists].filter(n => !inQueueSet.has(n));
        statsPrevQueueLists = inQueueSet;

        const staleTargets = new Set<string>(justFinished);
        let oldestAge = 0;
        for (const r of rows) {
            if (!r.refreshed_at) {
                // No snapshot yet (list imported moments ago) — targeted
                // recompute; deliberately kept out of oldestAge so one
                // missing row doesn't escalate to a full 9s pass.
                staleTargets.add(r.lead_list_name);
                continue;
            }
            const age = now - Date.parse(r.refreshed_at);
            oldestAge = Math.max(oldestAge, age);
            if (age > STATS_ACTIVE_TTL_MS && queueByList.get(r.lead_list_name) === 'running') {
                staleTargets.add(r.lead_list_name);
            }
        }

        if (oldestAge > STATS_FULL_TTL_MS || staleTargets.size > STATS_TARGETED_MAX_LISTS) {
            kickStatsRefresh(null, oldestAge > STATS_FULL_TTL_MS ? 'full TTL elapsed' : 'many stale lists');
        } else if (staleTargets.size > 0) {
            kickStatsRefresh([...staleTargets], 'active/finished lists stale');
        }

        res.json({ stats: rows, stats_source: 'cache' as const });
    } catch (err: any) {
        res.status(500).json({ error: err.message });
    }
});

// App-wide phase-funnel stats for the Enrichment Dashboard (/dashboard).
// Thin wrapper over get_dashboard_stats() — every field now comes from a
// cached/metadata table, none of them scan raw contacts.
//
// Phase 1a/1b used to COUNT(DISTINCT contact_id) across the whole of
// bucket_contact_map and bucket_assignments (4.8M rows / 6GB) on every
// call, which measured ~90 s and evicted the buffer cache for everything
// else. Those two now come from bucketing_global_stats_cache, refreshed
// hourly by pg_cron and on demand below.
app.get('/api/dashboard/stats', async (_req, res) => {
    try {
        const { data, error } = await supabase.rpc('get_dashboard_stats');
        const row = Array.isArray(data) ? data[0] : data;
        if (error || !row) {
            console.error(`[dashboard/stats] RPC failed (code=${(error as any)?.code || 'n/a'}): ${error?.message || 'no rows'}`);
            const msg = (error as any)?.code === '57014'
                ? 'dashboard stats timed out — the bucket distinct-count is too slow (check the contact_id indexes from 20260626_bucket_contact_id_indexes.sql)'
                : 'dashboard stats unavailable — is 20260623_dashboard_stats_rpc.sql applied?';
            return res.status(503).json({ error: msg });
        }

        // Awaiting bucketing = processed (completed+failed) contacts that live
        // in lists which are NOT yet bucketed. A list counts as bucketed if it
        // is used in any bucketing run OR manually flagged — the exact same
        // rule as /api/import-lists, so this agrees with the import-history
        // "Bucketed / Mark bucketed" badges. All three reads hit small
        // cached/metadata tables (one row per list/run), never raw contacts.
        let awaiting_bucketing = 0;
        try {
            const [statsRes, listsRes, runsRes] = await Promise.all([
                supabase.from('list_enrichment_stats_cache').select('lead_list_name, completed_count, failed_count'),
                supabase.from('import_lists').select('name, manually_bucketed'),
                supabase.from('bucketing_runs').select('list_names'),
            ]);
            const bucketedNames = new Set<string>();
            for (const r of (runsRes.data || []) as { list_names: string[] | null }[]) {
                for (const n of (r.list_names || [])) bucketedNames.add(n);
            }
            for (const l of (listsRes.data || []) as { name: string; manually_bucketed: boolean | null }[]) {
                if (l.manually_bucketed) bucketedNames.add(l.name);
            }
            for (const s of (statsRes.data || []) as { lead_list_name: string; completed_count: number; failed_count: number }[]) {
                if (!bucketedNames.has(s.lead_list_name)) {
                    awaiting_bucketing += (Number(s.completed_count) || 0) + (Number(s.failed_count) || 0);
                }
            }
        } catch (err: any) {
            console.warn(`[dashboard/stats] awaiting-bucketing calc failed: ${err.message}`);
        }

        // How old the two cached bucket counts are, so the UI can say so
        // rather than presenting an hour-old number as live.
        let bucket_stats_as_of: string | null = null;
        try {
            const { data: cache } = await supabase
                .from('bucketing_global_stats_cache')
                .select('refreshed_at')
                .maybeSingle();
            bucket_stats_as_of = (cache as any)?.refreshed_at ?? null;
        } catch { /* best-effort — staleness display is not worth a 500 */ }

        res.json({
            phase0: {
                total_imported: Number(row.total_imported) || 0,
                enriched: Number(row.enriched) || 0,
                failed: Number(row.failed) || 0,
                pending: Number(row.pending) || 0,
            },
            bucketing: {
                taxonomy_finalized: Number(row.taxonomy_finalized) || 0,
                bucket_assigned: Number(row.bucket_assigned) || 0,
                awaiting_bucketing,
                run_count: Number(row.run_count) || 0,
                completed_run_count: Number(row.completed_run_count) || 0,
                stats_as_of: bucket_stats_as_of,
            },
        });

        // Fire-and-forget AFTER responding: the recompute takes ~113 s, so
        // it must never be on the request's critical path. A user who just
        // finished a run gets current numbers on their next visit instead
        // of waiting for the hourly cron. The RPC no-ops when the cache is
        // younger than the threshold, so repeated dashboard loads do not
        // stack recomputes.
        //
        // Direct Postgres, NOT supabase.rpc(): at ~113 s this is past both
        // the ~60 s PostgREST gateway limit and the 120 s statement_timeout
        // service_role carries, so the REST path would sever it every time
        // and the cache would never advance between cron runs.
        callHeavyRpc('refresh_bucketing_global_stats_if_stale', ['30 minutes'], {
            statementTimeoutMs: 10 * 60 * 1000,
            retries: 1,
            ownerKey: 'dashboard-stats-refresh',
        }).catch((err: any) =>
            console.warn(`[dashboard/stats] background refresh failed: ${err.message}`)
        );
    } catch (err: any) {
        res.status(500).json({ error: err.message });
    }
});

app.post('/api/import-lists', async (req, res) => {
    const { name, contact_count, dedup_stats } = req.body;
    if (!name) return res.status(400).json({ error: 'Name is required' });

    // Persist dedup stats for a given import_list. Accumulates on top of
    // any prior row so a re-upload that folds into the same import_lists
    // record (idempotent-on-name path below) sums the new dedup counts
    // into the existing breakdown instead of overwriting it. The breakdown
    // JSON is merged key-by-key.
    const upsertDedupStats = async (importListId: string) => {
        if (!dedup_stats || typeof dedup_stats !== 'object') return;
        try {
            const { data: prior } = await supabase
                .from('import_dedup_stats')
                .select('*')
                .eq('import_list_id', importListId)
                .maybeSingle();

            const mergeNum = (a: any, b: any) => (Number(a) || 0) + (Number(b) || 0);
            const mergeMap = (a: Record<string, any> | null | undefined, b: Record<string, any> | null | undefined): Record<string, number> => {
                const out: Record<string, number> = {};
                for (const [k, v] of Object.entries(a || {})) out[k] = (out[k] || 0) + (Number(v) || 0);
                for (const [k, v] of Object.entries(b || {})) out[k] = (out[k] || 0) + (Number(v) || 0);
                return out;
            };

            const row = {
                import_list_id: importListId,
                total_rows: mergeNum(prior?.total_rows, dedup_stats.total_rows),
                inserted: mergeNum(prior?.inserted, dedup_stats.inserted),
                updated: mergeNum(prior?.updated, dedup_stats.updated),
                within_file_dupes: mergeNum(prior?.within_file_dupes, dedup_stats.within_file_dupes),
                cross_list_dupes: mergeNum(prior?.cross_list_dupes, dedup_stats.cross_list_dupes),
                invalid: mergeNum(prior?.invalid, dedup_stats.invalid),
                source_breakdown: mergeMap(prior?.source_breakdown, dedup_stats.source_breakdown),
                invalid_breakdown: mergeMap(prior?.invalid_breakdown, dedup_stats.invalid_breakdown),
                updated_at: new Date().toISOString(),
            };

            const { error: upsertErr } = await supabase
                .from('import_dedup_stats')
                .upsert(row, { onConflict: 'import_list_id' });
            if (upsertErr) {
                console.warn(`[import-lists] dedup-stats upsert failed: ${upsertErr.message}`);
            }
        } catch (e: any) {
            // Soft-fail: never block the import-list registration on a
            // dedup-stats write. Lists must still appear in history even
            // if the new table is missing (migration not yet applied).
            console.warn(`[import-lists] dedup-stats upsert threw: ${e?.message || 'unknown'}`);
        }
    };

    try {
        // Idempotent on name: if a list with this exact name already
        // exists, fold the new run's contact_count into it instead of
        // inserting a second row. Without this, a user re-uploading the
        // same CSV under the same name (e.g. to recover contacts dropped
        // by a transient Supabase fetch failure) gets two rows in the
        // import history that look identical but split contacts across
        // two `lead_list_name` values. The contacts table is keyed by
        // name, not list-id, so the only way to merge them after the
        // fact is by editing rows directly. Easier to never fragment in
        // the first place.
        const { data: existing, error: lookupErr } = await supabase
            .from('import_lists')
            .select('id, name, contact_count, created_at')
            .eq('name', name)
            .maybeSingle();
        if (lookupErr) return res.status(500).json({ error: lookupErr.message });

        if (existing) {
            // Add the delta. Not strictly equal to a fresh COUNT(*) on
            // contacts (overwriteDuplicates=true paths can shuffle rows
            // between lists), but close enough for the import-history
            // tile. The accurate enrichment count comes from the
            // get_list_enrichment_stats RPC anyway.
            const newCount = (existing.contact_count || 0) + (contact_count || 0);
            const { data: updated, error: updErr } = await supabase
                .from('import_lists')
                .update({ contact_count: newCount })
                .eq('id', existing.id)
                .select()
                .single();
            if (updErr) return res.status(500).json({ error: updErr.message });
            await upsertDedupStats(existing.id);
            // Contacts are fully uploaded by the time the client POSTs
            // here, so the recompute lands the true post-dedup total.
            kickStatsRefresh([name], 'import merged into existing list');
            return res.json({ ...updated, merged: true, prior_count: existing.contact_count || 0 });
        }

        const { data, error } = await supabase
            .from('import_lists')
            .insert({ name, contact_count: contact_count || 0 })
            .select()
            .single();

        if (error) return res.status(500).json({ error: error.message });
        if (data?.id) await upsertDedupStats(data.id);
        kickStatsRefresh([name], 'new list imported');
        res.json(data);
    } catch (err: any) {
        res.status(500).json({ error: err.message });
    }
});

// Dedup breakdown for a specific imported list. Returns the frozen-in-time
// snapshot captured at upload, including how many duplicates came from
// each existing source list. 404 if the list exists but has no stats row
// yet (e.g. imported before this feature shipped).
app.get('/api/import-lists/:id/dedup', async (req, res) => {
    const id = String(req.params?.id || '').trim();
    if (!id) return res.status(400).json({ error: 'id is required' });

    try {
        const { data, error } = await supabase
            .from('import_dedup_stats')
            .select('*')
            .eq('import_list_id', id)
            .maybeSingle();
        if (error) return res.status(500).json({ error: error.message });
        if (!data) return res.status(404).json({ error: 'No dedup stats recorded for this list.' });
        res.json(data);
    } catch (err: any) {
        res.status(500).json({ error: err.message });
    }
});

// Rename an import list and cascade the new name to every contact that
// references it. contacts.lead_list_name is a plain TEXT column, not a FK,
// so the rename has to touch both tables. Production lists run 50k–250k+
// rows, which trips PostgREST's 8s statement_timeout when we try to do
// the cascade through two separate REST UPDATEs — so the real work lives
// in `rename_import_list` (rename_import_list_rpc.sql), which raises the
// timeout and runs both updates inside a single transaction.
app.patch('/api/import-lists/:id', async (req, res) => {
    const id = String(req.params?.id || '').trim();
    const newName = String(req.body?.name || '').trim();
    if (!id) return res.status(400).json({ error: 'id is required' });
    if (!newName) return res.status(400).json({ error: 'name is required' });

    try {
        const { data: rpcData, error: rpcErr } = await supabase.rpc('rename_import_list', {
            p_id: id,
            p_new_name: newName,
        });

        if (!rpcErr) {
            const row = Array.isArray(rpcData) ? rpcData[0] : rpcData;
            await renameStatsCacheRow(row?.old_name ?? null, newName);
            return res.json({
                id,
                name: row?.new_name ?? newName,
                oldName: row?.old_name ?? null,
                contacts_updated: Number(row?.contacts_updated) || 0,
            });
        }

        // Surface the function's own validation errors with the right HTTP
        // status before falling back. PostgREST passes RAISE EXCEPTION as
        // `message` and the SQLSTATE as `code`.
        const msg = rpcErr.message || '';
        if (msg.startsWith('duplicate_list_name')) {
            return res.status(409).json({ error: `A list named "${newName}" already exists` });
        }
        if (msg.includes('not found')) {
            return res.status(404).json({ error: msg });
        }

        // Fallback for environments where the migration hasn't been applied
        // yet. This path is unsafe for big lists (statement_timeout) — the
        // RPC is the supported route. Logged so it's visible in deploys.
        const isMissingFn = (rpcErr as any).code === 'PGRST202' || /function .*rename_import_list/i.test(msg);
        if (!isMissingFn) {
            return res.status(500).json({ error: msg || 'Rename failed' });
        }
        console.warn('[import-lists] rename_import_list RPC unavailable — falling back to two-step update. Apply supabase/migrations/20260427_rename_import_list_rpc.sql to lift the timeout.');

        const { data: existing, error: fetchErr } = await supabase
            .from('import_lists')
            .select('id, name, contact_count, created_at')
            .eq('id', id)
            .single();
        if (fetchErr || !existing) {
            return res.status(404).json({ error: fetchErr?.message || 'List not found' });
        }
        const oldName = existing.name;
        if (oldName === newName) return res.json({ ...existing, oldName });

        const { data: clash } = await supabase
            .from('import_lists')
            .select('id')
            .eq('name', newName)
            .neq('id', id)
            .maybeSingle();
        if (clash) return res.status(409).json({ error: `A list named "${newName}" already exists` });

        const { error: updListErr } = await supabase
            .from('import_lists')
            .update({ name: newName })
            .eq('id', id);
        if (updListErr) return res.status(500).json({ error: updListErr.message });

        const { error: updContactsErr } = await supabase
            .from('contacts')
            .update({ lead_list_name: newName })
            .eq('lead_list_name', oldName);
        if (updContactsErr) {
            await supabase
                .from('import_lists')
                .update({ name: oldName })
                .eq('id', id);
            return res.status(500).json({ error: updContactsErr.message });
        }

        // Cascade to the denormalized copy on enrichments so the stats RPC
        // keeps reporting the renamed list. Soft-fail: if the enrichments
        // table hasn't been migrated yet (no lead_list_name column) we
        // skip silently — the stats RPC will fall back to the old join.
        const { error: updEnrichErr } = await supabase
            .from('enrichments')
            .update({ lead_list_name: newName })
            .eq('lead_list_name', oldName);
        if (updEnrichErr && !/column .*lead_list_name/i.test(updEnrichErr.message || '')) {
            console.warn(`[import-lists] enrichments rename cascade failed: ${updEnrichErr.message}`);
        }

        await renameStatsCacheRow(oldName, newName);
        res.json({ id, name: newName, oldName, contact_count: existing.contact_count, created_at: existing.created_at });
    } catch (err: any) {
        res.status(500).json({ error: err.message });
    }
});

// Manual "bucketed" override toggle. The derived flag (from
// bucketing_runs.list_names) stays authoritative; this sets the
// separate `manually_bucketed` column so a list shows the badge
// even if the run was done outside the in-app flow. Lists that
// are already bucketed via a real run aren't affected by toggling
// this flag — the OR in GET /api/import-lists keeps the badge
// regardless.
app.patch('/api/import-lists/:id/bucketed', async (req, res) => {
    const id = String(req.params?.id || '').trim();
    if (!id) return res.status(400).json({ error: 'id is required' });

    const value = req.body?.manually_bucketed;
    if (typeof value !== 'boolean') {
        return res.status(400).json({ error: 'manually_bucketed (boolean) is required' });
    }

    try {
        const { data, error } = await supabase
            .from('import_lists')
            .update({ manually_bucketed: value })
            .eq('id', id)
            .select('id, name, manually_bucketed')
            .single();

        if (error) return res.status(500).json({ error: error.message });
        if (!data) return res.status(404).json({ error: 'List not found' });

        res.json({ id: data.id, name: data.name, manually_bucketed: data.manually_bucketed });
    } catch (err: any) {
        res.status(500).json({ error: err.message });
    }
});

// List-deletion endpoints. The actual machinery is defined further down
// (alongside the export-jobs pattern, since both share the same on-disk
// registry directory). These endpoints just wire the kick-off and
// progress polling into the existing /api/import-lists/* surface.
//
// Why a background job: a 200k-row list takes 30–60s to drain in chunks,
// which is far longer than a typical browser tab will sit idle. If the
// user navigates or closes the tab mid-request, a synchronous endpoint
// just dies — leaving a partially-deleted list in the DB. The job-based
// version keeps running independently of the HTTP connection and is
// resumable on server restart (the loop is idempotent — each iteration
// re-queries by lead_list_name, so picking up after a crash just means
// the next page's "fetch contacts" returns whatever is left).
app.delete('/api/import-lists/:id', async (req, res) => {
    const id = String(req.params?.id || '').trim();
    if (!id) return res.status(400).json({ error: 'id is required' });

    // Reuse an existing in-flight job for the same list — clicking Delete
    // twice should attach to the running job, not start a parallel loop
    // that fights it for the same rows.
    const inflight = Array.from(deleteJobs.values()).find(j => j.listId === id && j.status === 'running');
    if (inflight) return res.status(202).json(inflight);

    const { data: list, error: listErr } = await supabase
        .from('import_lists')
        .select('id, name, contact_count')
        .eq('id', id)
        .single();
    if (listErr || !list) {
        return res.status(404).json({ error: listErr?.message || 'List not found' });
    }

    const job: DeleteJob = {
        id: crypto.randomUUID(),
        listId: list.id,
        listName: list.name,
        status: 'running',
        contactsTotal: list.contact_count || 0,
        contactsDeleted: 0,
        enrichmentsDeleted: 0,
        createdAt: new Date().toISOString(),
    };
    deleteJobs.set(job.id, job);
    scheduleDeletePersist();

    // Fire-and-forget — the response below hands the job id back so the
    // client can poll /api/delete-jobs for progress. Crashes inside the
    // worker are caught and reflected in job.status='failed'.
    runDeleteJob(job).catch(err => {
        console.error(`[Delete] Job ${job.id} crashed:`, err);
    });

    res.status(202).json(job);
});

// ============================================
// EXPORT JOBS — async CSV builder
//
// Problem: large lists (50k+) can take minutes to materialize. Streaming
// through the HTTP response racing a reverse-proxy idle timeout truncates
// the file. Instead, we build CSVs on disk in the background and hand the
// client a "is it ready?" / "download it" handoff so leaving the page is
// safe.
//
// Storage: `./exports/{jobId}.csv` + `./exports/jobs.json` registry.
// Retention: files older than 7 days are pruned hourly.
// Restart semantics: any job stuck in `building` at startup is marked
// `failed` (its partial file is unlinked) — the client can re-trigger.
// ============================================

const EXPORT_RETENTION_MS = 7 * 24 * 60 * 60 * 1000;
// EXPORTS_DIR can be overridden via env so the Render Persistent Disk
// can be mounted at any path (e.g. /var/data, /data) without requiring
// the mount path to match __dirname. If unset, defaults to ./exports
// next to the server, which only survives restarts when the disk is
// mounted there. Set EXPORTS_DIR=<disk mount path> in Render env vars.
const EXPORTS_DIR = process.env.EXPORTS_DIR || path.join(__dirname, 'exports');
const JOBS_REGISTRY_PATH = path.join(EXPORTS_DIR, 'jobs.json');

type ExportJobStatus = 'building' | 'ready' | 'failed';
interface ExportJob {
    id: string;
    listName: string;
    status: ExportJobStatus;
    rowCount: number;
    totalRows: number;
    createdAt: string;
    completedAt?: string;
    error?: string;
}

const exportJobs = new Map<string, ExportJob>();
let persistTimer: NodeJS.Timeout | null = null;

const schedulePersist = () => {
    if (persistTimer) return;
    persistTimer = setTimeout(async () => {
        persistTimer = null;
        try {
            const payload = JSON.stringify(Array.from(exportJobs.values()), null, 2);
            await fsp.writeFile(JOBS_REGISTRY_PATH, payload, 'utf-8');
        } catch (e) {
            console.error('[Export] Failed to persist jobs registry:', e);
        }
    }, 200);
};

async function loadExportJobs() {
    await fsp.mkdir(EXPORTS_DIR, { recursive: true });
    try {
        const raw = await fsp.readFile(JOBS_REGISTRY_PATH, 'utf-8');
        const arr: ExportJob[] = JSON.parse(raw);
        for (const j of arr) exportJobs.set(j.id, j);
    } catch {
        // Registry doesn't exist yet — first boot.
    }

    // Any job still "building" was interrupted by a restart — unlink its
    // partial file and mark failed so the client can retrigger.
    for (const j of exportJobs.values()) {
        if (j.status === 'building') {
            j.status = 'failed';
            j.error = 'Server restarted while building';
            await fsp.unlink(path.join(EXPORTS_DIR, `${j.id}.csv`)).catch(() => {});
        }
    }
    schedulePersist();
}

async function pruneExpiredExports() {
    const now = Date.now();
    let pruned = 0;
    for (const [id, job] of exportJobs) {
        const ref = new Date(job.completedAt || job.createdAt).getTime();
        if (now - ref > EXPORT_RETENTION_MS) {
            await fsp.unlink(path.join(EXPORTS_DIR, `${id}.csv`)).catch(() => {});
            exportJobs.delete(id);
            pruned++;
        }
    }
    if (pruned > 0) {
        console.log(`[Export] Pruned ${pruned} expired export(s).`);
        schedulePersist();
    }
}

const csvEscape = (v: unknown): string => {
    if (v === null || v === undefined) return '';
    const s = String(v).replace(/"/g, '""');
    return /[",\n\r]/.test(s) ? `"${s}"` : s;
};

async function buildExportCsv(job: ExportJob) {
    const contactCols = ['contact_id', 'email', 'first_name', 'last_name', 'company_website', 'lead_list_name'];
    const enrichmentCols = ['classification', 'confidence', 'cost', 'status', 'processed_at'];
    const headerCols = [...contactCols, ...enrichmentCols];
    const selectStr = `${contactCols.join(',')},enrichments(${enrichmentCols.join(',')})`;
    const filePath = path.join(EXPORTS_DIR, `${job.id}.csv`);

    const stream = fs.createWriteStream(filePath, { encoding: 'utf-8' });
    // Single shared error latch — writes reject against it if the stream
    // dies mid-flight. Attaching a fresh listener per write leaks handlers.
    let streamError: Error | null = null;
    stream.on('error', err => { streamError = err; });

    const write = (chunk: string): Promise<void> => new Promise((resolve, reject) => {
        if (streamError) return reject(streamError);
        if (stream.write(chunk)) resolve();
        else stream.once('drain', () => streamError ? reject(streamError) : resolve());
    });

    try {
        await write(headerCols.join(',') + '\n');

        // Adaptive paging: start large for throughput, halve on Postgres
        // statement_timeout (57014) — transient pooler contention can push a
        // 1000-row page past 8s. Halving usually succeeds on retry; after a
        // clean page we drift back up toward 1000 so steady-state stays fast.
        const MAX_PAGE = 1000;
        const MIN_PAGE = 100;
        let pageSize = MAX_PAGE;
        let lastId: string | null = null;

        while (true) {
            let data: any[] | null = null;
            let attempts = 0;
            while (true) {
                let query: any = supabase
                    .from('contacts')
                    .select(selectStr)
                    .eq('lead_list_name', job.listName)
                    .order('contact_id', { ascending: true })
                    .limit(pageSize);
                if (lastId) query = query.gt('contact_id', lastId);

                const { data: pageData, error } = await query;
                if (!error) { data = pageData; break; }

                const isTimeout = error.code === '57014';
                attempts++;
                if (!isTimeout || attempts >= 5 || pageSize <= MIN_PAGE) throw error;

                const nextPage = Math.max(MIN_PAGE, Math.floor(pageSize / 2));
                console.warn(`[Export] Job ${job.id} page timeout at size=${pageSize}; retrying at size=${nextPage}`);
                pageSize = nextPage;
                await new Promise(r => setTimeout(r, 500 * attempts));
            }
            if (!data || data.length === 0) break;

            for (const row of data) {
                const enr = Array.isArray(row.enrichments) ? row.enrichments[0] : row.enrichments;
                const line = headerCols.map(c =>
                    contactCols.includes(c) ? csvEscape(row[c]) : csvEscape(enr ? enr[c] : null)
                ).join(',');
                await write(line + '\n');
            }

            job.rowCount += data.length;
            schedulePersist();

            lastId = (data[data.length - 1] as any).contact_id;
            if (data.length < pageSize) break;

            // Recover toward MAX_PAGE after a clean fetch so one blip doesn't
            // trap the rest of the run at a tiny page size.
            if (pageSize < MAX_PAGE) pageSize = Math.min(MAX_PAGE, pageSize * 2);
        }

        await new Promise<void>((resolve, reject) => stream.end((err: any) => err ? reject(err) : resolve()));

        job.status = 'ready';
        job.completedAt = new Date().toISOString();
        schedulePersist();
        console.log(`[Export] Job ${job.id} ready: ${job.rowCount} rows for "${job.listName}"`);
    } catch (err: any) {
        console.error(`[Export] Job ${job.id} failed:`, err.message);
        job.status = 'failed';
        job.error = err.message;
        job.completedAt = new Date().toISOString();
        stream.destroy();
        await fsp.unlink(filePath).catch(() => {});
        schedulePersist();
    }
}

// Starts a new export job (or returns the existing ready/building one).
// Client polls /api/export-jobs to discover when it's ready.
app.post('/api/export-list/start', async (req, res) => {
    const name = String(req.body?.name || '').trim();
    if (!name) return res.status(400).json({ error: 'name is required' });

    // Reuse existing non-expired job for the same list, regardless of status:
    // ready → client downloads, building → client polls, failed → client
    // sees the error and retries explicitly.
    const existing = Array.from(exportJobs.values())
        .filter(j => j.listName === name)
        .sort((a, b) => (b.completedAt || b.createdAt).localeCompare(a.completedAt || a.createdAt))[0];
    if (existing && existing.status !== 'failed') {
        return res.json(existing);
    }

    // Get total row count for progress reporting.
    const { count } = await supabase
        .from('contacts')
        .select('contact_id', { count: 'estimated', head: true })
        .eq('lead_list_name', name);

    const job: ExportJob = {
        id: crypto.randomUUID(),
        listName: name,
        status: 'building',
        rowCount: 0,
        totalRows: count || 0,
        createdAt: new Date().toISOString()
    };
    exportJobs.set(job.id, job);
    schedulePersist();

    // Fire-and-forget the build. Errors land on the job record, not the
    // response — the client already has the job id from this 202.
    buildExportCsv(job).catch(err => {
        console.error('[Export] Unexpected build failure:', err);
    });

    res.status(202).json(job);
});

// Returns all export jobs so the modal can render button state per list.
// Clients filter by listName locally.
app.get('/api/export-jobs', (_req, res) => {
    res.json(Array.from(exportJobs.values()));
});

app.get('/api/export-list/download', (req, res) => {
    const id = String(req.query.id || '');
    const job = exportJobs.get(id);
    if (!job || job.status !== 'ready') {
        return res.status(404).json({ error: 'Export not ready' });
    }
    const filePath = path.join(EXPORTS_DIR, `${id}.csv`);
    if (!fs.existsSync(filePath)) {
        return res.status(404).json({ error: 'Export file missing' });
    }
    const safeFile = job.listName.replace(/[^a-z0-9-_]+/gi, '_');
    res.setHeader('Content-Type', 'text/csv; charset=utf-8');
    res.setHeader('Content-Disposition', `attachment; filename="${safeFile}.csv"`);
    fs.createReadStream(filePath).pipe(res);
});

// Remove a prepared CSV so the next export builds fresh. Used when a job
// is stuck, stale, or the user just wants to re-run with current data.
// Deleting a `building` job leaves its background builder running but
// orphaned — the job record is gone so the file-write will still finish,
// but nothing references it and the hourly sweep will prune it.
app.delete('/api/export-jobs/:id', async (req, res) => {
    const id = req.params.id;
    const job = exportJobs.get(id);
    if (!job) return res.status(404).json({ error: 'Job not found' });

    exportJobs.delete(id);
    await fsp.unlink(path.join(EXPORTS_DIR, `${id}.csv`)).catch(() => {});
    schedulePersist();
    res.json({ ok: true });
});

// ============================================
// DELETE JOBS — async list-deletion worker
//
// Mirrors the export-jobs pattern: in-memory Map + on-disk registry,
// debounced persistence, restart-resume. The deletion itself is the
// chunked enrichments→contacts→list_row flow that used to live inline
// on the DELETE /api/import-lists/:id endpoint.
//
// Resumability: each iteration of the worker re-queries `contacts WHERE
// lead_list_name = $1`, so an interrupted job picks up exactly where it
// left off — the page it was about to delete is the same page the next
// run sees. We don't checkpoint anything; the contacts table itself is
// the cursor. Persisted counters (contactsDeleted, enrichmentsDeleted)
// are only used for progress UI.
// ============================================

const DELETE_JOBS_REGISTRY = path.join(EXPORTS_DIR, 'delete-jobs.json');
// Keep finished jobs around for a day so the user can see the "done"
// state when they come back to the tab. After that they're noise.
const DELETE_RETENTION_MS = 24 * 60 * 60 * 1000;

type DeleteJobStatus = 'running' | 'done' | 'failed';
interface DeleteJob {
    id: string;
    listId: string;
    listName: string;
    status: DeleteJobStatus;
    contactsTotal: number;       // snapshotted at start; just for UI progress
    contactsDeleted: number;
    enrichmentsDeleted: number;
    createdAt: string;
    completedAt?: string;
    error?: string;
}

const deleteJobs = new Map<string, DeleteJob>();
let deletePersistTimer: NodeJS.Timeout | null = null;

const scheduleDeletePersist = () => {
    if (deletePersistTimer) return;
    deletePersistTimer = setTimeout(async () => {
        deletePersistTimer = null;
        try {
            const payload = JSON.stringify(Array.from(deleteJobs.values()), null, 2);
            await fsp.writeFile(DELETE_JOBS_REGISTRY, payload, 'utf-8');
        } catch (e) {
            console.error('[Delete] Failed to persist jobs registry:', e);
        }
    }, 200);
};

async function loadDeleteJobs() {
    await fsp.mkdir(EXPORTS_DIR, { recursive: true });
    try {
        const raw = await fsp.readFile(DELETE_JOBS_REGISTRY, 'utf-8');
        const arr: DeleteJob[] = JSON.parse(raw);
        for (const j of arr) deleteJobs.set(j.id, j);
    } catch {
        // First boot — registry doesn't exist yet.
    }

    // Resume any job that was mid-run when the server died. Unlike export
    // jobs (which write a partial file we have to throw away), deletion is
    // idempotent — the next page query just returns whatever's still in
    // the contacts table. Counters are reset to keep the progress bar
    // honest about the work this run is doing.
    for (const j of deleteJobs.values()) {
        if (j.status === 'running') {
            console.log(`[Delete] Resuming interrupted job ${j.id} for "${j.listName}"`);
            runDeleteJob(j).catch(err => console.error(`[Delete] Resumed job ${j.id} crashed:`, err));
        }
    }
    scheduleDeletePersist();
}

async function pruneExpiredDeleteJobs() {
    const now = Date.now();
    let pruned = 0;
    for (const [id, job] of deleteJobs) {
        if (job.status === 'running') continue;
        const ref = new Date(job.completedAt || job.createdAt).getTime();
        if (now - ref > DELETE_RETENTION_MS) {
            deleteJobs.delete(id);
            pruned++;
        }
    }
    if (pruned > 0) {
        scheduleDeletePersist();
    }
}

async function runDeleteJob(job: DeleteJob) {
    // PAGE_LIMIT > 1000 is now safe: the contact_id list never crosses
    // the wire as a URL parameter — the RPC scans contacts.lead_list_name
    // and DELETEs both tables atomically server-side. The previous
    // Node-side .in(ids) approach overflowed PostgREST's request-line
    // cap and 400'd before deleting a single row.
    const PAGE_LIMIT = 5000;
    try {
        while (true) {
            const { data, error } = await supabase
                .rpc('delete_import_list_page', {
                    p_list_name: job.listName,
                    p_limit: PAGE_LIMIT,
                });
            if (error) throw error;
            const row = (data || [])[0] || { contacts_deleted: 0, enrichments_deleted: 0 };
            const c = Number(row.contacts_deleted) || 0;
            const e = Number(row.enrichments_deleted) || 0;
            job.contactsDeleted += c;
            job.enrichmentsDeleted += e;
            scheduleDeletePersist();
            // Page returned no contacts → list is empty, exit the loop.
            // Also doubles as the defensive guard against an RLS-blocked
            // page silently returning zero.
            if (c === 0) break;
        }

        // List row goes last so a mid-flight failure leaves the entry
        // visible — the user can retry instead of being stuck with
        // orphaned contacts under a name that has no list to click.
        const { error: delListErr } = await supabase
            .from('import_lists')
            .delete()
            .eq('id', job.listId);
        if (delListErr) throw delListErr;

        job.status = 'done';
        job.completedAt = new Date().toISOString();
        scheduleDeletePersist();
        // Drop the stats snapshot for the vanished list right away —
        // otherwise the import_lists row is gone but a refresh-by-TTL
        // is what would eventually prune the cache entry.
        await renameStatsCacheRow(job.listName, null);
        addServerLog(`🗑️ Deleted list "${job.listName}": ${job.contactsDeleted.toLocaleString()} contacts, ${job.enrichmentsDeleted.toLocaleString()} enrichments.`, 'Sync', 'info');
    } catch (err: any) {
        job.status = 'failed';
        job.error = err.message || String(err);
        job.completedAt = new Date().toISOString();
        scheduleDeletePersist();
        console.error(`[Delete] Job ${job.id} for "${job.listName}" failed:`, err);
    }
}

// Polled by the client — same idea as /api/export-jobs.
app.get('/api/delete-jobs', (_req, res) => {
    res.json(Array.from(deleteJobs.values())
        .sort((a, b) => (b.createdAt).localeCompare(a.createdAt)));
});

// Clear a finished/failed job from the registry. Refused while running
// so the client can't accidentally orphan an in-flight worker (it would
// keep deleting from the DB but no record would exist to surface
// progress or completion).
app.delete('/api/delete-jobs/:id', (req, res) => {
    const id = String(req.params?.id || '');
    const job = deleteJobs.get(id);
    if (!job) return res.status(404).json({ error: 'Job not found' });
    if (job.status === 'running') return res.status(409).json({ error: 'Cannot clear a running job' });
    deleteJobs.delete(id);
    scheduleDeletePersist();
    res.json({ ok: true });
});

// ============================================
// BUCKETING — wider campaign-segment assignment
//
// Phase 1: discover identity/specialization taxonomy from enriched labels.
// Phase 2: route every selected contact using company-specific enrichment
// context, then roll up contact-level decisions into campaign buckets.
// Each run is its own campaign — same contact can land in different buckets
// across runs, history is preserved.
// ============================================

const bucketingLog = (msg: string, level: 'info' | 'warn' | 'error' = 'info') => {
    addServerLog(msg, 'Bucketing', level === 'info' ? 'info' : level);
};

// Build a per-run BucketingCtx that the bucketing service uses to emit
// live logs and progress. Logs are persisted to bucketing_run_logs and
// also relayed to the global pipeline_logs stream. Progress writes are
// throttled (one DB write per ~700ms) so tight loops don't spam Supabase.
// Purge partial bucketing data when a run is cancelled or fails. Without
// this, the bucket_industry_map / bucket_contact_map / bucket_assignments
// tables accumulate orphaned rows from cancelled runs. The cascade FK on
// bucketing_runs(id) only fires if the run row itself is deleted, but we
// keep the run row for history — so we delete the data tables explicitly.
//
// keepPhase1a=true (used when assignment fails / cancels but the
// taxonomy is still valid) preserves bucket_industry_map so a Resume
// doesn't have to re-tag. Default: wipe everything.
async function purgeBucketingRunData(runId: string, opts: { keepPhase1a?: boolean } = {}): Promise<void> {
    try {
        await supabase.from('bucket_assignments').delete().eq('bucketing_run_id', runId);
        await supabase.from('bucket_contact_map').delete().eq('bucketing_run_id', runId);
        if (!opts.keepPhase1a) {
            await supabase.from('bucket_industry_map').delete().eq('bucketing_run_id', runId);
        }
    } catch (err: any) {
        console.warn(`[Bucketing] purge for run ${runId} failed (non-fatal): ${err.message}`);
    }
}

// Per-run AbortController. /cancel calls .abort() on this in addition to
// flipping cancel_requested in the DB — that lets in-flight LLM fetches
// die in milliseconds instead of waiting up to 90 s for their own
// timeouts. We re-use the controller across calls to buildBucketingCtx
// for the same run so resume / re-trigger paths share the abort signal.
const runAbortControllers = new Map<string, AbortController>();

function getOrCreateRunAbortController(runId: string): AbortController {
    let ac = runAbortControllers.get(runId);
    if (!ac || ac.signal.aborted) {
        ac = new AbortController();
        runAbortControllers.set(runId, ac);
    }
    return ac;
}

// Build a structured failure payload for storage in
// bucketing_runs.error_message. The UI parses this as JSON and renders an
// expandable Details section; plain-text values (legacy or empty) still
// render as before. Reads the run's latest progress to capture which
// phase/step blew up — that context was previously lost.
async function buildErrorPayload(runId: string, err: any): Promise<string> {
    const message = (err?.message ? String(err.message) : String(err || 'Unknown error')).slice(0, 1000);
    const stack = err?.stack ? String(err.stack).slice(0, 4000) : null;
    let progress: any = null;
    try {
        const { data } = await supabase
            .from('bucketing_runs').select('progress').eq('id', runId).single();
        progress = data?.progress || null;
    } catch { /* progress is best-effort */ }
    const payload = {
        kind: 'bucketing_run_error',
        message,
        at: new Date().toISOString(),
        phase: progress?.phase || null,
        step: progress?.step || null,
        note: progress?.note || null,
        current: progress?.current ?? null,
        total: progress?.total ?? null,
        elapsed_seconds: progress?.elapsed_seconds ?? null,
        stack,
    };
    return JSON.stringify(payload);
}

function buildBucketingCtx(runId: string) {
    let lastWrite = 0;
    let pending: any = null;
    const startTime = Date.now();
    const phaseStartedAt = new Map<string, number>();
    const ac = getOrCreateRunAbortController(runId);

    // Sliding-window rate sample: keep timestamped progress points so we
    // can compute ETA from the last ~60s of throughput instead of the
    // naive "elapsed / current × remaining" formula. That formula
    // over-estimates badly during warm-up: at 1k/162k done in 100s of
    // (mostly warm-up) wall time it gave ETA=4h47m even when sustained
    // rate was 5× higher. Window-based ETA stabilises within a minute.
    type Sample = { phase: string; t: number; current: number; total: number };
    const samples: Sample[] = [];
    const SAMPLE_WINDOW_MS = 60_000;

    const flush = async () => {
        if (!pending) return;
        const snap = pending; pending = null;
        const now = Date.now();
        const elapsed = (now - (phaseStartedAt.get(snap.phase) || startTime)) / 1000;

        // Update the rolling sample window for this phase.
        if (typeof snap.current === 'number' && typeof snap.total === 'number' && snap.total > 0) {
            samples.push({ phase: snap.phase, t: now, current: snap.current, total: snap.total });
            // Drop samples older than window OR from a different phase.
            while (samples.length > 0 && (
                samples[0].phase !== snap.phase ||
                now - samples[0].t > SAMPLE_WINDOW_MS
            )) {
                samples.shift();
            }
        }

        const pct = (typeof snap.total === 'number' && snap.total > 0 && typeof snap.current === 'number')
            ? Math.min(100, Math.round((snap.current / snap.total) * 100))
            : null;

        // Window-based rate: items / second over the last sample window.
        // Falls back to overall rate if we don't have ≥2 samples yet.
        let rate_per_sec: number | null = null;
        let eta: number | null = null;
        if (typeof snap.current === 'number' && typeof snap.total === 'number' && snap.total > snap.current) {
            const remaining = snap.total - snap.current;
            if (samples.length >= 2) {
                const first = samples[0];
                const last = samples[samples.length - 1];
                const items = last.current - first.current;
                const secs = (last.t - first.t) / 1000;
                if (items > 0 && secs > 0) {
                    rate_per_sec = items / secs;
                    eta = Math.round(remaining / rate_per_sec);
                }
            }
            // Fallback to overall rate if window-rate isn't usable yet.
            if (eta === null && snap.current > 0 && elapsed > 1) {
                rate_per_sec = snap.current / elapsed;
                eta = Math.round((elapsed / snap.current) * remaining);
            }
        }

        try {
            await supabase.from('bucketing_runs').update({
                progress: {
                    ...snap,
                    pct,
                    eta_seconds: eta,
                    rate_per_sec: rate_per_sec === null ? null : Number(rate_per_sec.toFixed(2)),
                    elapsed_seconds: Math.round(elapsed),
                    updated_at: new Date().toISOString()
                }
            }).eq('id', runId);
        } catch (e) { /* swallow — progress is best-effort */ }
    };

    return {
        log: (msg: string, level: 'info' | 'warn' | 'error' | 'phase' = 'info') => {
            bucketingLog(msg, level === 'phase' ? 'info' : level);
            // Append to per-run log stream — fire-and-forget.
            supabase.from('bucketing_run_logs').insert({
                bucketing_run_id: runId,
                level,
                message: msg
            }).then(({ error }) => {
                if (error) console.warn('[bucketing_run_logs] write failed:', error.message);
            });
        },
        progress: (p: any) => {
            if (!phaseStartedAt.has(p.phase)) phaseStartedAt.set(p.phase, Date.now());
            pending = { ...(pending || {}), ...p };
            const now = Date.now();
            if (now - lastWrite < 700) return;
            lastWrite = now;
            flush();
        },
        // Polled at every phase boundary. Two paths to cancel:
        //   1. The in-process AbortController was already triggered by
        //      /cancel — instant, no DB round-trip.
        //   2. cancel_requested flipped in the DB (covers cross-process
        //      cancels, e.g. server restart between request and check).
        // Either way, throw BucketingCancelledError so the service unwinds.
        checkCancel: async () => {
            if (ac.signal.aborted) throw new BucketingCancelledError();
            const { data } = await supabase
                .from('bucketing_runs').select('cancel_requested').eq('id', runId).single();
            if (data?.cancel_requested) {
                if (!ac.signal.aborted) ac.abort();
                throw new BucketingCancelledError();
            }
        },
        abortSignal: ac.signal
    };
}

// Create a new run + fire taxonomy proposal in the background. The two
// rollup thresholds + preferred_library_ids are collected on the Phase 1b
// review screen (after the tagger has proposed a taxonomy), so /determine only
// needs the bare minimum. The two thresholds are seeded here with the team's
// defaults (sub-identity 1000, identity 100) rather than the DB column
// defaults (50 / 1); the user can still change them via PATCH /taxonomy
// before clicking Apply & Assign.
const DEFAULT_SUB_IDENTITY_MIN_VOLUME = 1000;
const DEFAULT_IDENTITY_MIN_VOLUME = 100;
app.post('/api/bucketing/determine', async (req, res) => {
    const { name, list_names, apply_identity_dq_cascade, phase1a_model } = req.body || {};
    if (!name || typeof name !== 'string') return res.status(400).json({ error: 'name is required' });
    if (!Array.isArray(list_names) || list_names.length === 0) {
        return res.status(400).json({ error: 'list_names must be a non-empty array' });
    }
    // Whitelist the model choice so callers can't sneak in arbitrary
    // strings; default to gpt-4.1-mini if missing/invalid.
    const ALLOWED_PHASE1A_MODELS = new Set(['gpt-4.1-mini', 'claude-haiku-4-5']);
    const phase1aModel = (typeof phase1a_model === 'string' && ALLOWED_PHASE1A_MODELS.has(phase1a_model))
        ? phase1a_model : 'gpt-4.1-mini';

    try {
        const { data, error } = await supabase.from('bucketing_runs').insert({
            name: name.trim(),
            list_names,
            apply_identity_dq_cascade: !!apply_identity_dq_cascade,
            taxonomy_model: phase1aModel,
            min_volume: DEFAULT_SUB_IDENTITY_MIN_VOLUME,
            identity_min_volume: DEFAULT_IDENTITY_MIN_VOLUME,
            status: 'taxonomy_pending'
        }).select().single();
        if (error) return res.status(500).json({ error: error.message });

        // Fire-and-forget taxonomy build. Errors land on the run row, not the
        // response — the client already has the run id from this 202.
        runTaxonomyProposal(supabase, data.id, buildBucketingCtx(data.id)).catch(async (err: any) => {
            const cancelled = err instanceof BucketingCancelledError;
            console.error(`[Bucketing] Taxonomy ${cancelled ? 'cancelled' : 'failed'} for ${data.id}:`, err);
            const errPayload = cancelled ? 'Cancelled by user' : await buildErrorPayload(data.id, err);
            await supabase.from('bucketing_runs').update({
                status: cancelled ? 'cancelled' : 'failed',
                cancel_requested: false,
                error_message: errPayload
            }).eq('id', data.id);
            // Purge partial Phase 1a state on cancel/failure so a Resume
            // starts clean and no orphan rows accumulate in the DB.
            await purgeBucketingRunData(data.id);
        });

        res.status(202).json(data);
    } catch (err: any) {
        res.status(500).json({ error: err.message });
    }
});

app.get('/api/bucketing/runs', async (_req, res) => {
    try {
        const { data, error } = await supabase
            .from('bucketing_runs')
            .select('id,name,list_names,min_volume,status,total_contacts,assigned_contacts,cost_usd,quality_warnings,created_at,taxonomy_completed_at,assignment_completed_at,error_message')
            .order('created_at', { ascending: false });
        if (error) return res.status(500).json({ error: error.message });
        res.json({ runs: data || [] });
    } catch (err: any) {
        res.status(500).json({ error: err.message });
    }
});

app.get('/api/bucketing/runs/:id', async (req, res) => {
    const id = req.params.id;
    try {
        const { data: run, error } = await supabase
            .from('bucketing_runs').select('*').eq('id', id).single();
        if (error) return res.status(404).json({ error: error.message });

        // Per-bucket contact counts. For taxonomy_ready: counts come from the
        // map (predicted size). For completed: counts come from actual
        // assignments table. Both via RPC for one query each.
        let bucketCounts: any[] = [];
        let sectorMix: any[] = [];
        let generalBreakdown: any[] = [];
        if (run.status === 'completed' || run.status === 'assigning') {
            const { data: counts } = await supabase
                .rpc('get_bucket_assignment_counts', { p_run_id: id });
            bucketCounts = counts || [];

            // Sector_focus distribution per bucket — drives the "served sectors"
            // chip on Results. SQL-aggregated to dodge PostgREST's 1000-row cap.
            const { data: smix } = await supabase
                .rpc('get_bucket_sector_mix', { p_run_id: id });
            sectorMix = (smix || []) as any[];

            const { data: gmix } = await supabase
                .rpc('get_bucket_general_breakdown', { p_run_id: id });
            generalBreakdown = (gmix || []) as any[];
        } else if (run.status === 'taxonomy_ready') {
            const { data: counts } = await supabase
                .rpc('get_bucket_map_counts', { p_run_id: id });
            bucketCounts = counts || [];
        }

        res.json({ run, bucket_counts: bucketCounts, sector_mix: sectorMix, general_breakdown: generalBreakdown });
    } catch (err: any) {
        res.status(500).json({ error: err.message });
    }
});

// Apply user edits (rename / drop / add / thresholds /
// preferred_library_ids) to the proposed taxonomy.
app.patch('/api/bucketing/runs/:id/taxonomy', async (req, res) => {
    const id = req.params.id;
    const { keep, rename, add, min_volume, identity_min_volume, preferred_library_ids } = req.body || {};
    try {
        await applyTaxonomyEdits(supabase, id, { keep, rename, add, min_volume, identity_min_volume, preferred_library_ids }, buildBucketingCtx(id));
        const { data: run } = await supabase
            .from('bucketing_runs').select('*').eq('id', id).single();
        const { data: counts } = await supabase
            .rpc('get_bucket_map_counts', { p_run_id: id });
        res.json({ run, bucket_counts: counts || [] });
    } catch (err: any) {
        res.status(500).json({ error: err.message });
    }
});

// Kick off Phase 2 in the background.
app.post('/api/bucketing/runs/:id/assign', async (req, res) => {
    const id = req.params.id;
    try {
        const { data: run, error } = await supabase
            .from('bucketing_runs').select('*').eq('id', id).single();
        if (error || !run) return res.status(404).json({ error: error?.message || 'Run not found' });
        if (run.status === 'assigning') {
            return res.status(409).json({ error: 'Assignment already in progress' });
        }
        if (run.status !== 'taxonomy_ready' && run.status !== 'completed') {
            return res.status(400).json({ error: `Cannot assign from status: ${run.status}` });
        }

        // Flip status BEFORE returning so the client's next refresh sees
        // 'assigning' and renders the live progress panel. Without this,
        // runAssignment() flips status as its first step but that races
        // with the client's refresh after the 202 — UI stayed stuck on
        // the Review screen for the entire Phase 1b run.
        await supabase.from('bucketing_runs').update({
            status: 'assigning',
            cancel_requested: false,
            progress: {
                phase: 'phase1b',
                step: 'starting',
                note: 'Starting Phase 1b…',
                pct: null,
                eta_seconds: null,
                elapsed_seconds: 0,
                updated_at: new Date().toISOString()
            }
        }).eq('id', id);
        runAssignment(supabase, id, buildBucketingCtx(id)).catch(async (err: any) => {
            const cancelled = err instanceof BucketingCancelledError;
            console.error(`[Bucketing] Assignment ${cancelled ? 'cancelled' : 'failed'} for ${id}:`, err);
            const errPayload = cancelled ? 'Cancelled by user' : await buildErrorPayload(id, err);
            await supabase.from('bucketing_runs').update({
                status: cancelled ? 'cancelled' : 'failed',
                cancel_requested: false,
                error_message: errPayload
            }).eq('id', id);
            // Purge partial Phase 1b state. The taxonomy_proposal /
            // bucket_industry_map are Phase 1a artefacts and stay so the
            // user can re-launch assignment without re-tagging.
            await purgeBucketingRunData(id, { keepPhase1a: true });
        });

        res.status(202).json({ ok: true, id });
    } catch (err: any) {
        res.status(500).json({ error: err.message });
    }
});

// Re-open a completed run for Phase 1b tweaking. Flips status from
// 'completed' back to 'taxonomy_ready' without touching bucket_industry_map,
// bucket_library_run_links, or any Phase 1b artefacts. The UI's Re-run
// Phase 1b button calls this so the user lands back on BucketingReview
// (the config screen with sub-identity / identity min-volume + library
// selection) and can adjust before clicking Apply & Assign. The Apply &
// Assign click then POSTs /assign, which is what actually wipes
// bucket_contact_map + bucket_assignments and re-routes.
app.post('/api/bucketing/runs/:id/reopen-for-phase1b', async (req, res) => {
    const id = req.params.id;
    try {
        const { data: run, error } = await supabase
            .from('bucketing_runs').select('status').eq('id', id).single();
        if (error || !run) return res.status(404).json({ error: error?.message || 'Run not found' });
        if (run.status !== 'completed') {
            return res.status(400).json({ error: `Cannot reopen from status: ${run.status}` });
        }
        await supabase.from('bucketing_runs').update({ status: 'taxonomy_ready' }).eq('id', id);
        res.json({ ok: true, id });
    } catch (err: any) {
        res.status(500).json({ error: err.message });
    }
});

// Recalculate the run's taxonomy against the now-current library. Triggered
// from the Review screen after the user accepts AI-proposed taxonomy
// additions (manually or via Apply selected / Accept all). Synchronous
// because the caller polls for refresh anyway — typically 5-30 s depending
// on how many proposed-new entries remain. Returns the merge stats so the
// UI can surface "5 sub-identity merges, 1 identity dropped" feedback.
// The synchronous bucketing endpoints (recalculate / finalize-taxonomy /
// assign-buckets) used to report failure only in the HTTP response. The UI
// showed a transient toast and a page reload lost it completely, so a
// finalize that blew up left no trace anywhere — the run still read
// 'taxonomy_ready' with an empty log. These run from 'taxonomy_ready' and
// leave the run usable, so flipping status='failed' would be wrong;
// appending to the per-run log is the honest record. Same ctx the worker
// paths log through, so it lands in bucketing_run_logs and renders in the
// run's log panel after a reload.
async function runSyncBucketingStep(
    label: string,
    id: string,
    res: any,
    work: (ctx: ReturnType<typeof buildBucketingCtx>) => Promise<any>
) {
    const ctx = buildBucketingCtx(id);
    try {
        const result = await work(ctx);
        res.json({ ok: true, ...result });
    } catch (err: any) {
        ctx.log(`[${label} ${id}] failed: ${err?.message || err}`, 'error');
        res.status(400).json({ error: err.message });
    }
}

app.post('/api/bucketing/runs/:id/recalculate', async (req, res) => {
    const id = req.params.id;
    await runSyncBucketingStep('Recalculate', id, res,
        ctx => recalculateTaxonomyWithLibrary(supabase, id, ctx));
});

// Finalize: re-tag every still-orphan row (is_new_*=true) using a
// library-constrained LLM pass. After this returns, no row is flagged
// is_new_* anymore — every contact's tag is either a canonical library
// entry or null (→ General). Synchronous; cost scales with number of
// orphans, typically a few cents.
app.post('/api/bucketing/runs/:id/finalize-taxonomy', async (req, res) => {
    const id = req.params.id;
    await runSyncBucketingStep('Finalize', id, res,
        ctx => finalizeTaxonomyAgainstLibrary(supabase, id, ctx));
});

// Bucket Assignment: separate from taxonomy tagging. For each Phase 1a
// row, the LLM picks a bucket from bucket_library or proposes a new one
// with a primary_identity. Writes assigned_bucket_name +
// assigned_bucket_primary_identity + is_new_bucket back to
// bucket_industry_map. Synchronous; cost scales with the number of
// distinct industries (typically a few cents per thousand).
app.post('/api/bucketing/runs/:id/assign-buckets', async (req, res) => {
    const id = req.params.id;
    await runSyncBucketingStep('BucketAssign', id, res,
        ctx => runBucketAssignment(supabase, id, ctx));
});

// Diagnostic: read-only summary of what Phase 1a actually persisted for
// this run. Surfaces the silent-failure mode where the LLM tagger
// returned all-null sub_identity values (the May 8 prompt-key bug):
// total_rows but with_sub_identity=0 means the run is salvageable only
// by re-tagging from scratch.
app.get('/api/bucketing/runs/:id/phase1a-stats', async (req, res) => {
    const id = req.params.id;
    try {
        const PAGE = 1000;
        let total = 0;
        let withIdentity = 0;
        let withSubIdentity = 0;
        let withSector = 0;
        let llmRows = 0;
        let dqPassthrough = 0;
        let needsQa = 0;
        // LLM rows whose batch failed open: no tags, headed for General.
        let taggingErrorRows = 0;
        const identityCounts = new Map<string, number>();
        const sampleNullSub: Array<{ industry_string: string; primary_identity: string | null; llm_reason: string | null }> = [];

        for (let off = 0; off < 200_000; off += PAGE) {
            const { data, error } = await supabase
                .from('bucket_industry_map')
                .select('industry_string,primary_identity,sub_identity,sector,source,is_disqualified,needs_qa,llm_reason')
                .eq('bucketing_run_id', id)
                .range(off, off + PAGE - 1);
            if (error) return res.status(500).json({ error: error.message });
            const rows = (data || []) as any[];
            for (const r of rows) {
                total++;
                if (r.source === 'llm_phase1a') llmRows++;
                if (r.source === 'general_passthrough') dqPassthrough++;
                if (r.needs_qa) needsQa++;
                if (r.source === 'llm_phase1a' && /^(tagging_error|parse_empty):/.test(r.llm_reason || '')) taggingErrorRows++;
                if (r.primary_identity) {
                    withIdentity++;
                    identityCounts.set(r.primary_identity, (identityCounts.get(r.primary_identity) || 0) + 1);
                }
                if (r.sub_identity) withSubIdentity++;
                if (r.sector) withSector++;
                if (r.source === 'llm_phase1a' && !r.sub_identity && r.primary_identity && sampleNullSub.length < 5) {
                    sampleNullSub.push({
                        industry_string: r.industry_string,
                        primary_identity: r.primary_identity,
                        llm_reason: (r.llm_reason || '').slice(0, 200) || null
                    });
                }
            }
            if (rows.length < PAGE) break;
        }

        const identity_distribution = Array.from(identityCounts.entries())
            .map(([identity, count]) => ({ identity, industry_count: count }))
            .sort((a, b) => b.industry_count - a.industry_count);

        // The "stale prompt" diagnosis: a run has all-null sub_identity
        // but committed identities. New runs after May 9 prompt fix won't
        // hit this; pre-fix runs (May 8 22:25 Mar 11 M&A) all do.
        const all_null_sub_identity = llmRows > 0 && withSubIdentity === 0;

        res.json({
            total_rows: total,
            llm_rows: llmRows,
            dq_passthrough_rows: dqPassthrough,
            needs_qa_rows: needsQa,
            tagging_error_rows: taggingErrorRows,
            with_identity: withIdentity,
            with_sub_identity: withSubIdentity,
            with_sector: withSector,
            distinct_identities: identityCounts.size,
            identity_distribution,
            sample_null_sub_identity: sampleNullSub,
            all_null_sub_identity
        });
    } catch (err: any) {
        res.status(500).json({ error: err.message });
    }
});

// Per-proposed-tag contact counts for the AI-Proposed panel. The UI
// renders each proposed identity / sub-identity / sector with a "N
// contacts" badge so the user can decide accept-or-route-to-General
// against the real number, not just the per-industry usage count.
app.get('/api/bucketing/runs/:id/proposed-counts', async (req, res) => {
    const id = req.params.id;
    try {
        const { data, error } = await supabase.rpc('get_proposed_tag_contact_counts', { p_run_id: id });
        if (error) return res.status(500).json({ error: error.message });
        res.json({ proposals: data || [] });
    } catch (err: any) {
        res.status(500).json({ error: err.message });
    }
});

// Coverage summary for a run — single RPC that reports how many of the
// 293k contacts are represented at each stage. Powers the "Phase 1a
// coverage" panel in BucketingDetail so the user can pick a rollup
// threshold against real numbers instead of the partial counts visible
// in the discovered-buckets view (which only sees JOIN-matched rows).
app.get('/api/bucketing/runs/:id/coverage', async (req, res) => {
    const id = req.params.id;
    try {
        const { data, error } = await supabase.rpc('get_run_coverage_summary', { p_run_id: id });
        if (error) return res.status(500).json({ error: error.message });
        res.json(data || {});
    } catch (err: any) {
        res.status(500).json({ error: err.message });
    }
});

// Single-industry pressure test for the Phase 1a tagger. Hits the same
// prompt + parser used in production so a regression in either layer
// (LLM returning the wrong key, parser dropping a value, snapshot empty,
// etc.) shows up in one curl. Returns raw + parsed side by side.
app.post('/api/bucketing/debug/test-tag', async (req, res) => {
    try {
        const { industry, sample_companies, model } = req.body || {};
        if (!industry || typeof industry !== 'string') {
            return res.status(400).json({ error: 'industry (string) required' });
        }
        const samples = Array.isArray(sample_companies) ? sample_companies.filter((s: any) => typeof s === 'string') : [];
        const m = (typeof model === 'string' && model) ? model : 'gpt-4.1-mini';
        const result = await debugTagSingleIndustry(supabase, industry.trim(), samples, m, buildBucketingCtx('debug'));
        res.json(result);
    } catch (err: any) {
        res.status(500).json({ error: err.message });
    }
});

// Re-run Phase 1a on an existing run. Body { mode }:
//   'all' (default) — re-tag every industry and overwrite its map row
//                     (the "Re-tag Phase 1a" button).
//   'failed'        — re-tag only industries whose batch failed open
//                     (tagging_error / parse_empty rows), which costs cents
//                     instead of a full run.
// Rows are upserted on the (run_id, industry_string) PK, so this is safe
// to fire on any taxonomy_ready / completed / failed run.
app.post('/api/bucketing/runs/:id/retag-phase1a', async (req, res) => {
    const id = req.params.id;
    const mode: 'all' | 'failed' = req.body?.mode === 'failed' ? 'failed' : 'all';
    try {
        const { data: run, error } = await supabase
            .from('bucketing_runs').select('status').eq('id', id).single();
        if (error || !run) return res.status(404).json({ error: error?.message || 'Run not found' });
        if (run.status !== 'taxonomy_ready' && run.status !== 'completed' && run.status !== 'failed') {
            return res.status(400).json({ error: `Cannot re-tag from status "${run.status}"` });
        }

        await supabase.from('bucketing_runs').update({
            status: 'taxonomy_pending',
            cancel_requested: false,
            error_message: null
        }).eq('id', id);

        const ctx = buildBucketingCtx(id);
        // Fire-and-forget. The worker handles its own error state — same
        // pattern as the initial run dispatch in /determine.
        runTaxonomyProposal(supabase, id, ctx, { retag: mode }).catch(async (err: any) => {
            const cancelled = err instanceof BucketingCancelledError;
            console.error(`[Bucketing] Re-tag Phase 1a (${mode}) ${cancelled ? 'cancelled' : 'failed'} for ${id}:`, err);
            await supabase.from('bucketing_runs').update({
                status: cancelled ? 'cancelled' : 'failed',
                cancel_requested: false,
                error_message: cancelled ? 'Cancelled by user' : (err.message?.slice(0, 1000) || String(err))
            }).eq('id', id);
        });

        res.status(202).json({ ok: true, retag_started: true, mode });
    } catch (err: any) {
        res.status(500).json({ error: err.message });
    }
});

// Returns the unique AI-proposed buckets that aren't yet in
// bucket_library (is_new_bucket=true rows from this run), grouped for
// the AI-Proposed Buckets panel. Counts how many industries propose
// each bucket so the user can prioritize accepts.
app.get('/api/bucketing/runs/:id/proposed-buckets', async (req, res) => {
    const id = req.params.id;
    try {
        const all: any[] = [];
        const PAGE = 1000;
        for (let off = 0; off < 200_000; off += PAGE) {
            const { data, error } = await supabase
                .from('bucket_industry_map')
                .select('industry_string,assigned_bucket_name,assigned_bucket_primary_identity,bucket_assignment_reason,bucket_assignment_confidence')
                .eq('bucketing_run_id', id)
                .eq('is_new_bucket', true)
                .range(off, off + PAGE - 1);
            if (error) return res.status(500).json({ error: error.message });
            const rows = (data || []) as any[];
            all.push(...rows);
            if (rows.length < PAGE) break;
        }
        // Group by (bucket_name, primary_identity); count industries +
        // collect a couple of sample industry strings for the panel hint.
        const byKey = new Map<string, { name: string; parent: string; count: number; samples: string[]; reasons: string[] }>();
        for (const r of all) {
            if (!r.assigned_bucket_name) continue;
            const key = `${r.assigned_bucket_primary_identity || ''}::${r.assigned_bucket_name}`;
            if (!byKey.has(key)) {
                byKey.set(key, {
                    name: r.assigned_bucket_name,
                    parent: r.assigned_bucket_primary_identity || '',
                    count: 0,
                    samples: [],
                    reasons: []
                });
            }
            const ent = byKey.get(key)!;
            ent.count++;
            if (ent.samples.length < 3 && r.industry_string) ent.samples.push(r.industry_string);
            if (ent.reasons.length < 1 && r.bucket_assignment_reason) ent.reasons.push(r.bucket_assignment_reason);
        }
        const buckets = Array.from(byKey.values())
            .sort((a, b) => b.count - a.count);
        res.json({ buckets });
    } catch (err: any) {
        res.status(500).json({ error: err.message });
    }
});

// Per-bucket contact counts (using assigned_bucket_name) for the new
// Discovered Buckets panel. Mirrors get_bucket_map_counts but groups
// by the assignment, not by the synthesized rollup.
app.get('/api/bucketing/runs/:id/discovered-buckets', async (req, res) => {
    try {
        const { data, error } = await supabase.rpc('get_assigned_bucket_counts', { p_run_id: req.params.id });
        if (error) return res.status(500).json({ error: error.message });
        res.json({ buckets: data || [] });
    } catch (err: any) {
        res.status(500).json({ error: err.message });
    }
});

// Stop / cancel a running bucketing job.
//
// First click: flip cancel_requested + fire the per-run AbortController
// so any in-flight LLM fetches abort in milliseconds. The worker's next
// checkCancel throws BucketingCancelledError → the run lands at
// status='cancelled'.
//
// Second click (force): if the run is still 'taxonomy_pending' /
// 'assigning' AND cancel_requested has been true for >2 minutes, the
// worker is stuck (process dead, network black-hole, etc.) — flip
// status='cancelled' directly so the user can move on.
app.post('/api/bucketing/runs/:id/cancel', async (req, res) => {
    const id = req.params.id;
    try {
        const { data: run } = await supabase
            .from('bucketing_runs').select('status,cancel_requested,progress').eq('id', id).single();
        if (!run) return res.status(404).json({ error: 'Run not found' });
        if (run.status !== 'taxonomy_pending' && run.status !== 'assigning') {
            return res.status(400).json({ error: `Cannot cancel from status: ${run.status}` });
        }

        // Force-cancel path: cancel_requested has been set for >2 min and
        // status hasn't moved off 'assigning' / 'taxonomy_pending' → worker
        // is stuck. Flip status directly so the UI unblocks.
        const updatedAt = run.progress?.updated_at ? new Date(run.progress.updated_at).getTime() : 0;
        const stallSeconds = updatedAt > 0 ? (Date.now() - updatedAt) / 1000 : 0;
        const forced = !!run.cancel_requested && stallSeconds > 120;

        if (forced) {
            await supabase.from('bucketing_runs').update({
                status: 'cancelled',
                cancel_requested: false,
                error_message: 'Force-cancelled by user (worker appeared stuck — no progress for >2 min)'
            }).eq('id', id);
            // Also abort any AbortController that may still be hanging around
            // — cheap insurance even if the worker is already dead.
            runAbortControllers.get(id)?.abort();
            runAbortControllers.delete(id);
            // And cancel the statement itself. This is the case that most
            // needs it: "no progress for >2 min" is exactly what a rollup
            // grinding away inside Postgres looks like from out here.
            const forcedCancelled = await cancelHeavyStatements(id);
            return res.json({ ok: true, forced: true, statementsCancelled: forcedCancelled });
        }

        await supabase.from('bucketing_runs')
            .update({ cancel_requested: true })
            .eq('id', id);
        // Fire the in-process abort so in-flight fetches die immediately.
        // Without this the worker waits up to 90 s for the next OpenAI
        // timeout before the cancel takes effect.
        runAbortControllers.get(id)?.abort();
        // The AbortController only reaches LLM fetches. A heavy RPC already
        // handed to Postgres keeps running regardless of what this process
        // does, so cancel it explicitly — otherwise "Stop" leaves a rollup
        // grinding invisibly and the user's restart stacks a second one on
        // top of it (observed three-deep on run 7258e616).
        const statementsCancelled = await cancelHeavyStatements(id);
        res.json({ ok: true, statementsCancelled });
    } catch (err: any) {
        res.status(500).json({ error: err.message });
    }
});

// Resume a cancelled run. If the cancel happened during Phase 1a, retrigger
// runTaxonomyProposal (always fresh — Phase 1a is fast enough to redo).
// If during Phase 1b, retrigger runAssignment with resume=true so the
// streaming routing picks up after the last chunk persisted to
// bucket_contact_map instead of re-routing every contact from id 0.
app.post('/api/bucketing/runs/:id/resume', async (req, res) => {
    const id = req.params.id;
    try {
        const { data: run, error } = await supabase
            .from('bucketing_runs').select('*').eq('id', id).single();
        if (error || !run) return res.status(404).json({ error: error?.message || 'Run not found' });
        // Allow resume from cancelled, failed, OR stalled non-terminal states
        // (taxonomy_pending / assigning). The Phase 1a tagger is idempotent
        // — it skips industries already in bucket_industry_map — so resuming
        // after a server restart or OOM costs nothing for already-paid LLM
        // work. Phase 1b is now deterministic SQL, so resuming there just
        // re-runs the rollup in seconds.
        const resumable = new Set(['cancelled', 'failed', 'taxonomy_pending', 'assigning']);
        if (!resumable.has(run.status)) {
            return res.status(400).json({ error: `Cannot resume from status: ${run.status}` });
        }

        // Decide which phase to resume from. If a taxonomy_proposal already
        // exists, Phase 1a finished; resume Phase 1b. Otherwise restart 1a.
        const resumePhase: 'phase1a' | 'phase1b' = run.taxonomy_proposal ? 'phase1b' : 'phase1a';

        await supabase.from('bucketing_runs').update({
            cancel_requested: false,
            error_message: null,
            status: resumePhase === 'phase1a' ? 'taxonomy_pending' : 'assigning'
        }).eq('id', id);

        const ctx = buildBucketingCtx(id);
        const fn = resumePhase === 'phase1a'
            ? () => runTaxonomyProposal(supabase, id, ctx)
            : () => runAssignment(supabase, id, ctx, { resume: true });

        fn().catch(async (err: any) => {
            const cancelled = err instanceof BucketingCancelledError;
            console.error(`[Bucketing] Resumed ${resumePhase} ${cancelled ? 'cancelled' : 'failed'} for ${id}:`, err);
            const errPayload = cancelled ? 'Cancelled by user' : await buildErrorPayload(id, err);
            await supabase.from('bucketing_runs').update({
                status: cancelled ? 'cancelled' : 'failed',
                cancel_requested: false,
                error_message: errPayload
            }).eq('id', id);
        });

        res.status(202).json({ ok: true, resumed: resumePhase });
    } catch (err: any) {
        res.status(500).json({ error: err.message });
    }
});

// Live log stream for a run. UI passes ?since=<last_id> to get only new
// rows since the previous poll. Returns up to 500 entries per call.
app.get('/api/bucketing/runs/:id/logs', async (req, res) => {
    const id = req.params.id;
    const sinceParam = req.query.since ? Number(req.query.since) : 0;
    const since = Number.isFinite(sinceParam) ? sinceParam : 0;
    try {
        const { data, error } = await supabase
            .from('bucketing_run_logs')
            .select('id,timestamp,level,message')
            .eq('bucketing_run_id', id)
            .gt('id', since)
            .order('id', { ascending: true })
            .limit(500);
        if (error) return res.status(500).json({ error: error.message });
        res.json({ logs: data || [] });
    } catch (err: any) {
        res.status(500).json({ error: err.message });
    }
});

// Paginated assignments for a run, optionally filtered by bucket.
app.get('/api/bucketing/runs/:id/contacts', async (req, res) => {
    const id = req.params.id;
    const bucket = req.query.bucket ? String(req.query.bucket) : null;
    const page = Math.max(1, parseInt(String(req.query.page || '1'), 10));
    const pageSize = Math.min(500, Math.max(10, parseInt(String(req.query.pageSize || '100'), 10)));

    try {
        // No FK between bucket_assignments and contacts, so we can't use
        // PostgREST's embed syntax. Fetch the assignment page first, then
        // hydrate contact fields via a second IN-list query.
        let q: any = supabase.from('bucket_assignments')
            .select('contact_id,bucket_name,bucket_leaf,bucket_ancestor,bucket_root,primary_identity,sub_identity,sector,canonical_classification,bucket_reason,pre_rollup_bucket_name,rollup_level,general_reason,reasons,is_generic,is_disqualified,source,confidence,identity_confidence,sub_identity_confidence,sector_confidence,assigned_at', { count: 'estimated' })
            .eq('bucketing_run_id', id);
        if (bucket) q = q.eq('bucket_name', bucket);
        q = q.order('assigned_at', { ascending: true })
            .range((page - 1) * pageSize, page * pageSize - 1);
        const { data: assigns, count, error } = await q;
        if (error) return res.status(500).json({ error: error.message });

        const ids = (assigns || []).map((r: any) => r.contact_id);
        let contactMap = new Map<string, any>();
        const classificationMap = new Map<string, string>();
        if (ids.length > 0) {
            const { data: cs, error: cErr } = await supabase
                .from('contacts')
                .select('contact_id,email,first_name,last_name,company_name,company_website,industry,lead_list_name')
                .in('contact_id', ids);
            if (cErr) return res.status(500).json({ error: cErr.message });
            for (const c of (cs || []) as any[]) contactMap.set(c.contact_id, c);

            // Hydrate the AI classification separately. contacts.industry is now
            // the RAW imported value (no longer overwritten by enrichment), so
            // the per-bucket export's classification_text must come from
            // enrichments.classification, falling back to raw industry only when
            // a contact is unenriched. Chunk the IN-list at 200 to stay under
            // PostgREST URL length caps (mirrors the taxonomy-contacts endpoint).
            for (let i = 0; i < ids.length; i += 200) {
                const slice = ids.slice(i, i + 200);
                const { data: edata, error: eErr } = await supabase
                    .from('enrichments')
                    .select('contact_id,classification')
                    .in('contact_id', slice);
                if (eErr) return res.status(500).json({ error: eErr.message });
                for (const e of (edata || []) as any[]) {
                    if (e.classification) classificationMap.set(e.contact_id, e.classification);
                }
            }
        }

        const data = (assigns || []).map((r: any) => {
            const contact = contactMap.get(r.contact_id) || null;
            return {
                ...r,
                contacts: contact
                    ? { ...contact, classification: classificationMap.get(r.contact_id) ?? contact.industry ?? null }
                    : null,
            };
        });
        res.json({ data, count: count || 0, page, pageSize });
    } catch (err: any) {
        res.status(500).json({ error: err.message });
    }
});

// Per-contact view of Phase 1a taxonomy. Available as soon as a run reaches
// taxonomy_ready, so the user can export and ship 1a output without ever
// running Phase 1b. Joins contacts × enrichments × bucket_industry_map on
// industry_string (the same key Phase 1b uses to count). Keyset-paginated by
// contact_id; the client repeatedly bumps `cursor` until has_more=false.
app.get('/api/bucketing/runs/:id/taxonomy-contacts', async (req, res) => {
    const id = req.params.id;
    const cursor = req.query.cursor ? String(req.query.cursor) : null;
    const limit = Math.min(2000, Math.max(50, parseInt(String(req.query.limit || '1000'), 10)));

    try {
        const { data: run, error: runErr } = await supabase
            .from('bucketing_runs').select('list_names,status').eq('id', id).single();
        if (runErr || !run) return res.status(404).json({ error: runErr?.message || 'Run not found' });
        const listNames: string[] = Array.isArray(run.list_names) ? run.list_names : [];
        if (listNames.length === 0) return res.json({ data: [], next_cursor: null, has_more: false });

        // Page contacts (keyset) for this run's selected lists. Order by
        // contact_id matches the existing Phase 1b chunk pattern.
        // .range() (not .limit()) — PostgREST default db-max-rows cap is
        // 1000, so .limit(2000) would silently return 1000 rows.
        let cq: any = supabase.from('contacts')
            .select('contact_id,email,first_name,last_name,company_name,company_website,industry,lead_list_name')
            .in('lead_list_name', listNames)
            .order('contact_id', { ascending: true })
            .range(0, limit - 1);
        if (cursor) cq = cq.gt('contact_id', cursor);
        const { data: contacts, error: cErr } = await cq;
        if (cErr) return res.status(500).json({ error: cErr.message });
        const page = (contacts || []) as any[];
        if (page.length === 0) return res.json({ data: [], next_cursor: null, has_more: false });

        // Hydrate enrichments for this page (mirrors fetchContactsChunk's
        // ENRICHMENT_BATCH_SIZE=200 to keep the IN-list URL under length caps).
        const ids = page.map(r => r.contact_id);
        const enrichmentMap = new Map<string, any>();
        for (let i = 0; i < ids.length; i += 200) {
            const slice = ids.slice(i, i + 200);
            const { data: edata, error: eErr } = await supabase
                .from('enrichments')
                .select('contact_id,status,classification,confidence,reasoning,error_message')
                .in('contact_id', slice);
            if (eErr) return res.status(500).json({ error: eErr.message });
            for (const e of (edata || []) as any[]) enrichmentMap.set(e.contact_id, e);
        }

        // Pull every taxonomy row for the run in one shot. The map is small
        // (one row per distinct industry_string — typically 2–5k for 100k
        // contacts) so refetching it per page is cheap and keeps the
        // endpoint stateless.
        // Paginate at PostgREST's 1000-row hard cap. A single .range(0, 49999)
        // would silently return only 1000 rows on runs with >1k industries.
        const taxonomyByIndustry = new Map<string, any>();
        let mOff = 0;
        const MPAGE = 1000;
        while (true) {
            const { data: mapRows, error: mErr } = await supabase
                .from('bucket_industry_map')
                .select('industry_string,primary_identity,sub_identity,sector,bucket_name,assigned_bucket_name,assigned_bucket_primary_identity,canonical_classification,source,confidence,identity_confidence,sub_identity_confidence,sector_confidence,is_generic,is_disqualified,llm_reason,reasons')
                .eq('bucketing_run_id', id)
                .range(mOff, mOff + MPAGE - 1);
            if (mErr) return res.status(500).json({ error: mErr.message });
            const rows = (mapRows || []) as any[];
            for (const row of rows) taxonomyByIndustry.set(row.industry_string, row);
            if (rows.length < MPAGE) break;
            mOff += MPAGE;
            if (mOff > 200_000) break;
        }

        const data = page.map(c => {
            const enr = enrichmentMap.get(c.contact_id) || null;
            // bucket_industry_map.industry_string was populated from
            // enrichments.classification by the vocab RPC, so we MUST prefer
            // it as the join key. Falling back to contacts.industry only
            // when there's no enrichment classification — matches the same
            // precedence Phase 1b's JOIN-first step uses.
            const industryKey = (enr?.classification || c.industry || '').trim() || null;
            const tax = industryKey ? taxonomyByIndustry.get(industryKey) : null;
            return {
                contact_id: c.contact_id,
                email: c.email,
                first_name: c.first_name,
                last_name: c.last_name,
                company_name: c.company_name,
                company_website: c.company_website,
                lead_list_name: c.lead_list_name,
                industry: c.industry,
                enrichment_status: enr?.status || null,
                enrichment_classification: enr?.classification || null,
                enrichment_confidence: enr?.confidence || null,
                enrichment_reasoning: enr?.reasoning || null,
                enrichment_error: enr?.error_message || null,
                primary_identity: tax?.primary_identity || null,
                sub_identity: tax?.sub_identity || null,
                sector: tax?.sector || null,
                canonical_classification: tax?.canonical_classification || null,
                bucket_name: tax?.bucket_name || null,
                assigned_bucket_name: tax?.assigned_bucket_name || null,
                assigned_bucket_primary_identity: tax?.assigned_bucket_primary_identity || null,
                taxonomy_source: tax?.source || null,
                identity_confidence: tax?.identity_confidence ?? null,
                sub_identity_confidence: tax?.sub_identity_confidence ?? null,
                sector_confidence: tax?.sector_confidence ?? null,
                confidence: tax?.confidence ?? null,
                is_generic: tax?.is_generic ?? null,
                is_disqualified: tax?.is_disqualified ?? null,
                llm_reason: tax?.llm_reason || null,
            };
        });

        const hasMore = page.length === limit;
        const nextCursor = hasMore ? page[page.length - 1].contact_id : null;
        res.json({ data, next_cursor: nextCursor, has_more: hasMore });
    } catch (err: any) {
        res.status(500).json({ error: err.message });
    }
});

// Streaming CSV variant of the per-contact taxonomy export. Single GET
// returns the entire CSV — server pages internally and writes each row to
// the response stream, so the browser shows native download progress and
// the client never holds the full payload in memory. Use this for large
// runs (e.g. 50k+ contacts); the JSON endpoint above is still useful for
// in-app preview / pagination.
const TAXONOMY_CSV_COLUMNS = [
    'contact_id', 'email', 'first_name', 'last_name',
    'company_name', 'company_website', 'lead_list_name',
    'industry', 'enrichment_status', 'enrichment_classification',
    'enrichment_confidence', 'enrichment_reasoning', 'enrichment_error',
    'primary_identity', 'sub_identity', 'sector',
    'canonical_classification', 'bucket_name',
    // Campaign-bucket assignment from the Bucket Assignment LLM pass.
    // Null if Bucket Assignment hasn't run yet on the row's industry.
    'assigned_bucket_name', 'assigned_bucket_primary_identity',
    'taxonomy_source',
    'identity_confidence', 'sub_identity_confidence', 'sector_confidence',
    'confidence', 'is_generic', 'is_disqualified', 'llm_reason',
] as const;

// (csvEscape helper defined earlier in the file — reused here.)

app.get('/api/bucketing/runs/:id/taxonomy-contacts.csv', async (req, res) => {
    const id = req.params.id;
    // 1000 (not 2000) to stay under PostgREST's default db.maxRows cap.
    // With pageSize=2000, .range(0, 1999) silently returned 1000 rows
    // and the page.length < PAGE_SIZE break exited after the first
    // chunk — capping every export at 1k contacts. Same root cause as
    // the Phase 1b CONTACT_PAGE_SIZE fix.
    const PAGE_SIZE = 1000;

    try {
        const { data: run, error: runErr } = await supabase
            .from('bucketing_runs').select('name,list_names').eq('id', id).single();
        if (runErr || !run) return res.status(404).json({ error: runErr?.message || 'Run not found' });
        const listNames: string[] = Array.isArray(run.list_names) ? run.list_names : [];

        // Pull the taxonomy map ONCE up-front (small per-run table) so we
        // don't refetch it for every page. Paginated at PostgREST's 1000-row
        // hard cap so runs with >1k industries aren't truncated.
        const taxonomyByIndustry = new Map<string, any>();
        let mOff = 0;
        const MPAGE = 1000;
        while (true) {
            const { data: mapRows, error: mErr } = await supabase
                .from('bucket_industry_map')
                .select('industry_string,primary_identity,sub_identity,sector,bucket_name,assigned_bucket_name,assigned_bucket_primary_identity,canonical_classification,source,confidence,identity_confidence,sub_identity_confidence,sector_confidence,is_generic,is_disqualified,llm_reason')
                .eq('bucketing_run_id', id)
                .range(mOff, mOff + MPAGE - 1);
            if (mErr) return res.status(500).json({ error: mErr.message });
            const rows = (mapRows || []) as any[];
            for (const row of rows) taxonomyByIndustry.set(row.industry_string, row);
            if (rows.length < MPAGE) break;
            mOff += MPAGE;
            if (mOff > 200_000) break;
        }

        // Set headers BEFORE writing any body so the browser shows a
        // download dialog with progress instead of trying to render text.
        const safeName = (run.name || 'bucketing').replace(/[^a-z0-9-_]+/gi, '_');
        res.setHeader('Content-Type', 'text/csv; charset=utf-8');
        res.setHeader('Content-Disposition', `attachment; filename="${safeName}_phase1a_taxonomy.csv"`);
        res.setHeader('Cache-Control', 'no-store');

        // Header row
        res.write(TAXONOMY_CSV_COLUMNS.join(',') + '\n');

        if (listNames.length === 0) { res.end(); return; }

        let cursor: string | null = null;
        let written = 0;
        while (true) {
            let cq: any = supabase.from('contacts')
                .select('contact_id,email,first_name,last_name,company_name,company_website,industry,lead_list_name')
                .in('lead_list_name', listNames)
                .order('contact_id', { ascending: true })
                .range(0, PAGE_SIZE - 1);
            if (cursor) cq = cq.gt('contact_id', cursor);
            const { data: contacts, error: cErr } = await cq;
            if (cErr) {
                // Mid-stream error: log on server and append a CSV comment
                // line so the user can see something went wrong without us
                // breaking the already-downloaded portion of the file.
                console.error(`[taxonomy-csv] page failed at cursor=${cursor}:`, cErr.message);
                res.write(`# ERROR: ${cErr.message.replace(/\n/g, ' ')}\n`);
                break;
            }
            const page = (contacts || []) as any[];
            if (page.length === 0) break;

            // Hydrate enrichments for this page.
            const ids = page.map(r => r.contact_id);
            const enrichmentMap = new Map<string, any>();
            for (let i = 0; i < ids.length; i += 200) {
                const slice = ids.slice(i, i + 200);
                const { data: edata, error: eErr } = await supabase
                    .from('enrichments')
                    .select('contact_id,status,classification,confidence,reasoning,error_message')
                    .in('contact_id', slice);
                if (eErr) {
                    console.error(`[taxonomy-csv] enrichment fetch failed:`, eErr.message);
                    res.write(`# ERROR: enrichment fetch failed: ${eErr.message.replace(/\n/g, ' ')}\n`);
                    res.end();
                    return;
                }
                for (const e of (edata || []) as any[]) enrichmentMap.set(e.contact_id, e);
            }

            for (const c of page) {
                const enr = enrichmentMap.get(c.contact_id) || null;
                const industryKey = (enr?.classification || c.industry || '').trim() || null;
                const tax = industryKey ? taxonomyByIndustry.get(industryKey) : null;
                const row: Record<string, any> = {
                    contact_id: c.contact_id,
                    email: c.email,
                    first_name: c.first_name,
                    last_name: c.last_name,
                    company_name: c.company_name,
                    company_website: c.company_website,
                    lead_list_name: c.lead_list_name,
                    industry: c.industry,
                    enrichment_status: enr?.status || null,
                    enrichment_classification: enr?.classification || null,
                    enrichment_confidence: enr?.confidence ?? null,
                    enrichment_reasoning: enr?.reasoning || null,
                    enrichment_error: enr?.error_message || null,
                    primary_identity: tax?.primary_identity || null,
                    sub_identity: tax?.sub_identity || null,
                    sector: tax?.sector || null,
                    canonical_classification: tax?.canonical_classification || null,
                    bucket_name: tax?.bucket_name || null,
                    assigned_bucket_name: tax?.assigned_bucket_name || null,
                    assigned_bucket_primary_identity: tax?.assigned_bucket_primary_identity || null,
                    taxonomy_source: tax?.source || null,
                    identity_confidence: tax?.identity_confidence ?? null,
                    sub_identity_confidence: tax?.sub_identity_confidence ?? null,
                    sector_confidence: tax?.sector_confidence ?? null,
                    confidence: tax?.confidence ?? null,
                    is_generic: tax?.is_generic ?? null,
                    is_disqualified: tax?.is_disqualified ?? null,
                    llm_reason: tax?.llm_reason || null,
                };
                res.write(TAXONOMY_CSV_COLUMNS.map(col => csvEscape(row[col])).join(',') + '\n');
            }

            written += page.length;
            cursor = page[page.length - 1].contact_id;
            if (page.length < PAGE_SIZE) break;
        }

        console.log(`[taxonomy-csv] run ${id}: streamed ${written} contacts`);
        res.end();
    } catch (err: any) {
        // If we already started writing, we can't switch to JSON — append a
        // comment line and end. If headers haven't been sent yet, fall back
        // to a JSON error.
        if (res.headersSent) {
            res.write(`# ERROR: ${(err.message || String(err)).replace(/\n/g, ' ')}\n`);
            res.end();
        } else {
            res.status(500).json({ error: err.message });
        }
    }
});

// ────────────────────────────────────────────────────────────────────
// ASYNC CSV EXPORT — Phase 1b assignments × enrichments × Phase 1a tags
//
// At 200k–300k contacts, the synchronous /taxonomy-contacts.csv endpoint
// runs longer than typical browser/proxy timeouts. This async flow
// queues a job, runs the export in a background worker, gzips the
// output, uploads to the 'bucketing-csv' Supabase storage bucket, and
// returns a 24-hour signed download URL.
// ────────────────────────────────────────────────────────────────────

// Local disk under EXPORTS_DIR — same pattern as the Phase 0 list export
// (/api/export-list/*). Render keeps EXPORTS_DIR on its persistent disk so
// files survive restarts; cleanup TTL is enforced by the hourly cron.
// This sidesteps the Supabase Storage RLS path entirely (the storage
// bucket needed explicit policies AND a service_role JWT to upload — the
// local-disk pattern needs neither).
const CSV_FILES_DIR = path.join(EXPORTS_DIR, 'bucketing-csv');

// Only one streaming COPY runs at a time, process-wide. A COPY pins one
// Postgres backend for its whole duration, and the shared pool
// (services/pgClient.ts) is capped at max:6 and now also serves the
// bucketing rollup/explosion — so concurrent COPYs would starve each other
// and compete with any live Phase 1b.
//
// Shared by BOTH directions: bucketing CSV *exports* (COPY TO STDOUT,
// runCsvExportJob) and contact *imports* (COPY FROM STDIN,
// runContactImportJob). They must share one slot rather than hold two
// independent locks — an export and an import running together would
// consume the entire pool and deadlock anything else needing pg.
//
// `holder` is purely for the 429 message, so a caller told "busy" knows
// which side is busy. Handlers return 429 when taken; each worker's
// finally releases it.
const copySlot = { busy: false, holder: null as string | null };

async function ensureCsvFilesDir() {
    await fsp.mkdir(CSV_FILES_DIR, { recursive: true });
}

async function updateCsvJob(jobId: string, patch: Record<string, any>) {
    await supabase.from('bucketing_csv_jobs').update(patch).eq('id', jobId);
}

// Background worker. Runs once per job, no resumability — if the
// process restarts mid-export the job stays in 'running' state until
// the cleanup cron flips it to 'failed' (rows older than 30 min with
// status='running' and no recent progress update).
//
// Streaming COPY pipeline:
//   pg COPY → newline-counter Transform (progress) → gzip → file
// One Postgres backend, one cursor, one network round-trip. Replaces
// the previous 148 × keyset RPC loop which paid ~2 s per page in
// PostgREST JSON encode/decode + per-page replan; dropped a 147k-row
// export from ~5 min to ~30 s.
async function runCsvExportJob(jobId: string, runId: string): Promise<void> {
    const filePath = path.join(CSV_FILES_DIR, `${jobId}.csv.gz`);
    let totalRows = 0;
    let rowsWritten = 0;
    let client: PoolClient | null = null;
    let clientReleased = false;

    try {
        await updateCsvJob(jobId, { status: 'running', started_at: new Date().toISOString() });

        // The runId is embedded in the COPY query as a string literal —
        // pg-copy-streams' query() does not accept parameter binding around
        // the COPY (…) construct. The id comes from our own POST handler
        // (Express route param), but cheap to belt-and-brace.
        if (!/^[0-9a-f-]{36}$/i.test(runId)) {
            throw new Error(`Invalid runId for export: ${runId}`);
        }

        await ensureCsvFilesDir();

        const { data: run, error: runErr } = await supabase
            .from('bucketing_runs').select('name,list_names').eq('id', runId).single();
        if (runErr || !run) throw new Error(`Run not found: ${runErr?.message || 'missing'}`);
        const listNames: string[] = Array.isArray(run.list_names) ? run.list_names : [];
        if (listNames.length === 0) throw new Error('Run has no list_names — nothing to export');

        // Total row count for progress UI. COUNT(*) is exact + cheap with the
        // lead_list_name index. Cap-aware: if the count call itself fails we
        // still proceed (the worker writes whatever it can stream).
        const { count: totalCount } = await supabase
            .from('contacts')
            .select('contact_id', { count: 'exact', head: true })
            .in('lead_list_name', listNames);
        totalRows = Number(totalCount || 0);
        await updateCsvJob(jobId, { total_rows: totalRows });

        client = await getPgPool().connect();

        const copyQuery =
            `COPY (SELECT * FROM public.bucketing_run_export_rows('${runId}'::uuid)) ` +
            `TO STDOUT WITH (FORMAT csv, HEADER true)`;
        const copyStream = client.query(copyTo(copyQuery));

        let lastProgressUpdate = Date.now();
        const newlineCounter = new Transform({
            transform(chunk: Buffer, _enc, cb) {
                for (let i = 0; i < chunk.length; i++) {
                    if (chunk[i] === 0x0a /* \n */) rowsWritten++;
                }
                // Debounce progress UPDATEs to ~2 s. Fire-and-forget so the
                // pipe never stalls on Supabase latency.
                if (Date.now() - lastProgressUpdate > 2000) {
                    lastProgressUpdate = Date.now();
                    const dataRows = Math.max(0, rowsWritten - 1); // minus header
                    updateCsvJob(jobId, { progress_rows: dataRows }).catch(() => {});
                }
                cb(null, chunk);
            }
        });

        await streamPipeline(
            copyStream,
            newlineCounter,
            zlib.createGzip({ level: 6 }),
            fs.createWriteStream(filePath)
        );

        // Header row inflated the counter by one — strip it for the
        // final progress_rows so it lines up with total_rows.
        rowsWritten = Math.max(0, rowsWritten - 1);

        client.release();
        clientReleased = true;
        client = null;

        const stat = await fsp.stat(filePath);

        // Mark ready. download_url is a server-relative path to the
        // streaming download endpoint below — same pattern as the Phase 0
        // /api/export-list/download route. storage_path keeps the local
        // file path so the cleanup cron can unlink it.
        await updateCsvJob(jobId, {
            status: 'ready',
            progress_rows: rowsWritten,
            file_size_bytes: stat.size,
            storage_path: filePath,
            download_url: `/api/bucketing/csv-jobs/${jobId}/download`,
            completed_at: new Date().toISOString()
        });

        console.log(`[CSV-job ${jobId}] ready: ${rowsWritten} rows, ${(stat.size / 1024 / 1024).toFixed(1)} MB gz`);
    } catch (err: any) {
        console.error(`[CSV-job ${jobId}] failed:`, err);
        await updateCsvJob(jobId, {
            status: 'failed',
            progress_rows: rowsWritten,
            error_message: (err.message || String(err)).slice(0, 1000),
            completed_at: new Date().toISOString()
        });
        await fsp.unlink(filePath).catch(() => {});
    } finally {
        // Force-drop on any path where the client is still held — pg
        // discards the connection instead of returning a mid-COPY
        // backend to the pool in an indeterminate state.
        if (client && !clientReleased) {
            try { client.release(new Error('csv export aborted')); } catch { /* already released */ }
        }
        copySlot.busy = false;
        copySlot.holder = null;
    }
}

// Cleanup cron — runs hourly. Removes expired job rows and their
// storage objects. Also fails any 'running' jobs that haven't logged
// progress in 30+ minutes (likely a server restart killed the worker).
async function cleanupExpiredCsvJobs() {
    try {
        const nowIso = new Date().toISOString();
        const { data: expired } = await supabase
            .from('bucketing_csv_jobs')
            .select('id,storage_path')
            .lt('expires_at', nowIso);
        const rows = (expired || []) as { id: string; storage_path: string | null }[];
        for (const r of rows) {
            // storage_path holds the local filesystem path (the column name
            // is a leftover from the earlier Supabase Storage iteration —
            // kept for schema stability).
            if (r.storage_path) {
                await fsp.unlink(r.storage_path).catch(() => {});
            } else {
                // Fallback: derive the path from the job id (covers older
                // rows that completed before storage_path was populated).
                await fsp.unlink(path.join(CSV_FILES_DIR, `${r.id}.csv.gz`)).catch(() => {});
            }
            await supabase.from('bucketing_csv_jobs').delete().eq('id', r.id);
        }
        if (rows.length > 0) console.log(`[CSV-cleanup] removed ${rows.length} expired job(s)`);

        // Stale-running detection: status='running' AND started_at < now()-30min.
        const staleCutoff = new Date(Date.now() - 30 * 60 * 1000).toISOString();
        const { data: stale } = await supabase
            .from('bucketing_csv_jobs')
            .select('id')
            .eq('status', 'running')
            .lt('started_at', staleCutoff);
        for (const r of (stale || []) as { id: string }[]) {
            await updateCsvJob(r.id, {
                status: 'failed',
                error_message: 'Worker stalled (process restart?) — please re-export.',
                completed_at: new Date().toISOString()
            });
            console.log(`[CSV-cleanup] marked stale running job ${r.id} as failed`);
        }
    } catch (err: any) {
        console.error('[CSV-cleanup] error:', err.message || err);
    }
}

// Cleanup every 5 min. Combined with the 1 h TTL set on insert, this
// means files live at most ~1 h 5 min before being purged. Run once
// on boot too, so a server restart immediately clears anything that
// became stale during downtime.
setInterval(cleanupExpiredCsvJobs, 5 * 60 * 1000);
cleanupExpiredCsvJobs().catch(() => {});

// Manual purge — wipes every non-running CSV job + its file. Lets the
// user reclaim disk space without waiting for the TTL. Skips
// status='running' rows so an in-flight export isn't stomped on. Also
// sweeps orphan files in CSV_FILES_DIR (files with no matching job
// row — shouldn't normally happen but the disk is the source of truth
// for "what's taking up space").
app.post('/api/bucketing/csv-jobs/purge-all', async (_req, res) => {
    try {
        // 1. Find every non-running job and its file.
        const { data: jobs, error: jErr } = await supabase
            .from('bucketing_csv_jobs')
            .select('id, storage_path, status')
            .neq('status', 'running');
        if (jErr) throw new Error(jErr.message);
        const rows = (jobs || []) as { id: string; storage_path: string | null; status: string }[];

        let filesDeleted = 0;
        let bytesFreed = 0;
        const knownPaths = new Set<string>();
        for (const r of rows) {
            const filePath = r.storage_path || path.join(CSV_FILES_DIR, `${r.id}.csv.gz`);
            knownPaths.add(path.resolve(filePath));
            try {
                const stat = await fsp.stat(filePath);
                bytesFreed += stat.size;
                await fsp.unlink(filePath);
                filesDeleted++;
            } catch { /* file already gone — fine */ }
        }
        if (rows.length > 0) {
            const { error: dErr } = await supabase
                .from('bucketing_csv_jobs')
                .delete()
                .in('id', rows.map(r => r.id));
            if (dErr) throw new Error(dErr.message);
        }

        // 2. Sweep orphan files (no matching job row).
        let orphansDeleted = 0;
        try {
            const entries = await fsp.readdir(CSV_FILES_DIR);
            for (const name of entries) {
                if (!name.endsWith('.csv.gz')) continue;
                const abs = path.resolve(CSV_FILES_DIR, name);
                if (knownPaths.has(abs)) continue;
                try {
                    const stat = await fsp.stat(abs);
                    bytesFreed += stat.size;
                    await fsp.unlink(abs);
                    orphansDeleted++;
                } catch { /* skip */ }
            }
        } catch { /* dir doesn't exist — nothing to sweep */ }

        const mb = (bytesFreed / 1024 / 1024).toFixed(1);
        console.log(`[CSV-purge] removed ${filesDeleted} files + ${orphansDeleted} orphans, freed ${mb} MB, deleted ${rows.length} job rows`);
        res.json({ jobsDeleted: rows.length, filesDeleted, orphansDeleted, bytesFreed });
    } catch (err: any) {
        res.status(500).json({ error: err.message });
    }
});

// Watchdog for stuck bucketing runs.
//
// runTaxonomyProposal / runAssignment are dispatched fire-and-forget
// from the route handler — they keep running after the HTTP response
// returns, so closing the browser does NOT stop them. But if the
// server itself dies mid-run (Render redeploy, OOM, scaling event),
// the in-memory worker is gone while the DB row stays in 'assigning'
// or 'taxonomy_pending' forever. The user sees a frozen progress
// percentage with no clear way to recover.
//
// This watchdog scans for runs in those statuses where
// progress.updated_at is older than STALE_AFTER_MS and flips them to
// 'failed' with a recoverable error message — the existing Resume
// button then re-triggers the worker. Runs on boot (catches anything
// orphaned by the just-completed deploy) and every 5 min after.
const STUCK_RUN_STALE_MS = 10 * 60 * 1000;

async function watchdogStuckRuns() {
    try {
        const { data: runs } = await supabase
            .from('bucketing_runs')
            .select('id,status,progress,created_at')
            .in('status', ['assigning', 'taxonomy_pending']);
        const now = Date.now();
        for (const run of (runs || []) as any[]) {
            const updatedAtIso = run.progress?.updated_at || run.created_at;
            const updatedAt = updatedAtIso ? new Date(updatedAtIso).getTime() : 0;
            const stallMs = now - updatedAt;
            if (stallMs < STUCK_RUN_STALE_MS) continue;
            // Don't clobber a run that's still tracked by an in-memory
            // controller — that worker is alive locally even if the DB
            // progress is stale (e.g. mid-LLM-batch with a slow API).
            const ac = runAbortControllers.get(run.id);
            if (ac && !ac.signal.aborted) continue;

            const stallMin = Math.round(stallMs / 60000);
            await supabase.from('bucketing_runs').update({
                status: 'failed',
                cancel_requested: false,
                error_message: `Worker stalled (${stallMin} min since last progress) — likely a server restart. Click Resume to continue.`
            }).eq('id', run.id);
            runAbortControllers.delete(run.id);
            console.log(`[Watchdog] marked stuck run ${run.id} as failed (stall=${stallMin} min)`);
        }
    } catch (err: any) {
        console.error('[Watchdog] error:', err.message || err);
    }
}

setInterval(watchdogStuckRuns, 5 * 60 * 1000);
watchdogStuckRuns().catch(() => {});

// POST — kick off a new export job.
//
// Accepts any status that has at least Phase 1a output: taxonomy_ready
// (tags written, no buckets yet), assigning (Phase 1b in progress —
// partial assignments), completed (full data), cancelled (whatever was
// done before the user stopped). The worker writes whatever's currently
// in the per-contact tables, so partial-state exports are honest about
// being partial — they just have NULL bucket_name on rows Phase 1b
// hadn't reached yet.
//
// Rejects taxonomy_pending (no tags yet) and failed (data may be
// inconsistent — let the user retry the run instead).
app.post('/api/bucketing/runs/:id/csv-jobs', async (req, res) => {
    const id = req.params.id;
    try {
        if (copySlot.busy) {
            return res.status(429).json({
                error: copySlot.holder === 'import'
                    ? 'A contact import is streaming right now — retry when it finishes'
                    : 'Another export is in progress, retry in a minute'
            });
        }
        const { data: run, error: rErr } = await supabase
            .from('bucketing_runs').select('id,status').eq('id', id).single();
        if (rErr || !run) return res.status(404).json({ error: rErr?.message || 'Run not found' });
        const exportable = new Set(['taxonomy_ready', 'assigning', 'completed', 'cancelled']);
        if (!exportable.has(run.status)) {
            return res.status(400).json({ error: `Cannot export: run status is "${run.status}". Wait for taxonomy to finish, or pick a completed/cancelled run.` });
        }
        // 1 h TTL — files survive on the Render Persistent Disk between
        // restarts, so we don't need a generous window. Short TTL keeps
        // the disk small (2 GB) safe even if exports are kicked off in
        // bursts. Cleanup cron sweeps expired rows every 5 min.
        const expiresAt = new Date(Date.now() + 60 * 60 * 1000).toISOString();
        const { data: job, error: jErr } = await supabase
            .from('bucketing_csv_jobs')
            .insert({ bucketing_run_id: id, status: 'pending', expires_at: expiresAt })
            .select('*').single();
        if (jErr || !job) return res.status(500).json({ error: jErr?.message || 'Failed to create job' });

        copySlot.busy = true;
        copySlot.holder = 'export';
        runCsvExportJob(job.id, id).catch(err => {
            console.error(`[CSV-job ${job.id}] uncaught:`, err);
        });

        res.status(202).json({ job });
    } catch (err: any) {
        res.status(500).json({ error: err.message });
    }
});

// GET — poll a job's status (UI polls every ~2s).
app.get('/api/bucketing/csv-jobs/:jobId', async (req, res) => {
    try {
        const { data: job, error } = await supabase
            .from('bucketing_csv_jobs')
            .select('*').eq('id', req.params.jobId).single();
        if (error || !job) return res.status(404).json({ error: error?.message || 'Job not found' });
        res.json({ job });
    } catch (err: any) {
        res.status(500).json({ error: err.message });
    }
});

// GET — stream the prepared CSV.gz to the client. Same pattern as the
// Phase 0 list export's /api/export-list/download — read from local disk
// and pipe to the response. Browser downloads it as a file due to the
// Content-Disposition header. The Content-Encoding: gzip header lets the
// browser auto-decompress for users who click "open in spreadsheet" — but
// because of the .csv.gz filename, most clients will save it gzipped.
app.get('/api/bucketing/csv-jobs/:jobId/download', async (req, res) => {
    const jobId = req.params.jobId;
    try {
        const { data: job, error } = await supabase
            .from('bucketing_csv_jobs')
            .select('id,bucketing_run_id,status,storage_path,file_size_bytes')
            .eq('id', jobId).single();
        if (error || !job) return res.status(404).json({ error: error?.message || 'Job not found' });
        if (job.status !== 'ready') return res.status(409).json({ error: `Job not ready (status=${job.status})` });

        const filePath = job.storage_path || path.join(CSV_FILES_DIR, `${jobId}.csv.gz`);
        if (!fs.existsSync(filePath)) {
            return res.status(410).json({ error: 'Export file no longer exists (expired or cleaned up)' });
        }

        // Pull the run name for a friendlier filename. Best-effort — fall
        // back to the job id if the run lookup fails.
        let safeName = jobId;
        try {
            const { data: run } = await supabase
                .from('bucketing_runs').select('name').eq('id', job.bucketing_run_id).single();
            if (run?.name) safeName = String(run.name).replace(/[^a-z0-9-_]+/gi, '_');
        } catch { /* ignore — fall back to jobId */ }

        res.setHeader('Content-Type', 'application/gzip');
        res.setHeader('Content-Disposition', `attachment; filename="${safeName}_full_assignments.csv.gz"`);
        if (job.file_size_bytes) res.setHeader('Content-Length', String(job.file_size_bytes));
        fs.createReadStream(filePath).pipe(res);
    } catch (err: any) {
        if (!res.headersSent) res.status(500).json({ error: err.message });
    }
});

// GET — list recent jobs for a run (so the UI can show "previous export
// is still valid, here's its download link" instead of forcing a re-run).
app.get('/api/bucketing/runs/:id/csv-jobs', async (req, res) => {
    try {
        const { data: jobs, error } = await supabase
            .from('bucketing_csv_jobs')
            .select('*')
            .eq('bucketing_run_id', req.params.id)
            .order('created_at', { ascending: false })
            .limit(10);
        if (error) return res.status(500).json({ error: error.message });
        res.json({ jobs: jobs || [] });
    } catch (err: any) {
        res.status(500).json({ error: err.message });
    }
});

// ════════════════════════════════════════════════════════════════════
// STORAGE-BACKED CONTACT IMPORT
//
// Replaces the browser-driven import (Papa.parse in the tab → 2000-row
// JSON chunks → POST /api/import). That path had no parser backpressure
// (every un-sent chunk stayed alive in the tab), issued 170–4,900
// sequential POSTs for a large file, and died with the tab — a refresh
// lost everything.
//
// Flow:
//   1. POST /api/import-jobs            → job row + signed upload URL
//   2. browser PUTs the file directly  → 'contact-imports' bucket
//      (bytes never touch this server — a 1 GB upload costs the Render
//      instance nothing, and no credential is exposed to the client)
//   3. POST /api/import-jobs/:id/uploaded → range-read 256 KB for header
//                                           + preview; job parks here
//   4. POST /api/import-jobs/:id/start  → mapping captured, worker runs
//   5. GET  /api/import-jobs/:id        → poll progress
//
// After step 2 the file is durable, so mapping and ingest survive a tab
// crash. Ingest never parses CSV in Node — the bytes go straight into a
// TEMP table via COPY FROM STDIN (Postgres does the parsing at C speed)
// and a single SQL merge moves them into contacts. Constant memory,
// independent of file size.
// ════════════════════════════════════════════════════════════════════

const IMPORT_BUCKET = 'contact-imports';
// Enough to capture the header row + a handful of data rows on any
// realistic CSV (a 47-column Apollo row is ~3 KB). We never read more
// than this for preview — the whole point is not to pull a gigabyte.
const IMPORT_PREVIEW_BYTES = 256 * 1024;
// Rows per merge statement. Each batch is its own transaction, so a
// 10M-row import doesn't hold one transaction open for hours. Safe to
// re-run: the merge is ON CONFLICT-idempotent.
// 10k, not 100k. Progress is only written after a batch commits, so the
// batch size IS the progress resolution: at 100k a 304,478-row import
// moved the bar exactly three times, and the first update landed minutes
// in, after a 100k-row INSERT ... ON CONFLICT against 6M contacts. That
// reads as a hung import — it was reported as one. The insert work is
// identical either way; only the commit granularity changes.
const IMPORT_MERGE_BATCH = 10_000;
// Rows sampled from the preview buffer to profile column values. Only 5
// are shown in the wizard, but 5 is too few to catch a column that is
// only partly mangled — the ZoomInfo file below had 13% bad rows, which
// a 5-row sample would have missed half the time.
const IMPORT_PROFILE_ROWS = 200;

// Values that a spreadsheet produced by reinterpreting text as a date.
// This is not hypothetical: 738,077 contacts were imported with an
// employee range in employees_count that Excel/Sheets had already
// eaten — "10-19" arrived as "19-Oct", and "4-20" as "20/4/2025". The
// import is a faithful TEXT passthrough, so nothing downstream could
// have noticed; the only place to catch it is the file itself.
const DATE_MANGLED_PATTERNS = [
    /^\d{1,2}[-/](jan|feb|mar|apr|may|jun|jul|aug|sep|oct|nov|dec)[a-z]*$/i, // 19-Oct
    /^(jan|feb|mar|apr|may|jun|jul|aug|sep|oct|nov|dec)[a-z]*[-/]\d{1,2}$/i, // Oct-19
    /^\d{1,2}[/-]\d{1,2}[/-]\d{2,4}$/,                                       // 20/4/2025
    /^\d{4}-\d{2}-\d{2}([T ].*)?$/,                                          // 2025-04-20
];
const isDateMangled = (v: string) => DATE_MANGLED_PATTERNS.some(re => re.test(v));

// Per-header value profile over the sampled rows, keyed by CSV header.
// Every header is profiled; deciding which columns a date is actually
// wrong for is the wizard's job (DATE_PRONE_TARGETS in App.tsx) — a date
// in `title` or `industry` is legitimate data.
type HeaderStat = { sampled: number; dateLike: number; examples: string[] };
function profileHeaders(headers: string[], rows: Record<string, string>[]): Record<string, HeaderStat> {
    const stats: Record<string, HeaderStat> = {};
    for (const h of headers) {
        let sampled = 0, dateLike = 0;
        const examples: string[] = [];
        for (const row of rows) {
            const v = (row?.[h] ?? '').trim();
            if (!v) continue;
            sampled++;
            if (isDateMangled(v)) {
                dateLike++;
                if (examples.length < 3 && !examples.includes(v)) examples.push(v);
            }
        }
        stats[h] = { sampled, dateLike, examples };
    }
    return stats;
}

// Columns on public.contacts that an import may write. Doubles as the
// injection allowlist — a mapping value not in this set is rejected
// before any SQL is built.
const IMPORT_TARGET_COLUMNS = [
    'email', 'first_name', 'last_name', 'company_website', 'company_name',
    'industry', 'linkedin_url', 'title', 'lead_list_name', 'contact_country',
    'employees_count', 'seniority', 'company_founded_year',
    'company_total_funding', 'company_annual_revenue', 'company_country',
] as const;
type ImportTargetColumn = typeof IMPORT_TARGET_COLUMNS[number];

// Mirrors validateEmail() in POST /api/import exactly — same five
// reasons, same order, so the dedup-stats modal keeps rendering the
// identical breakdown regardless of which path did the import.
// Verified against the JS implementation on real inputs.
// %E% is substituted with the email column expression. An explicit
// placeholder rather than a word-boundary regex — the character class
// below contains letters, and a stray substitution inside it would
// silently corrupt the validation rather than fail loudly.
const IMPORT_EMAIL_REASON_SQL = `
    CASE
        WHEN %E% IS NULL OR btrim(%E%) = '' THEN 'No email address'
        WHEN btrim(%E%) ~ '[()<>\\[\\]:;,\\\\"!#$%^&*=+{}|?~\`[:space:]]' THEN 'Contains invalid character'
        WHEN position('@' in btrim(%E%)) = 0 THEN 'Missing @ symbol'
        WHEN split_part(btrim(%E%), '@', 1) = '' THEN 'Missing local part before @'
        WHEN position('.' in split_part(btrim(%E%), '@', 2)) = 0 THEN 'Invalid domain (missing dot)'
        ELSE NULL
    END`;

async function updateImportJob(jobId: string, patch: Record<string, any>) {
    const { error } = await supabase.from('contact_import_jobs').update(patch).eq('id', jobId);
    if (error) console.warn(`[import-job ${jobId}] status update failed: ${error.message}`);
}

// Every object in the import bucket, paginated. Storage's list() caps at
// 1000 per call and silently truncates — a single capped page would make
// the orphan sweep quietly stop cleaning once a backlog built up, which
// is exactly the failure mode the sweep exists to prevent.
async function listAllImportObjects(): Promise<{ name: string; created_at?: string; metadata?: any }[]> {
    const out: any[] = [];
    const PAGE = 1000;
    for (let offset = 0; ; offset += PAGE) {
        const { data, error } = await supabase.storage
            .from(IMPORT_BUCKET).list('', { limit: PAGE, offset });
        if (error) throw new Error(error.message);
        const page = data || [];
        out.push(...page);
        if (page.length < PAGE) break;
    }
    return out;
}

// Range-read the head of an uploaded object and pull out the header row
// + up to 5 preview rows. Returns the object's true total size from the
// Content-Range header so we never trust a client-supplied size.

/**
 * Retry an operation that failed for a reason that is likely to pass.
 *
 * Aimed at Supabase Storage, whose metadata layer has its own Postgres
 * pool: a busy moment surfaces as "Timed out acquiring connection from
 * connection pool", which is nothing to do with the request and succeeds
 * on a second attempt seconds later.
 *
 * Only retries transport-shaped failures. A genuinely absent object or a
 * malformed CSV must still fail on the first attempt — retrying those
 * would just delay the error the user needs to see.
 */
const TRANSIENT_RE = /connection pool|timeout|timed out|ECONNRESET|ETIMEDOUT|EAI_AGAIN|socket hang up|fetch failed|503|504|429/i;

async function retryTransient<T>(fn: () => Promise<T>, label: string, attempts = 4): Promise<T> {
    let lastErr: any;
    for (let i = 1; i <= attempts; i++) {
        try {
            return await fn();
        } catch (err: any) {
            lastErr = err;
            const msg = String(err?.message || err);
            if (i === attempts || !TRANSIENT_RE.test(msg)) throw err;
            const waitMs = [1000, 3000, 8000][i - 1] ?? 8000;
            console.warn(`[retryTransient] ${label} attempt ${i}/${attempts} failed (${msg}); retrying in ${waitMs}ms`);
            await new Promise(r => setTimeout(r, waitMs));
        }
    }
    throw lastErr;
}

async function readImportHead(objectPath: string): Promise<{
    headers: string[]; previewRows: Record<string, string>[]; totalBytes: number;
    headerStats: Record<string, HeaderStat>;
}> {
    const { data: signed, error } = await supabase.storage
        .from(IMPORT_BUCKET).createSignedUrl(objectPath, 300);
    if (error || !signed?.signedUrl) {
        throw new Error(`Uploaded file not found in storage: ${error?.message || 'no signed URL'}`);
    }
    const resp = await fetch(signed.signedUrl, {
        headers: { Range: `bytes=0-${IMPORT_PREVIEW_BYTES - 1}` }
    });
    if (!resp.ok && resp.status !== 206) {
        throw new Error(`Could not read uploaded file (HTTP ${resp.status})`);
    }
    const buf = Buffer.from(await resp.arrayBuffer());

    // bytes 0-262143/987654 → 987654. A 200 (file smaller than the
    // range) means what we hold IS the whole file.
    let totalBytes = buf.length;
    const cr = resp.headers.get('content-range');
    const m = cr && /\/(\d+)\s*$/.exec(cr);
    if (m) totalBytes = Number(m[1]);

    let text = buf.toString('utf8');
    // Drop the trailing partial row — unless we grabbed the entire file,
    // in which case the last line is genuinely complete.
    if (totalBytes > buf.length) {
        const cut = text.lastIndexOf('\n');
        if (cut > 0) text = text.slice(0, cut);
    }

    // Parse deeper than the 5 rows the wizard displays: the extra rows
    // are only used to profile column values (see profileHeaders).
    const parsed = Papa.parse<Record<string, string>>(text, {
        header: true, skipEmptyLines: true, preview: IMPORT_PROFILE_ROWS
    });
    const headers = (parsed.meta.fields || []).filter(h => h !== undefined && h !== null);
    if (headers.length === 0) throw new Error('No column headers found — is this a CSV?');

    return {
        headers,
        previewRows: parsed.data.slice(0, 5),
        totalBytes,
        headerStats: profileHeaders(headers, parsed.data),
    };
}


/**
 * How many fields the *data* rows actually carry.
 *
 * COPY runs with HEADER true, so Postgres skips the file's header line
 * and the staging table's width only ever needed to match the data. Sizing
 * it from the header instead is what broke every Ampleleads export: their
 * writer emits a trailing header name ("List Name", "List Build - Segment
 * Name") that no data row has a value for, so the header has 48 fields and
 * every row has 47, and COPY rejects the very first row with
 * `missing data for column "c47"`.
 *
 * Returns the set of widths seen across the sampled data rows. The caller
 * only narrows the COPY column list when that set is a single value below
 * the header count — a file whose rows genuinely disagree with each other
 * is malformed, and guessing a width would bury real corruption instead of
 * reporting it.
 *
 * Trailing-only is safe by construction: CSV cannot express a missing
 * *middle* field, so a short row is always short at the end.
 */
async function probeDataWidths(objectPath: string): Promise<{ widths: number[]; sampled: number }> {
    const { data: signed, error } = await supabase.storage
        .from(IMPORT_BUCKET).createSignedUrl(objectPath, 300);
    if (error || !signed?.signedUrl) return { widths: [], sampled: 0 };

    const resp = await fetch(signed.signedUrl, {
        headers: { Range: `bytes=0-${IMPORT_PREVIEW_BYTES - 1}` }
    });
    if (!resp.ok && resp.status !== 206) return { widths: [], sampled: 0 };

    const buf = Buffer.from(await resp.arrayBuffer());

    // A 206 whose content-range total matches what we hold means the range
    // covered the entire file, so its last row is genuinely complete.
    let totalBytes = buf.length;
    const cr = resp.headers.get('content-range');
    const m = cr && /\/(\d+)\s*$/.exec(cr);
    if (m) totalBytes = Number(m[1]);
    const whole = totalBytes <= buf.length;

    let text = buf.toString('utf8');
    if (!whole) {
        const cut = text.lastIndexOf('\n');
        if (cut > 0) text = text.slice(0, cut);
    }

    // header:false so we count raw fields per physical record. Papa handles
    // quoted newlines, so a multi-line field is still one row.
    const parsed = Papa.parse<string[]>(text, {
        header: false, skipEmptyLines: true, preview: IMPORT_PROFILE_ROWS
    });
    const rows = (parsed.data || []).filter(r => Array.isArray(r));
    if (rows.length < 2) return { widths: [], sampled: 0 };

    let dataRows = rows.slice(1); // row 0 is the header
    // Discard the final row of a partial read. Cutting at the last newline
    // can land *inside* a quoted field, which leaves the tail unterminated
    // and Papa yields a short, meaningless row — on the real 781MB file it
    // reported 23 fields against a true width of 47, which was enough to
    // make the widths look inconsistent and defeat the narrowing below.
    if (!whole && dataRows.length > 1) dataRows = dataRows.slice(0, -1);
    if (dataRows.length === 0) return { widths: [], sampled: 0 };

    const widths = Array.from(new Set(dataRows.map(r => r.length))).sort((a, b) => a - b);
    return { widths, sampled: dataRows.length };
}

// ── Routes ──────────────────────────────────────────────────────────

// 1. Create a job + mint a signed upload token. The browser uploads
//    straight to Storage with this — the bytes never touch this server,
//    so a 1 GB file costs the Render instance nothing.
app.post('/api/import-jobs', async (req, res) => {
    try {
        const { filename } = req.body || {};
        const { data: job, error } = await supabase
            .from('contact_import_jobs')
            .insert({ status: 'awaiting_upload', filename: filename || 'upload.csv' })
            .select('*').single();
        if (error || !job) return res.status(500).json({ error: error?.message || 'Could not create job' });

        // Object key is derived solely from the job id — never from the
        // user-supplied filename, so there is no path-traversal surface.
        const objectPath = `${job.id}.csv`;
        const { data: signed, error: sErr } = await supabase.storage
            .from(IMPORT_BUCKET).createSignedUploadUrl(objectPath, { upsert: true });
        if (sErr || !signed) {
            await supabase.from('contact_import_jobs').delete().eq('id', job.id);
            return res.status(500).json({ error: `Could not create upload URL: ${sErr?.message || 'unknown'}` });
        }
        await updateImportJob(job.id, { storage_path: objectPath });

        res.status(201).json({
            job: { ...job, storage_path: objectPath },
            upload: {
                bucket: IMPORT_BUCKET,
                objectName: objectPath,
                // A signed upload URL authorises by itself — verified that a
                // bare PUT with NO apikey and NO Authorization header
                // succeeds, and that Storage does not consult RLS on this
                // path. That is what lets the bucket keep service_role-only
                // policies while the browser still uploads directly: no
                // credential of any kind is handed to the client.
                //
                // (Resumable/TUS was tried first and rejected — this
                // project's storage version answers "Invalid Compact JWS" to
                // a signed upload token on /upload/resumable, and the only
                // way to make TUS work was to grant anon INSERT on the
                // bucket, which is exactly the posture we moved away from.
                // Standard uploads are documented to 5 GB, well past the
                // 1 GB target. Trade-off: an interrupted upload restarts
                // rather than resumes — see uploadToStorage() in App.tsx,
                // which retries the whole PUT twice.)
                url: signed.signedUrl,
                token: signed.token,
                // Token TTL is 2 h — plenty for a 1 GB transfer, but the UI
                // should surface a clear "link expired, re-select the file"
                // rather than hanging if someone leaves the tab overnight.
                expiresInSeconds: 7200,
            }
        });
    } catch (err: any) {
        res.status(500).json({ error: err.message });
    }
});

// 2. Upload finished — confirm the object landed, snapshot headers +
//    preview. The job parks in 'uploaded' until the user finishes
//    mapping; a tab crash between here and /start loses nothing.
app.post('/api/import-jobs/:id/uploaded', async (req, res) => {
    const jobId = req.params.id;
    try {
        const { data: job, error } = await supabase
            .from('contact_import_jobs').select('*').eq('id', jobId).single();
        if (error || !job) return res.status(404).json({ error: error?.message || 'Job not found' });

        // Storage keeps its object metadata in Postgres and reaches it
        // through its own small connection pool. Under load that pool can
        // refuse a checkout — "Timed out acquiring connection from
        // connection pool" — and this step then failed outright, which
        // stranded a finished upload: the bytes were safely in the bucket,
        // but the job stayed 'awaiting_upload' forever and the only offer
        // the UI could make was to upload the file again. On a 263MB file
        // that is an expensive way to absorb a transient blip.
        const { headers, previewRows, totalBytes, headerStats } =
            await retryTransient(() => readImportHead(job.storage_path), `head-read ${jobId}`);
        await updateImportJob(jobId, {
            status: 'uploaded',
            csv_headers: headers,
            preview_rows: previewRows,
            file_size_bytes: totalBytes,
        });
        // headerStats is deliberately not persisted — it is only ever
        // consumed by the wizard that receives this response, and the
        // job row has no resume path that would need it again.
        res.json({
            job: { ...job, status: 'uploaded', file_size_bytes: totalBytes },
            headers, previewRows, headerStats,
        });
    } catch (err: any) {
        await updateImportJob(jobId, { status: 'failed', error_message: String(err.message || err).slice(0, 1000) });
        res.status(400).json({ error: err.message });
    }
});

// 3. Mapping captured → queue the ingest. Returns immediately; the
//    worker runs detached and the UI polls GET /api/import-jobs/:id.
app.post('/api/import-jobs/:id/start', async (req, res) => {
    const jobId = req.params.id;
    try {
        const { mapping, listName, overwriteDuplicates } = req.body || {};
        if (!mapping || typeof mapping !== 'object') {
            return res.status(400).json({ error: 'mapping is required' });
        }
        const { data: job, error } = await supabase
            .from('contact_import_jobs').select('*').eq('id', jobId).single();
        if (error || !job) return res.status(404).json({ error: error?.message || 'Job not found' });
        if (job.status !== 'uploaded' && job.status !== 'failed') {
            // 'awaiting_upload' here almost always means the bytes arrived
            // but the header read did not finish, so say what to do rather
            // than naming an internal state the user cannot act on.
            const hint = job.status === 'awaiting_upload'
                ? ` The file may have finished uploading without being read — reload the Import page and it will resume from the mapping step, or re-select the file.`
                : job.status === 'queued' || job.status === 'running'
                    ? ` It is already importing.`
                    : '';
            return res.status(409).json({ error: `This import is not ready to start (status: ${job.status}).${hint}` });
        }

        // Validate every target against the allowlist before it can reach
        // SQL generation, and require email — the merge keys on it, so a
        // mapping without it would insert nothing.
        const targets = new Set<string>();
        for (const [header, target] of Object.entries(mapping as Record<string, string>)) {
            if (!target || target === '__skip__') continue;
            if (!(IMPORT_TARGET_COLUMNS as readonly string[]).includes(target)) {
                return res.status(400).json({ error: `Unknown target column: ${target}` });
            }
            if (!(job.csv_headers || []).includes(header)) {
                return res.status(400).json({ error: `Mapped header not present in file: ${header}` });
            }
            if (targets.has(target)) {
                return res.status(400).json({ error: `Two columns are mapped to ${target}` });
            }
            targets.add(target);
        }
        if (!targets.has('email')) {
            return res.status(400).json({ error: 'An email column must be mapped' });
        }
        if (!targets.has('lead_list_name') && !String(listName || '').trim()) {
            return res.status(400).json({ error: 'Provide a list name, or map a lead_list_name column' });
        }

        await updateImportJob(jobId, {
            status: 'queued',
            mapping,
            list_name: String(listName || '').trim() || null,
            overwrite_duplicates: !!overwriteDuplicates,
            error_message: null,
            progress_bytes: 0, progress_rows: 0,
            inserted_count: 0, updated_count: 0, duplicate_count: 0,
            within_file_dupes: 0, cross_list_dupes: 0, invalid_count: 0,
        });
        drainImportQueue();
        res.status(202).json({ queued: true });
    } catch (err: any) {
        res.status(500).json({ error: err.message });
    }
});

// 4. Poll.
app.get('/api/import-jobs/:id', async (req, res) => {
    try {
        const { data: job, error } = await supabase
            .from('contact_import_jobs').select('*').eq('id', req.params.id).single();
        if (error || !job) return res.status(404).json({ error: error?.message || 'Job not found' });
        res.json({ job });
    } catch (err: any) {
        res.status(500).json({ error: err.message });
    }
});

// 5. Recent jobs — lets the wizard offer "you have a file uploaded and
//    waiting for mapping" after a refresh, which is the whole point of
//    staging in Storage.
app.get('/api/import-jobs', async (_req, res) => {
    try {
        const { data: jobs, error } = await supabase
            .from('contact_import_jobs').select('*')
            .order('created_at', { ascending: false }).limit(20);
        if (error) return res.status(500).json({ error: error.message });
        res.json({ jobs: jobs || [] });
    } catch (err: any) {
        res.status(500).json({ error: err.message });
    }
});

// 6. Discard — drops the staged object and the row. Refused while the
//    merge is live so we never delete bytes out from under a COPY.
app.delete('/api/import-jobs/:id', async (req, res) => {
    try {
        const { data: job } = await supabase
            .from('contact_import_jobs').select('id,status,storage_path').eq('id', req.params.id).single();
        if (!job) return res.status(404).json({ error: 'Job not found' });
        if (job.status === 'running') return res.status(409).json({ error: 'Import is running — wait for it to finish' });
        if (job.storage_path) {
            await supabase.storage.from(IMPORT_BUCKET).remove([job.storage_path]).catch(() => {});
        }
        await supabase.from('contact_import_jobs').delete().eq('id', job.id);
        res.json({ deleted: true });
    } catch (err: any) {
        res.status(500).json({ error: err.message });
    }
});

// 7. What is actually sitting in the bucket right now. Deliberately
//    reads Storage rather than the job table — the job table is what we
//    *think* is staged, and the whole point is to surface any drift.
//    Path is not under /api/import-jobs/... because that would collide
//    with the :id route above.
app.get('/api/import-storage/usage', async (_req, res) => {
    try {
        const objects = await listAllImportObjects();
        const bytes = objects.reduce((n, o) => n + Number(o?.metadata?.size || 0), 0);
        const { data: rows } = await supabase
            .from('contact_import_jobs').select('status');
        const byStatus: Record<string, number> = {};
        for (const r of (rows || []) as any[]) byStatus[r.status] = (byStatus[r.status] || 0) + 1;
        res.json({
            objects: objects.length,
            bytes,
            mb: +(bytes / 1024 / 1024).toFixed(1),
            jobsByStatus: byStatus,
        });
    } catch (err: any) {
        res.status(500).json({ error: err.message });
    }
});

// 8. Manual purge — drops every staged object and its job row except a
//    live import. Same escape hatch the CSV-export side has: lets space
//    be reclaimed immediately instead of waiting for the 24 h TTL.
//    Sweeps by *bucket contents*, so it also catches orphans.
app.post('/api/import-storage/purge', async (_req, res) => {
    try {
        const { data: running } = await supabase
            .from('contact_import_jobs').select('storage_path')
            .in('status', ['running', 'queued']).not('storage_path', 'is', null);
        const keep = new Set((running || []).map((r: any) => r.storage_path));

        const objects = await listAllImportObjects();
        const doomed = objects.map(o => o.name).filter(n => !keep.has(n));
        for (let i = 0; i < doomed.length; i += 100) {
            await supabase.storage.from(IMPORT_BUCKET).remove(doomed.slice(i, i + 100));
        }
        const { count } = await supabase
            .from('contact_import_jobs').delete({ count: 'exact' })
            .not('status', 'in', '("running","queued")');

        console.log(`[import-purge] removed ${doomed.length} object(s), ${count || 0} job row(s)`);
        res.json({ objectsDeleted: doomed.length, jobsDeleted: count || 0, kept: keep.size });
    } catch (err: any) {
        res.status(500).json({ error: err.message });
    }
});

// ── Queue drain ─────────────────────────────────────────────────────
// Only one import runs at a time (it shares copySlot with exports), so
// queued jobs wait their turn. Called after /start, after each job
// finishes, and on the cleanup tick so a queued job can never be
// stranded by a server restart.
let importDraining = false;
function drainImportQueue() {
    if (importDraining || copySlot.busy) return;
    importDraining = true;
    (async () => {
        try {
            const { data: next } = await supabase
                .from('contact_import_jobs').select('id')
                .eq('status', 'queued')
                .order('created_at', { ascending: true }).limit(1);
            const job = (next || [])[0];
            if (!job) return;
            if (copySlot.busy) return;
            copySlot.busy = true;
            copySlot.holder = 'import';
            runContactImportJob(job.id)
                .catch(err => console.error(`[import-job ${job.id}] uncaught:`, err))
                .finally(() => { drainImportQueue(); });
        } finally {
            importDraining = false;
        }
    })();
}

// ── Worker ──────────────────────────────────────────────────────────
async function runContactImportJob(jobId: string): Promise<void> {
    let client: PoolClient | null = null;
    let clientReleased = false;
    let objectPath: string | null = null;
    let succeeded = false;

    try {
        const { data: job, error } = await supabase
            .from('contact_import_jobs').select('*').eq('id', jobId).single();
        if (error || !job) throw new Error(error?.message || 'Job not found');
        objectPath = job.storage_path;

        const headers: string[] = job.csv_headers || [];
        const mapping: Record<string, string> = job.mapping || {};
        if (headers.length === 0) throw new Error('Job has no header snapshot — re-upload the file');

        // header name → target column, resolved to positional indexes.
        // Positions (not names) become the TEMP table's columns, so odd
        // header text — spaces, quotes, duplicates, unicode — can never
        // reach an SQL identifier.
        const colFor = new Map<ImportTargetColumn, number>();
        for (const [header, target] of Object.entries(mapping)) {
            if (!target || target === '__skip__') continue;
            if (!(IMPORT_TARGET_COLUMNS as readonly string[]).includes(target)) continue;
            const idx = headers.indexOf(header);
            if (idx >= 0) colFor.set(target as ImportTargetColumn, idx);
        }
        if (!colFor.has('email')) throw new Error('No email column mapped');

        await updateImportJob(jobId, {
            status: 'running', stage: 'copy',
            started_at: new Date().toISOString(), error_message: null,
        });

        client = await getPgPool().connect();
        // This session runs multi-minute COPY and merge statements. The
        // 8 s PostgREST statement_timeout that the rest of the app codes
        // against does not apply here, but role defaults might — clear
        // them explicitly.
        await client.query('SET statement_timeout = 0');
        await client.query('SET idle_in_transaction_session_timeout = 0');
        // TEMP tables are session-scoped, and pool.release() returns the
        // *session* to the pool — it does not end it. Two imports landing
        // on the same pooled connection inside getPgPool()'s 30 s
        // idleTimeoutMillis would therefore find the previous job's
        // _imp_stage still present and fail with "relation already
        // exists". (Intermittent by nature: spaced-out imports get a
        // fresh connection and look fine.) DISCARD TEMP drops every temp
        // table in the session, so we always start clean.
        await client.query('DISCARD TEMP');

        // ── Stage 1: stream Storage → TEMP table via COPY ────────────
        const stageCols = headers.map((_, i) => `c${i} text`).join(', ');
        await client.query(`CREATE TEMP TABLE _imp_stage (${stageCols})`);

        // How many fields the data rows actually have. COPY skips the
        // header line (HEADER true), so it is the data width that has to
        // match — see probeDataWidths for why these can differ.
        let copyWidth = headers.length;
        const probe = await probeDataWidths(objectPath!);
        if (probe.widths.length === 1 && probe.widths[0] < headers.length && probe.widths[0] > 0) {
            copyWidth = probe.widths[0];
            const dropped = headers.slice(copyWidth);
            const droppedAndMapped = dropped
                .map(h => ({ header: h, target: mapping[h] }))
                .filter(x => x.target && x.target !== '__skip__');

            // A dataless column is only worth refusing over when it would
            // make the import pointless. Blank cells already normalise to
            // NULL (see `sel()` below), so a column that is absent behaves
            // exactly like one that is empty in every row — which is what
            // this is. Failing on any mapping at all was too strict: it
            // rejected a 447MB file whose only offence was "List Name"
            // mapped to lead_list_name, a mapping the merge discards anyway
            // whenever the wizard supplied a list name.
            const fatal = droppedAndMapped.filter(x =>
                x.target === 'email' ||
                (x.target === 'lead_list_name' && !job.list_name)
            );
            if (fatal.length > 0) {
                const what = fatal.map(x => `"${x.header}" → ${x.target}`).join(', ');
                throw new Error(
                    `The file's header has ${headers.length} columns but every row has only ${copyWidth}, ` +
                    `so the trailing column(s) contain no data at all — and ${what} depends on one. ` +
                    (fatal.some(x => x.target === 'email')
                        ? `Without an email every row would be skipped, so nothing would import. `
                        : `Without it the contacts would have no list name. `) +
                    `Map that field to a column that has data, or re-export the file with this one populated.`
                );
            }

            const ignored = droppedAndMapped.filter(x => !fatal.includes(x));
            console.warn(
                `[import ${jobId}] header has ${headers.length} columns, data rows have ${copyWidth} ` +
                `(${probe.sampled} sampled) — ignoring trailing header(s): ${dropped.map(h => `"${h}"`).join(', ')}` +
                (ignored.length > 0
                    ? `; mapped but empty, so imported as NULL: ${ignored.map(x => `"${x.header}" → ${x.target}`).join(', ')}`
                    : '')
            );
        }
        // Naming the columns explicitly is what makes a short-but-consistent
        // file loadable: COPY then expects exactly this many fields and
        // leaves the rest of the row NULL, instead of failing on row 1.
        const copyColumnList = Array.from({ length: copyWidth }, (_, i) => `c${i}`).join(', ');

        const { data: signed, error: sErr } = await supabase.storage
            .from(IMPORT_BUCKET).createSignedUrl(objectPath!, 24 * 60 * 60);
        if (sErr || !signed?.signedUrl) throw new Error(`Could not read staged file: ${sErr?.message || 'unknown'}`);

        const resp = await fetch(signed.signedUrl);
        if (!resp.ok || !resp.body) throw new Error(`Could not download staged file (HTTP ${resp.status})`);

        const totalBytes = Number(job.file_size_bytes || 0);
        let bytesRead = 0;
        let lastTick = Date.now();
        const byteCounter = new Transform({
            transform(chunk: Buffer, _enc, cb) {
                bytesRead += chunk.length;
                // Debounced, fire-and-forget — a slow status write must
                // never stall the COPY pipe.
                if (Date.now() - lastTick > 2000) {
                    lastTick = Date.now();
                    updateImportJob(jobId, { progress_bytes: bytesRead }).catch(() => {});
                }
                cb(null, chunk);
            }
        });

        const copyStream = client.query(copyFrom(
            `COPY _imp_stage (${copyColumnList}) FROM STDIN WITH (FORMAT csv, HEADER true)`
        ));
        try {
            await streamPipeline(Readable.fromWeb(resp.body as any), byteCounter, copyStream);
        } catch (copyErr: any) {
            // Postgres' CSV reader is strict and its messages give no
            // hint about what a user should actually do. Translate the
            // common structural failures — they all mean "the file is
            // malformed", but the fix differs per case.
            const raw = String(copyErr?.message || copyErr);
            const at = ` (after ~${(bytesRead / 1024 / 1024).toFixed(1)} MB of ${(totalBytes / 1024 / 1024).toFixed(1)} MB)`;
            let friendly = raw;
            if (/unquoted newline/i.test(raw)) {
                friendly = `The file has a line break inside a field that isn't wrapped in quotes${at}. Re-export it from the source tool — most exporters quote such fields automatically.`;
            } else if (/extra data after last expected column/i.test(raw)) {
                friendly = `A row has more columns than the header${at}. Usually an unescaped comma in a field. Re-export with quoting enabled.`;
            } else if (/missing data for column/i.test(raw)) {
                // Deliberately does not say "truncated". The width mismatch
                // above is handled before we get here, so reaching this now
                // means the rows disagree with *each other* — and a file that
                // dies early is not truncated, it is inconsistent. Give the
                // position so that is obvious at a glance.
                const pct = totalBytes > 0 ? ((bytesRead / totalBytes) * 100).toFixed(1) : '?';
                friendly =
                    `A row has fewer columns than the rest of the file${at} — ${pct}% in. ` +
                    (Number(pct) < 5
                        ? `Failing this early means the file is not truncated; its rows are inconsistent with each other. `
                        : `If this is near the end, the file is likely truncated. `) +
                    `Header has ${headers.length} columns` +
                    (probe.widths.length > 0 ? `, sampled rows have ${probe.widths.join(' / ')}` : '') +
                    `. Re-export it from the source tool.`;
            } else if (/unterminated CSV quoted field/i.test(raw)) {
                friendly = `A quoted field is never closed${at}. There is probably a stray double-quote in the data.`;
            } else if (/invalid byte sequence|encoding/i.test(raw)) {
                friendly = `The file isn't valid UTF-8${at}. Re-save it as UTF-8 (Excel: "CSV UTF-8").`;
            }
            throw new Error(`${friendly}${friendly === raw ? '' : ` [postgres: ${raw}]`}`);
        }

        await updateImportJob(jobId, { progress_bytes: bytesRead || totalBytes });

        const { rows: [{ n: stagedRows }] } = await client.query<{ n: string }>(
            'SELECT count(*)::bigint AS n FROM _imp_stage'
        );
        const totalRows = Number(stagedRows);
        // Distinct stages from here on. These steps each take real time on a
        // 300k-row file, and reporting them all as 'merge' with 0 progress is
        // why a working import looked frozen.
        await updateImportJob(jobId, { stage: 'normalise', total_rows: totalRows });

        // ── Stage 2: normalise + classify, entirely in SQL ───────────
        // Blank cells become NULL (not ''), matching buildRow()'s
        // "empty cells are dropped" behaviour in POST /api/import.
        const sel = (t: ImportTargetColumn) =>
            colFor.has(t) ? `NULLIF(btrim(c${colFor.get(t)}), '')` : `NULL::text`;

        // An explicit list name always wins over a mapped column — same
        // precedence the wizard had (listNameOverride overwrote
        // mapped.lead_list_name on every row).
        const listNameExpr = job.list_name
            ? `$1::text`
            : (colFor.has('lead_list_name') ? `NULLIF(btrim(c${colFor.get('lead_list_name')}), '')` : `NULL::text`);
        const listParams = job.list_name ? [job.list_name] : [];

        const dataCols = IMPORT_TARGET_COLUMNS.filter(c => c !== 'lead_list_name');
        await client.query(`
            CREATE TEMP TABLE _imp_norm AS
            SELECT
                row_number() OVER () AS rn,
                ${dataCols.map(c => `${sel(c)} AS ${c}`).join(',\n                ')},
                ${listNameExpr} AS lead_list_name,
                ${IMPORT_EMAIL_REASON_SQL.split('%E%').join(sel('email'))} AS invalid_reason
            FROM _imp_stage
        `, listParams);

        const { rows: invalidRows } = await client.query<{ invalid_reason: string; n: string }>(
            `SELECT invalid_reason, count(*)::bigint AS n FROM _imp_norm
             WHERE invalid_reason IS NOT NULL GROUP BY 1`
        );
        const invalidByReason: Record<string, number> = {};
        let invalidCount = 0;
        for (const r of invalidRows) {
            invalidByReason[r.invalid_reason] = Number(r.n);
            invalidCount += Number(r.n);
        }

        await updateImportJob(jobId, { stage: 'dedupe' });

        // Within-file dedup. Keeps the FIRST occurrence (ORDER BY rn),
        // matching the old seenInChunk behaviour — except this now sees
        // the whole file at once, so duplicates spanning what used to be
        // a chunk boundary are caught properly instead of leaking
        // through to the DB pre-check.
        await client.query(`
            CREATE TEMP TABLE _imp_valid AS
            SELECT row_number() OVER (ORDER BY d.rn) AS vid, d.*
            FROM (
                SELECT DISTINCT ON (lower(email)) *
                FROM _imp_norm WHERE invalid_reason IS NULL
                ORDER BY lower(email), rn
            ) d
        `);
        await client.query('CREATE INDEX ON _imp_valid (vid)');

        const { rows: [{ n: dedupedStr }] } = await client.query<{ n: string }>(
            'SELECT count(*)::bigint AS n FROM _imp_valid'
        );
        const dedupedRows = Number(dedupedStr);
        const withinFileDupes = Math.max(0, (totalRows - invalidCount) - dedupedRows);

        // Which existing lists the pre-existing emails came from. Uses
        // the contacts_email_unique index, so this is an index join even
        // at millions of rows.
        const { rows: breakdownRows } = await client.query<{ src: string | null; n: string }>(`
            SELECT c.lead_list_name AS src, count(*)::bigint AS n
            FROM _imp_valid v JOIN contacts c ON c.email = v.email
            GROUP BY 1
        `);
        const crossListBreakdown: Record<string, number> = {};
        let crossListDupes = 0;
        await updateImportJob(jobId, { stage: 'analyse' });
        for (const r of breakdownRows) {
            // Same-list matches are a re-import of the same list, not a
            // cross-list collision — counted as duplicates but kept out
            // of the "which other list had this" breakdown.
            if (job.list_name && r.src === job.list_name) continue;
            crossListBreakdown[r.src || '(unknown list)'] = Number(r.n);
            crossListDupes += Number(r.n);
        }

        // ── Stage 3: batched merge ───────────────────────────────────
        // listName -> counts actually written, taken from the merge's
        // RETURNING so every list that received rows can be registered in
        // import history — including one named by a mapped CSV column.
        const perList = new Map<string, { inserted: number; updated: number }>();
        const insertCols = ['contact_id', ...IMPORT_TARGET_COLUMNS];
        const selectExprs = ['gen_random_uuid()', ...IMPORT_TARGET_COLUMNS.map(c => `b.${c}`)];
        // COALESCE so a blank cell in the CSV never wipes data that is
        // already on the contact — only a non-empty value overwrites.
        const updateSet = IMPORT_TARGET_COLUMNS
            .filter(c => c !== 'email')
            .map(c => `${c} = COALESCE(EXCLUDED.${c}, contacts.${c})`).join(', ');
        const conflictClause = job.overwrite_duplicates
            ? `DO UPDATE SET ${updateSet}`
            : `DO NOTHING`;

        let inserted = 0;
        let updated = 0;
        // total_rows becomes the number of rows this phase will actually
        // write. It was the file's row count, but progress counts deduped
        // rows, so the bar could never reach 100% — a 83,428-row import
        // finished at 82,753/83,428. The completion update below restores
        // total_rows to the file count, which is what the history row wants.
        await updateImportJob(jobId, { stage: 'merge', progress_rows: 0, total_rows: dedupedRows });
        for (let offset = 0; offset < dedupedRows; offset += IMPORT_MERGE_BATCH) {
            const { rows } = await client.query<{ was_insert: boolean; lead_list_name: string | null }>(`
                WITH b AS (
                    SELECT * FROM _imp_valid WHERE vid > $1 AND vid <= $2
                )
                INSERT INTO contacts (${insertCols.join(', ')})
                SELECT ${selectExprs.join(', ')} FROM b
                ON CONFLICT (email) ${conflictClause}
                RETURNING (xmax = 0) AS was_insert, lead_list_name
            `, [offset, offset + IMPORT_MERGE_BATCH]);
            for (const r of rows) {
                if (r.was_insert) inserted++; else updated++;
                // Attribute per list. When the list name comes from a mapped
                // CSV column rather than the wizard's override, a single file
                // can legitimately write several lists — and every one of them
                // has to end up in import history, or the contacts are
                // invisible in the UI even though they imported fine.
                const key = r.lead_list_name || '';
                const acc = perList.get(key) || { inserted: 0, updated: 0 };
                if (r.was_insert) acc.inserted++; else acc.updated++;
                perList.set(key, acc);
            }
            await updateImportJob(jobId, {
                progress_rows: Math.min(offset + IMPORT_MERGE_BATCH, dedupedRows),
                inserted_count: inserted, updated_count: updated,
            });
        }

        // Rows that already existed and were left alone (DO NOTHING) are
        // duplicates; with overwrite on they show up as updates instead.
        const duplicates = job.overwrite_duplicates ? 0 : (dedupedRows - inserted);

        // Free the staging tables before handing the session back — for a
        // 1 GB import they hold ~1.1 GB of temp space, and leaving that
        // pinned until the connection happens to idle out is wasteful.
        await client.query('DISCARD TEMP').catch(() => { /* best effort */ });
        client.release();
        clientReleased = true;
        client = null;

        await updateImportJob(jobId, {
            status: 'completed', stage: null,
            progress_rows: dedupedRows, total_rows: totalRows,
            inserted_count: inserted, updated_count: updated,
            duplicate_count: duplicates + withinFileDupes,
            within_file_dupes: withinFileDupes,
            cross_list_dupes: crossListDupes,
            invalid_count: invalidCount,
            invalid_by_reason: invalidByReason,
            cross_list_breakdown: crossListBreakdown,
            completed_at: new Date().toISOString(),
        });
        succeeded = true;

        // Register in import history. Reuses POST /api/import-lists over
        // loopback so the name-merge, dedup-stats and stats-refresh
        // behaviour stays byte-identical to the old client-side call
        // rather than being reimplemented here.
        // Register EVERY list that actually received rows, not just the name
        // typed in the wizard.
        //
        // Previously this keyed solely off job.list_name, so when the list name
        // came from a mapped CSV column instead — the `Lead List Name` header
        // auto-maps, and a 59,539-row Apollo file carried "Apollo Good
        // industries 100k" on every row — the 42,114 contacts imported
        // correctly but no import_lists row was ever created. They were
        // invisible in Import History, the list the user had named showed 0,
        // and re-importing reported everything as duplicates because the
        // contacts were already there under a name nothing displayed.
        //
        // perList comes from the merge's RETURNING, so these counts are what
        // was really written rather than what was attempted.
        const registrations: { name: string; inserted: number; updated: number }[] =
            job.list_name
                ? [{ name: job.list_name, inserted, updated }]
                : Array.from(perList.entries())
                    .filter(([name]) => name)
                    .map(([name, c]) => ({ name, inserted: c.inserted, updated: c.updated }));

        if (registrations.length === 0 && invalidCount > 0 && job.list_name) {
            registrations.push({ name: job.list_name, inserted: 0, updated: 0 });
        }
        if (!job.list_name && registrations.length > 0) {
            addServerLog(
                `📥 Import ${jobId}: list name came from a mapped CSV column, not the wizard — registered ${registrations.map(r => `"${r.name}" (${r.inserted + r.updated})`).join(', ')}.`,
                'Sync', 'warn'
            );
        }

        for (const reg of registrations) {
            if (reg.inserted + reg.updated === 0 && invalidCount === 0) continue;
            try {
                const r = await fetch(`http://127.0.0.1:${PORT}/api/import-lists`, {
                    method: 'POST',
                    headers: { 'Content-Type': 'application/json', [INTERNAL_API_HEADER]: INTERNAL_API_TOKEN },
                    body: JSON.stringify({
                        name: reg.name,
                        contact_count: reg.inserted + reg.updated,
                        // The dedup breakdown is computed for the file as a
                        // whole and cannot be split across lists, so only
                        // attach it when the file produced exactly one.
                        dedup_stats: registrations.length === 1 ? {
                            total_rows: totalRows, inserted: reg.inserted, updated: reg.updated,
                            within_file_dupes: withinFileDupes,
                            cross_list_dupes: crossListDupes,
                            invalid: invalidCount,
                            source_breakdown: crossListBreakdown,
                            invalid_breakdown: invalidByReason,
                        } : {
                            total_rows: reg.inserted + reg.updated,
                            inserted: reg.inserted, updated: reg.updated,
                            within_file_dupes: 0, cross_list_dupes: 0, invalid: 0,
                            source_breakdown: {}, invalid_breakdown: {},
                        },
                    }),
                });
                if (!r.ok) {
                    console.warn(`[import-job ${jobId}] import-lists registration failed: HTTP ${r.status} ${await r.text()}`);
                }
            } catch (e: any) {
                console.warn(`[import-job ${jobId}] import-lists registration failed: ${e?.message}`);
            }
        }

        const listLabel = registrations.length === 1
            ? registrations[0].name
            : registrations.length > 1
                ? `${registrations.length} lists`
                : '(no list)';
        addServerLog(
            `📥 Import "${listLabel}" complete: ${inserted} new, ${updated} updated, ${duplicates + withinFileDupes} duplicates, ${invalidCount} invalid.`,
            'Sync', 'info'
        );
        console.log(`[import-job ${jobId}] done: ${totalRows} rows staged → ${inserted} inserted, ${updated} updated`);
    } catch (err: any) {
        console.error(`[import-job ${jobId}] failed:`, err);
        await updateImportJob(jobId, {
            status: 'failed', stage: null,
            error_message: String(err?.message || err).slice(0, 1000),
            completed_at: new Date().toISOString(),
        });
    } finally {
        // Drop rather than return a client that may be mid-COPY — a
        // half-finished COPY leaves the backend in an indeterminate
        // protocol state.
        if (client && !clientReleased) {
            try { client.release(new Error('contact import aborted')); } catch { /* already gone */ }
        }
        // Delete the staged object ONLY after a verified success. A
        // failed import keeps its bytes so the user can retry the merge
        // without re-uploading a gigabyte — that durability is the whole
        // reason the file went to Storage first. The TTL sweep collects
        // it if they never come back.
        if (succeeded && objectPath) {
            const { error: rmErr } = await supabase.storage.from(IMPORT_BUCKET).remove([objectPath]);
            if (rmErr) console.warn(`[import-job ${jobId}] could not remove staged object: ${rmErr.message}`);
        }
        copySlot.busy = false;
        copySlot.holder = null;
    }
}

// ── Cleanup ─────────────────────────────────────────────────────────
// Expired jobs lose their staged object and their row. Also revives the
// queue and fails jobs orphaned mid-run by a restart — without this a
// killed worker would leave a job stuck on 'running' forever.
async function cleanupExpiredImportJobs() {
    try {
        const { data: expired } = await supabase
            .from('contact_import_jobs').select('id,storage_path')
            .lt('expires_at', new Date().toISOString());
        for (const r of (expired || []) as { id: string; storage_path: string | null }[]) {
            if (r.storage_path) {
                await supabase.storage.from(IMPORT_BUCKET).remove([r.storage_path]).catch(() => {});
            }
            await supabase.from('contact_import_jobs').delete().eq('id', r.id);
        }
        if ((expired || []).length > 0) {
            console.log(`[import-cleanup] removed ${(expired || []).length} expired import job(s)`);
        }

        // Belt-and-braces on the happy path. The worker deletes an
        // object as soon as its merge is verified, but that delete is
        // best-effort — a transient Storage blip there would otherwise
        // strand a full-size CSV until the 24 h TTL. Catch those on the
        // next tick instead, and null the path so we stop retrying once
        // it's gone.
        const { data: doneWithFiles } = await supabase
            .from('contact_import_jobs').select('id,storage_path')
            .eq('status', 'completed').not('storage_path', 'is', null);
        for (const r of (doneWithFiles || []) as { id: string; storage_path: string }[]) {
            const { error: rmErr } = await supabase.storage.from(IMPORT_BUCKET).remove([r.storage_path]);
            if (!rmErr) await updateImportJob(r.id, { storage_path: null });
        }
        if ((doneWithFiles || []).length > 0) {
            console.log(`[import-cleanup] swept ${(doneWithFiles || []).length} object(s) left by completed jobs`);
        }

        // Orphan sweep: objects in the bucket with no job row at all.
        // The TTL pass above can only find objects it has a row for, so
        // anything whose row vanished another way (manual DB cleanup, a
        // failed insert after the upload landed) would otherwise sit in
        // the bucket forever. Same reasoning as the export path's
        // orphan-file sweep over CSV_FILES_DIR.
        //
        // The 1 h grace matters: a job row is created *before* its
        // upload, but only writes storage_path afterwards, so a
        // just-created object can briefly look unreferenced.
        try {
            const objects = await listAllImportObjects();
            if (objects.length > 0) {
                const { data: rows } = await supabase
                    .from('contact_import_jobs').select('storage_path');
                const known = new Set((rows || []).map((r: any) => r.storage_path).filter(Boolean));
                const graceCutoff = Date.now() - 60 * 60 * 1000;
                const orphans = objects
                    .filter(o => !known.has(o.name))
                    .filter(o => !o.created_at || new Date(o.created_at).getTime() < graceCutoff)
                    .map(o => o.name);
                // remove() takes a batch; chunk so a big backlog can't
                // blow the request size.
                for (let i = 0; i < orphans.length; i += 100) {
                    await supabase.storage.from(IMPORT_BUCKET).remove(orphans.slice(i, i + 100));
                }
                if (orphans.length > 0) {
                    console.log(`[import-cleanup] removed ${orphans.length} orphaned staged object(s)`);
                }
            }
        } catch (e: any) {
            console.warn(`[import-cleanup] orphan sweep failed: ${e?.message || e}`);
        }

        // A 'running' job with no progress for 30 min means the worker
        // died (redeploy, OOM). Fail it so the slot and the UI unstick;
        // the staged object survives for a retry.
        const staleCutoff = new Date(Date.now() - 30 * 60 * 1000).toISOString();
        const { data: stale } = await supabase
            .from('contact_import_jobs').select('id')
            .eq('status', 'running').lt('started_at', staleCutoff);
        for (const r of (stale || []) as { id: string }[]) {
            await updateImportJob(r.id, {
                status: 'failed',
                error_message: 'Worker stalled (server restart?) — the uploaded file is still staged, press Import to retry.',
                completed_at: new Date().toISOString(),
            });
            console.log(`[import-cleanup] marked stale running import ${r.id} as failed`);
        }

        drainImportQueue();
    } catch (err: any) {
        console.error('[import-cleanup] error:', err.message || err);
    }
}

setInterval(cleanupExpiredImportJobs, 5 * 60 * 1000);

// ── Memory telemetry ────────────────────────────────────────────────
// The instance has been OOM-killed repeatedly (Jul 30 x2, Aug 3, Aug 4,
// Aug 5) on a straight-line climb of ~233 MB/h, and the process emitted
// no memory signal at all — the only evidence was Render's graph after
// the fact. Every number below is cheap; the point is that the NEXT
// occurrence is diagnosable from the logs instead of inferred from a
// chart.
//
// The context provider ties each sample to what the process was doing, so
// a climb can be attributed to a subsystem rather than guessed at.
setMemoryContextProvider(() => ({
    bucketing_runs_tracked: runAbortControllers.size,
    export_jobs: exportJobs.size,
    delete_jobs: deleteJobs.size,
    copy_slot: copySlot.busy ? (copySlot.holder || 'busy') : 'idle',
    pipeline_processing: jobStats.isProcessing,
    pipeline_queued: jobStats.queued,
}));
startMemoryMonitor({ log: addServerLog });

// Current memory picture. Read-only and allocation-free enough to be
// polled while chasing a leak.
app.get('/api/diagnostics/memory', (_req, res) => {
    try {
        res.json({ now: memorySnapshot(), history: memoryHistory() });
    } catch (err: any) {
        res.status(500).json({ error: err.message });
    }
});

// Heap snapshot on demand. NEVER automatic: v8.writeHeapSnapshot() blocks
// the event loop for seconds and writes a file around the size of the live
// heap, which on this box (~2 GB disk, 4 GB RAM) would turn one incident
// into two. Call it deliberately, while watching, then download and open
// the file in Chrome DevTools -> Memory.
app.post('/api/diagnostics/heap-snapshot', (_req, res) => {
    try {
        const before = memorySnapshot();
        const out = writeHeapSnapshotTo(path.join(EXPORTS_DIR, 'heap-snapshots'));
        addServerLog(`🧠 heap snapshot written: ${out.file} (${Math.round(out.bytes / 1024 / 1024)} MB)`, 'Memory', 'warn');
        res.json({ ...out, mb: Math.round(out.bytes / 1024 / 1024), rss_mb_at_capture: before.rss_mb });
    } catch (err: any) {
        res.status(500).json({ error: err.message });
    }
});
cleanupExpiredImportJobs().catch(() => {});

// Delete a bucketing run. All run-scoped child tables
// (bucket_industry_map, bucket_assignments, bucket_contact_map,
// bucket_library_run_links, bucketing_run_logs, bucketing_csv_jobs) have
// ON DELETE CASCADE on bucketing_run_id, so a single parent DELETE wipes
// every per-contact taxonomy + bucket assignment for the run. Per-contact
// data does not live anywhere outside these tables, so the contacts in
// the run's lists end up with no leftover bucket / taxonomy rows after
// this — which is the user-defined invariant for the Delete button.
//
// We do three things on top of the bare DELETE:
//   1. Refuse to delete while a worker is mid-flight (status in
//      taxonomy_pending / assigning). Otherwise we'd race a live write
//      and could leave the DB in a partially-purged state.
//   2. Abort the run's AbortController if one exists, so the worker
//      stops issuing LLM calls the moment the user confirms delete.
//   3. Unlink any local CSV export files referenced by the run's
//      bucketing_csv_jobs rows — those live on disk under EXPORTS_DIR
//      and CASCADE doesn't clean them up.
app.delete('/api/bucketing/runs/:id', async (req, res) => {
    const id = req.params.id;
    try {
        const { data: run, error: runErr } = await supabase
            .from('bucketing_runs').select('status').eq('id', id).maybeSingle();
        if (runErr) return res.status(500).json({ error: runErr.message });
        if (!run) return res.status(404).json({ error: 'Run not found' });

        if (run.status === 'taxonomy_pending' || run.status === 'assigning') {
            return res.status(409).json({
                error: `Cannot delete a run while ${run.status === 'assigning' ? 'Phase 1b' : 'Phase 1a'} is in progress. Cancel the run first, then delete.`
            });
        }

        // Step 2: signal any in-flight worker for this run to stop. Safe
        // no-op if no controller was registered (e.g. older runs).
        const ac = runAbortControllers.get(id);
        if (ac) { try { ac.abort(); } catch { /* ignore */ } runAbortControllers.delete(id); }

        // Step 3: unlink CSV export files BEFORE the cascade nukes the
        // bucketing_csv_jobs rows we need to read paths from.
        const { data: csvJobs } = await supabase
            .from('bucketing_csv_jobs')
            .select('storage_path')
            .eq('bucketing_run_id', id);
        for (const j of (csvJobs || []) as { storage_path: string | null }[]) {
            if (j.storage_path) {
                try { await fsp.unlink(j.storage_path); }
                catch { /* file already gone — fine */ }
            }
        }

        const { error } = await supabase.from('bucketing_runs').delete().eq('id', id);
        if (error) return res.status(500).json({ error: error.message });
        res.json({ ok: true });
    } catch (err: any) {
        res.status(500).json({ error: err.message });
    }
});

// ============================================
// BUCKET LIBRARY — reusable buckets across runs
// ============================================

app.get('/api/bucketing/library', async (req, res) => {
    try {
        const includeArchived = String(req.query.include_archived || '').toLowerCase() === 'true';
        const buckets = await listLibrary(supabase, { includeArchived });
        res.json({ buckets });
    } catch (err: any) {
        res.status(500).json({ error: err.message });
    }
});

app.post('/api/bucketing/library', async (req, res) => {
    try {
        const bucket = await upsertLibraryBucket(supabase, req.body || {});
        res.json(bucket);
    } catch (err: any) {
        res.status(400).json({ error: err.message });
    }
});

// Bulk import from a newline+pipe text blob:
//   "SEO Agency"
//   "SEO Agency | Agency"
//   "SEO Agency | Agency | Performance + content marketing for B2B"
app.post('/api/bucketing/library/bulk-import', async (req, res) => {
    try {
        const text = String((req.body || {}).text || '');
        if (!text.trim()) return res.status(400).json({ error: 'text is required' });
        const result = await bulkImportLibraryFromText(supabase, text);
        res.json(result);
    } catch (err: any) {
        res.status(400).json({ error: err.message });
    }
});

app.patch('/api/bucketing/library/:id/archive', async (req, res) => {
    try {
        const archived = !!(req.body || {}).archived;
        await archiveLibraryBucket(supabase, req.params.id, archived);
        res.json({ ok: true, archived });
    } catch (err: any) {
        res.status(400).json({ error: err.message });
    }
});

app.delete('/api/bucketing/library/:id', async (req, res) => {
    try {
        await deleteLibraryBucket(supabase, req.params.id);
        res.json({ ok: true });
    } catch (err: any) {
        res.status(400).json({ error: err.message });
    }
});

// POST (not DELETE) so the request body travels reliably through every
// proxy — DELETE-with-body is spec-iffy. Mirrors the existing
// bulk-import endpoint shape.
app.post('/api/bucketing/library/bulk-delete', async (req, res) => {
    try {
        const ids: string[] = Array.isArray((req.body || {}).ids) ? req.body.ids : [];
        if (ids.length === 0) return res.status(400).json({ error: 'ids array required' });
        const result = await bulkDeleteLibraryBuckets(supabase, ids);
        res.json({ ok: true, ...result });
    } catch (err: any) {
        res.status(400).json({ error: err.message });
    }
});

// Rename. 409 on duplicate name (LibraryRenameConflictError); 400 on
// validation; 500 on anything else. Done as a separate endpoint instead
// of folded into upsert so the UI can show inline duplicate-name errors
// without hijacking the broader save flow.
app.patch('/api/bucketing/library/:id/rename', async (req, res) => {
    try {
        const name = String((req.body || {}).name || '');
        const updated = await renameLibraryBucket(supabase, req.params.id, name);
        res.json({ ok: true, bucket: updated });
    } catch (err: any) {
        if (err instanceof LibraryRenameConflictError) {
            return res.status(409).json({ error: err.message });
        }
        res.status(400).json({ error: err.message });
    }
});

// Save selected buckets from a completed run into the library.
app.post('/api/bucketing/runs/:id/save-to-library', async (req, res) => {
    try {
        const bucketNames: string[] = Array.isArray((req.body || {}).bucket_names) ? req.body.bucket_names : [];
        if (bucketNames.length === 0) return res.status(400).json({ error: 'bucket_names array required' });
        const result = await saveRunBucketsToLibrary(supabase, req.params.id, bucketNames);
        res.json(result);
    } catch (err: any) {
        res.status(400).json({ error: err.message });
    }
});

// ============================================
// TAXONOMY LIBRARY — editable Identity / Sub-Identity / Sector lists
// ============================================
//
// The Phase 1a tagger reads these tables every run as the allowed set
// of tags. AI-proposed additions (created_by='ai') surface in the
// Review screen with Accept / Reject controls.

const TAXONOMY_TABLES = {
    identities: 'taxonomy_identities',
    sub_identities: 'taxonomy_sub_identities',
    sectors: 'taxonomy_sectors'
} as const;

type TaxonomyKind = keyof typeof TAXONOMY_TABLES;

function pickTaxonomyTable(kind: string): string | null {
    return (TAXONOMY_TABLES as any)[kind] || null;
}

// Map a taxonomy kind to (column on bucket_industry_map, is_new_* flag).
// Used by accept-with-edit and Route-to-existing to rewrite a run's
// orphan rows so the rejected/renamed name no longer surfaces as a
// pending proposal.
const TAXONOMY_LAYER_COLS: Record<string, { col: string; flag: string }> = {
    identities:     { col: 'primary_identity', flag: 'is_new_identity' },
    sub_identities: { col: 'sub_identity',     flag: 'is_new_sub_identity' },
    sectors:        { col: 'sector',           flag: 'is_new_sector' }
};

app.get('/api/bucketing/taxonomy', async (_req, res) => {
    try {
        const [idRes, chRes, secRes] = await Promise.all([
            supabase.from('taxonomy_identities').select('*').order('sort_order').order('name'),
            supabase.from('taxonomy_sub_identities').select('*').order('sort_order').order('name'),
            supabase.from('taxonomy_sectors').select('*').order('sort_order').order('name')
        ]);
        if (idRes.error) throw new Error(idRes.error.message);
        if (chRes.error) throw new Error(chRes.error.message);
        if (secRes.error) throw new Error(secRes.error.message);
        res.json({
            identities: idRes.data || [],
            sub_identities: chRes.data || [],
            sectors: secRes.data || []
        });
    } catch (err: any) {
        res.status(500).json({ error: err.message });
    }
});

app.post('/api/bucketing/taxonomy/:kind', async (req, res) => {
    try {
        const kind = req.params.kind;
        const table = pickTaxonomyTable(kind);
        if (!table) return res.status(400).json({ error: 'unknown taxonomy kind' });
        const body = req.body || {};
        const name = String(body.name || '').trim();
        if (!name) return res.status(400).json({ error: 'name is required' });

        const row: any = {
            name,
            description: typeof body.description === 'string' ? body.description : null,
            created_by: body.created_by === 'ai' ? 'ai' : 'user',
            archived: false,
            updated_at: new Date().toISOString()
        };
        let parentIdentity: string | null = null;
        if (kind === 'identities') {
            row.is_disqualified = !!body.is_disqualified;
        }
        if (kind === 'sub_identities') {
            parentIdentity = String(body.parent_identity || '').trim();
            if (!parentIdentity) return res.status(400).json({ error: 'parent_identity is required for sub-identities' });
            row.parent_identity = parentIdentity;
        }
        if (kind === 'sectors') {
            row.synonyms = typeof body.synonyms === 'string' ? body.synonyms : null;
        }
        const { data, error } = await supabase.from(table).upsert(row, { onConflict: 'name' }).select().single();
        if (error) return res.status(400).json({ error: error.message });

        // Accept-with-edit: when called with run_id, also rewrite the run's
        // bucket_industry_map rows so the orphan flag clears immediately.
        // original_name is the proposal's name as it appears in the panel
        // (may differ from `name` if the user renamed on accept). When
        // omitted, falls back to `name` — accept-without-rename still gets
        // the orphan-clearing rewrite, which is the right behavior.
        const runId = typeof body.run_id === 'string' ? body.run_id.trim() : '';
        let rewritten = 0;
        if (runId) {
            const layer = TAXONOMY_LAYER_COLS[kind];
            const fromName = String(body.original_name || name).trim();
            // Server-side, timeout-hardened rewrite. Done in the RPC (not a
            // PostgREST `UPDATE ... .select()`) because at volume the row set
            // is the whole run partition and the caller-role statement_timeout
            // cancels the update mid-flight — the library row would commit but
            // the run rewrite fail ("library row saved but run rewrite
            // failed: canceling statement due to statement timeout"). Sub-
            // identity accept also rewrites primary_identity so the
            // (identity, sub_identity) pair stays consistent; identity/sector
            // accepts leave the parent column alone (p_set_parent = null).
            const { data: rewrittenCount, error: rewriteErr } = await supabase.rpc('rewrite_proposed_tag', {
                p_run_id: runId,
                p_match_col: layer.col,
                p_match_name: fromName,
                p_match_flag: layer.flag,
                p_set_col: layer.col,
                p_set_name: name,
                p_set_flag: layer.flag,
                p_also_clear_flag: null,
                p_set_parent: kind === 'sub_identities' && parentIdentity ? parentIdentity : null,
            });
            if (rewriteErr) {
                return res.status(400).json({ error: `library row saved but run rewrite failed: ${rewriteErr.message}` });
            }
            rewritten = Number(rewrittenCount) || 0;
        }
        res.json({ ...data, rewritten });
    } catch (err: any) {
        res.status(400).json({ error: err.message });
    }
});

app.patch('/api/bucketing/taxonomy/:kind/:id', async (req, res) => {
    try {
        const table = pickTaxonomyTable(req.params.kind);
        if (!table) return res.status(400).json({ error: 'unknown taxonomy kind' });
        const update: any = { updated_at: new Date().toISOString() };
        const body = req.body || {};
        if (typeof body.name === 'string' && body.name.trim()) update.name = body.name.trim();
        if (typeof body.description === 'string') update.description = body.description;
        if (typeof body.archived === 'boolean') update.archived = body.archived;
        if (typeof body.created_by === 'string') update.created_by = body.created_by;
        if (req.params.kind === 'identities' && typeof body.is_disqualified === 'boolean') {
            update.is_disqualified = body.is_disqualified;
        }
        if (req.params.kind === 'sub_identities' && typeof body.parent_identity === 'string' && body.parent_identity.trim()) {
            update.parent_identity = body.parent_identity.trim();
        }
        if (req.params.kind === 'sectors' && typeof body.synonyms === 'string') {
            update.synonyms = body.synonyms;
        }
        const { data, error } = await supabase.from(table).update(update).eq('id', req.params.id).select().single();
        if (error) return res.status(400).json({ error: error.message });
        res.json(data);
    } catch (err: any) {
        res.status(400).json({ error: err.message });
    }
});

app.delete('/api/bucketing/taxonomy/:kind/:id', async (req, res) => {
    try {
        const table = pickTaxonomyTable(req.params.kind);
        if (!table) return res.status(400).json({ error: 'unknown taxonomy kind' });
        const { error } = await supabase.from(table).delete().eq('id', req.params.id);
        if (error) return res.status(400).json({ error: error.message });
        res.json({ ok: true });
    } catch (err: any) {
        res.status(400).json({ error: err.message });
    }
});

// Route-to-existing: rewrite a run's orphan rows for a proposed name to
// point at an existing library entry instead. Doesn't touch the library —
// purely a per-run mapping so the contacts stop being orphans without
// inflating the library with a near-duplicate.
app.post('/api/bucketing/runs/:runId/proposed-tags/:layer/remap', async (req, res) => {
    try {
        const fromLayerKey = req.params.layer;
        const fromLayer = TAXONOMY_LAYER_COLS[fromLayerKey];
        if (!fromLayer) return res.status(400).json({ error: 'unknown layer' });
        const body = req.body || {};
        const fromName = String(body.from_name || '').trim();
        const toName = String(body.to_name || '').trim();
        if (!fromName || !toName) return res.status(400).json({ error: 'from_name and to_name are required' });

        // Cross-layer routing: the proposal lives on one layer but the user
        // (or AI suggester) wants to route to an entry on a different layer.
        // Currently supported direction: identity proposal → sub-identity
        // target. The remap then atomically rewrites BOTH primary_identity
        // (= target's parent) AND sub_identity (= target name) on every
        // matching row, and clears both is_new_* flags. Same-layer routes
        // (the existing behaviour) leave `to_layer` undefined.
        const toLayerKey = String(body.to_layer || fromLayerKey);
        const crossLayer = toLayerKey !== fromLayerKey;
        if (crossLayer && !(fromLayerKey === 'identities' && toLayerKey === 'sub_identities')) {
            return res.status(400).json({ error: `cross-layer remap ${fromLayerKey} → ${toLayerKey} not supported` });
        }
        const targetTable = pickTaxonomyTable(toLayerKey);
        const targetLayer = TAXONOMY_LAYER_COLS[toLayerKey];
        if (!targetTable || !targetLayer) return res.status(400).json({ error: 'unknown to_layer' });

        // Sub-identity names aren't globally unique (the same name can live
        // under multiple parents). When the target is a sub-identity, the
        // caller MUST send to_parent so we can disambiguate the lookup.
        let libQuery = supabase
            .from(targetTable)
            .select('name,archived' + (toLayerKey === 'sub_identities' ? ',parent_identity' : ''))
            .eq('name', toName);
        const requestedParent = String(body.to_parent || '').trim();
        if (toLayerKey === 'sub_identities' && requestedParent) {
            libQuery = libQuery.eq('parent_identity', requestedParent);
        }
        const { data: libRowData, error: libErr } = await libQuery.maybeSingle();
        if (libErr) return res.status(400).json({ error: libErr.message });
        const libRow = libRowData as { name?: string; archived?: boolean; parent_identity?: string } | null;
        if (!libRow || libRow.archived) {
            return res.status(404).json({ error: `target "${toName}" is not in the ${toLayerKey} library` });
        }

        // Build the column update. Same-layer route writes one column +
        // clears one flag. Sub-identity target (same-layer or cross-layer)
        // also rewrites primary_identity so the parent stays consistent
        // with the chosen sub. Cross-layer also clears the source layer's
        // is_new_* flag so the proposal stops surfacing for re-action.
        const alsoClearFlag = crossLayer ? fromLayer.flag : null;
        let setParent: string | null = null;
        if (toLayerKey === 'sub_identities') {
            const targetParent = requestedParent || String(libRow.parent_identity || '').trim();
            if (!targetParent) return res.status(400).json({ error: 'to_parent missing and library entry has no parent_identity' });
            setParent = targetParent;
        }

        // Server-side, timeout-hardened rewrite — see rewrite_proposed_tag /
        // migration 20260715. Matches on the from-layer (col + flag), writes
        // the to-layer, and for cross-layer routes clears the from-layer flag
        // too. Was a PostgREST `UPDATE ... .select()` that cancelled on the
        // caller-role statement_timeout at volume.
        const { data: rewrittenCount, error } = await supabase.rpc('rewrite_proposed_tag', {
            p_run_id: req.params.runId,
            p_match_col: fromLayer.col,
            p_match_name: fromName,
            p_match_flag: fromLayer.flag,
            p_set_col: targetLayer.col,
            p_set_name: toName,
            p_set_flag: targetLayer.flag,
            p_also_clear_flag: alsoClearFlag,
            p_set_parent: setParent,
        });
        if (error) return res.status(400).json({ error: error.message });
        res.json({ ok: true, rewritten: Number(rewrittenCount) || 0, to_name: toName, to_layer: toLayerKey });
    } catch (err: any) {
        res.status(400).json({ error: err.message });
    }
});

// AI-proposed additions surfaced from Phase 1a results — `is_new_*=true`
// rows in bucket_industry_map for a run. Returns a deduped list per kind,
// plus any AI-suggested routings stored on the run (for the
// "Suggest routings with AI" pre-fill UX). The latter two fields are
// additive — older clients ignore them.
app.get('/api/bucketing/runs/:id/proposed-tags', async (req, res) => {
    try {
        const proposals = await loadRunProposals(supabase, req.params.id);
        const { data: run } = await supabase
            .from('bucketing_runs')
            .select('ai_proposal_suggestions, ai_proposal_suggestions_status')
            .eq('id', req.params.id)
            .maybeSingle();
        res.json({
            ...proposals,
            ai_suggestions: run?.ai_proposal_suggestions ?? null,
            ai_suggestions_status: run?.ai_proposal_suggestions_status ?? null,
        });
    } catch (err: any) {
        res.status(500).json({ error: err.message });
    }
});

// AI route-suggestion pass. Manual button on the proposals panel. Asks
// Claude Opus 4.7 to decide route_to vs. accept_as_new for every
// proposal on the run, then persists the result so the panel can
// pre-fill dropdowns / pre-tick checkboxes. Re-clickable (overwrites
// the previous suggestion blob). Concurrency lock via an in-memory Set
// AND a `running` flag on bucketing_runs, so two tabs racing the same
// run get a clean 409 instead of two parallel LLM calls.
const suggestRoutingsLocks = new Set<string>();
app.post('/api/bucketing/runs/:id/suggest-routings', async (req, res) => {
    const runId = req.params.id;
    if (!runId) return res.status(400).json({ error: 'runId is required' });
    try {
        const { data: run, error: rerr } = await supabase
            .from('bucketing_runs')
            .select('id, ai_proposal_suggestions_status')
            .eq('id', runId)
            .maybeSingle();
        if (rerr) return res.status(500).json({ error: rerr.message });
        if (!run) return res.status(404).json({ error: 'run not found' });

        if (suggestRoutingsLocks.has(runId) || run.ai_proposal_suggestions_status === 'running') {
            return res.status(409).json({ error: 'suggestion job already running for this run' });
        }
        suggestRoutingsLocks.add(runId);
        await supabase
            .from('bucketing_runs')
            .update({ ai_proposal_suggestions_status: 'running' })
            .eq('id', runId);

        // Reuse the per-run AbortController so "Cancel run" also kills
        // any in-flight Anthropic call from this job.
        const ac = getOrCreateRunAbortController(runId);
        const ctx = {
            log: (m: string, level?: 'info' | 'warn') => {
                if (level === 'warn') console.warn(`[suggest-routings ${runId}] ${m}`);
                else console.log(`[suggest-routings ${runId}] ${m}`);
            },
            abortSignal: ac.signal,
        };

        try {
            const result = await suggestProposalRoutings(supabase, runId, ctx);
            res.json({
                ok: true,
                counts: result.counts,
                cost_usd: result.costUsd,
                model: result.model,
            });
        } catch (err: any) {
            await supabase
                .from('bucketing_runs')
                .update({ ai_proposal_suggestions_status: `failed:${(err.message || '').slice(0, 200)}` })
                .eq('id', runId);
            throw err;
        }
    } catch (err: any) {
        res.status(500).json({ error: err.message });
    } finally {
        suggestRoutingsLocks.delete(runId);
    }
});

// Low-confidence (needs_qa=true) industries for a run, with sample contacts
// — drives the Phase 1a QA panel.
app.get('/api/bucketing/runs/:id/qa-queue', async (req, res) => {
    try {
        const { data, error } = await supabase
            .from('bucket_industry_map')
            .select('industry_string,primary_identity,sub_identity,sector,confidence,llm_reason,is_disqualified,bucket_name')
            .eq('bucketing_run_id', req.params.id)
            .eq('needs_qa', true)
            .order('confidence', { ascending: true })
            .limit(500);
        if (error) return res.status(500).json({ error: error.message });
        res.json({ queue: data || [] });
    } catch (err: any) {
        res.status(500).json({ error: err.message });
    }
});

// ============================================
// CONNECTORS — UI-managed runtime secrets
// ============================================
//
// Today: Anthropic API key for Phase 1a. Stored in app_settings, masked on
// reads, never echoed back in full. The bucketing service reads via the
// cached getSetting() helper.

const ANTHROPIC_KEY_NAME = 'ANTHROPIC_API_KEY';

app.get('/api/settings/anthropic-key', async (_req, res) => {
    try {
        const stored = await getSetting(supabase, ANTHROPIC_KEY_NAME);
        const envFallback = process.env.ANTHROPIC_API_KEY || null;
        const value = stored || envFallback;
        res.json({
            configured: !!value,
            source: stored ? 'app_settings' : (envFallback ? 'env' : 'none'),
            masked: maskSecret(value)
        });
    } catch (err: any) {
        res.status(500).json({ error: err.message });
    }
});

app.post('/api/settings/anthropic-key', async (req, res) => {
    try {
        const key = (req.body?.key || '').trim();
        if (!key) return res.status(400).json({ error: 'key is required' });
        if (!key.startsWith('sk-ant-')) {
            return res.status(400).json({ error: 'Anthropic keys start with "sk-ant-"' });
        }
        await setSetting(supabase, ANTHROPIC_KEY_NAME, key);
        res.json({ configured: true, source: 'app_settings', masked: maskSecret(key) });
    } catch (err: any) {
        res.status(500).json({ error: err.message });
    }
});

app.delete('/api/settings/anthropic-key', async (_req, res) => {
    try {
        await setSetting(supabase, ANTHROPIC_KEY_NAME, null);
        res.json({ configured: false });
    } catch (err: any) {
        res.status(500).json({ error: err.message });
    }
});

// Agent API keys (for /api/v1 and its MCP endpoint), one per bot or app.
// Behind the team password. Only hashes are stored, so a key is shown
// once: in the response to POST.
const sendAgentKeyError = (res: express.Response, err: any) =>
    res.status(err instanceof AgentKeyError ? err.status : 500).json({ error: err.message });

app.get('/api/settings/agent-api-keys', async (_req, res) => {
    try {
        res.json({ keys: await agentKeys.list(), setup_guide_template: agentSetupGuideTemplate() });
    } catch (err: any) {
        sendAgentKeyError(res, err);
    }
});

app.post('/api/settings/agent-api-keys', async (req, res) => {
    try {
        const { key, info } = await agentKeys.create(req.body?.name);
        res.set('Cache-Control', 'no-store').json({ key, info });
    } catch (err: any) {
        sendAgentKeyError(res, err);
    }
});

app.patch('/api/settings/agent-api-keys/:id', async (req, res) => {
    try {
        await agentKeys.rename(req.params.id, req.body?.name);
        res.json({ keys: await agentKeys.list() });
    } catch (err: any) {
        sendAgentKeyError(res, err);
    }
});

app.delete('/api/settings/agent-api-keys/:id', async (req, res) => {
    try {
        await agentKeys.remove(req.params.id);
        res.json({ keys: await agentKeys.list() });
    } catch (err: any) {
        sendAgentKeyError(res, err);
    }
});

// All other GET requests serve React App
app.get('*', (req, res) => {
    res.sendFile(path.join(__dirname, 'dist', 'index.html'));
});

app.listen(PORT, async () => {
    console.log(`🟢 Job Processor Server running on port ${PORT}`);

    // Keep the agent API's per-run good/General counts warm (a cold
    // /api/v1/metrics takes ~20 s; warm it answers in well under 1 s).
    // The counts are cached for an hour, so refresh a little sooner.
    const warmAgentMetrics = () => agentApi.getMetrics().catch((err: any) =>
        console.warn(`[agent-api] metrics warm-up failed: ${err?.message || err}`));
    setTimeout(warmAgentMetrics, 60_000);
    setInterval(warmAgentMetrics, 50 * 60_000);
    await restorePipelineState();
    await loadExportJobs();
    await pruneExpiredExports();
    setInterval(pruneExpiredExports, 60 * 60 * 1000);

    await loadDeleteJobs();
    await pruneExpiredDeleteJobs();
    setInterval(pruneExpiredDeleteJobs, 60 * 60 * 1000);

    // Resume any stale jobs from previous unexpected crashes
    await JobProcessor.recoverStaleJobs();

    // Bucketing runs: a server restart mid-Phase-1a leaves the run row in
    // status='taxonomy_pending' / 'assigning' with no worker attached.
    // Flip those to 'cancelled' so the UI surfaces the Resume button.
    // Phase 1a's tagger is idempotent (skips industries already in
    // bucket_industry_map), so Resume costs nothing for paid work. Stale =
    // progress.updated_at older than 3 minutes (workers heartbeat every
    // ~700 ms when alive).
    try {
        const staleCutoff = new Date(Date.now() - 3 * 60 * 1000).toISOString();
        const { data: staleRuns } = await supabase
            .from('bucketing_runs')
            .select('id,name,status,progress')
            .in('status', ['taxonomy_pending', 'assigning']);
        const toMark = (staleRuns || []).filter((r: any) => {
            const updatedAt = r?.progress?.updated_at;
            // No progress at all = run never started (or just created); skip.
            // Otherwise compare updated_at against the cutoff.
            return updatedAt && updatedAt < staleCutoff;
        });
        if (toMark.length > 0) {
            const ids = toMark.map((r: any) => r.id);
            await supabase.from('bucketing_runs').update({
                status: 'cancelled',
                error_message: 'Worker stalled (server restart?) — click Resume to continue. Phase 1a skips already-tagged industries.'
            }).in('id', ids);
            console.log(`🟡 Marked ${toMark.length} stale bucketing run(s) as cancelled (resumable):`, toMark.map((r: any) => `${r.id} (${r.status})`));
        }
    } catch (e: any) {
        console.warn('[startup] stale bucketing-run check failed:', e?.message || e);
    }

    // Contact imports: the ingest worker is detached in THIS process, so a
    // restart kills it mid-COPY or mid-merge and nothing ever reconciles the
    // row. The job stays status='running' forever and the wizard spins on it
    // with no error and no way out — which is exactly what a deploy did to a
    // 263MB import 36 seconds after it started, 83,428 rows lost to a
    // cosmetic release.
    //
    // Unlike the bucketing check above there is no heartbeat to consult and
    // none is needed: a single instance owns every import, so anything still
    // marked queued/running when that instance boots is by definition
    // orphaned — this process is not running it. Mark them failed so the UI
    // shows a real error with a retry, rather than a spinner that never ends.
    //
    // Marked, not auto-restarted: the staging TEMP table died with the old
    // session so there is nothing to resume from, and re-running the whole
    // merge unprompted is the user's call, not the server's. The uploaded
    // file is still in Storage, so pressing Import again costs no re-upload.
    try {
        const { data: orphaned } = await supabase
            .from('contact_import_jobs')
            .select('id,list_name,stage,total_rows')
            .in('status', ['queued', 'running']);
        if ((orphaned || []).length > 0) {
            const ids = (orphaned || []).map((j: any) => j.id);
            await supabase.from('contact_import_jobs').update({
                status: 'failed',
                error_message:
                    'Interrupted by a server restart (deploy or crash) — no rows were lost, but the import did not finish. ' +
                    'Your uploaded file is still staged, so press Import again to re-run it; there is no need to upload it a second time.',
            }).in('id', ids);
            console.log(
                `🟡 Marked ${ids.length} orphaned import job(s) as failed (restartable):`,
                (orphaned || []).map((j: any) => `${j.id} (${j.stage || 'no stage'}, ${j.total_rows ?? '?'} rows)`)
            );
        }
    } catch (e: any) {
        console.warn('[startup] orphaned import-job check failed:', e?.message || e);
    }

    // TRUTH CHECK: Verify isProcessing against the actual DB state.
    // If pipeline_state says "processing" but there are no active jobs/items,
    // force-reset to prevent the 409 guard from permanently blocking new enrichments.
    if (jobStats.isProcessing) {
        const { count } = await supabase
            .from('job_items')
            .select('*', { count: 'exact', head: true })
            .in('status', ['pending', 'processing', 'retrying']);

        if (!count || count === 0) {
            console.log('⚠️ Stale isProcessing detected — no active job items. Resetting.');
            jobStats.isProcessing = false;
            await persistPipelineState();
        }
    }
});

// Graceful Shutdown
process.on('SIGTERM', () => {
    console.log('SIGTERM received. Shutting down gracefully...');
    JobProcessor.stop();
    setTimeout(() => process.exit(0), 5000);
});
