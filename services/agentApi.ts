/**
 * Read-only API for outside agents: pipeline numbers plus contact-level
 * reads. Mounted at /api/v1 behind an API key (services/agentApiAuth.ts),
 * not the team password. The MCP endpoint (services/agentMcp.ts) calls the
 * same functions, so REST and MCP always give the same numbers.
 *
 * Every number comes from the same sources the app's own screens read:
 *   - per-list enrichment counts: list_enrichment_stats_cache (the Import
 *     page's numbers; refreshed in the background, `refreshed_at` says how
 *     old each row is). Nothing here aggregates the 6M-row contacts or
 *     enrichments tables.
 *   - "bucketed": a list is bucketed when any bucketing run uses it or it
 *     is marked bucketed by hand, the same rule as the Import page badge
 *     and the dashboard's "awaiting bucketing".
 *   - good vs General: from each list's latest completed bucketing run.
 *     "good" = contact landed in a named bucket, "general" = it fell into
 *     the General bucket (no usable industry, or too few to form a bucket).
 *   - queue: the open job_items of live jobs, as /api/status counts them.
 */

import type { SupabaseClient } from '@supabase/supabase-js';

export interface LiveQueueStats {
    inQueue: number;
    processing: number;
    liveJobs: number;
}

export interface AgentApiDeps {
    supabase: SupabaseClient;
    readLiveJobStats: () => Promise<LiveQueueStats>;
    // Ask for a background recompute of the list stats cache (self-gated).
    kickStatsRefresh: (lists: string[] | null, reason: string) => void;
}

export class AgentApiError extends Error {
    constructor(public status: number, message: string) { super(message); }
}

// Contacts of a list older than this get a background refresh request.
const STATS_STALE_MS = 10 * 60_000;
const MAX_PAGE = 500;
const DEFAULT_PAGE = 100;

const ENRICHMENT_STATUSES = ['new', 'pending', 'processing', 'completed', 'failed'] as const;

// Columns of bucket_assignments an agent sees. Same set the Bucketing
// tab's contacts endpoint reads.
const ASSIGNMENT_COLUMNS = 'bucketing_run_id,contact_id,bucket_name,bucket_leaf,bucket_ancestor,bucket_root,primary_identity,sub_identity,sector,canonical_classification,bucket_reason,pre_rollup_bucket_name,rollup_level,general_reason,is_generic,is_disqualified,source,confidence,assigned_at';
// Enrichment columns, without page_html (the scraped page, far too big).
const ENRICHMENT_COLUMNS = 'status,classification,confidence,reasoning,error_message,processed_at';

const UUID_RE = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

const num = (v: any) => Number(v) || 0;

function clampLimit(raw: any): number {
    const n = parseInt(String(raw ?? DEFAULT_PAGE), 10);
    if (!Number.isFinite(n) || n < 1) return DEFAULT_PAGE;
    return Math.min(MAX_PAGE, n);
}

// Same two-layer escaping as services/contactsQuery.ts: LIKE wildcards,
// then PostgREST's quoted-value metacharacters.
function escapeSearchTerm(raw: string): string {
    return raw.replace(/([\\%_])/g, '\\$1').replace(/(["\\])/g, '\\$1');
}
const SEARCH_COLUMNS = ['first_name', 'last_name', 'email', 'company_website', 'company_name', 'industry'];

function asStringList(v: any): string[] {
    if (v === undefined || v === null || v === '') return [];
    const arr = Array.isArray(v) ? v : [v];
    return arr.map(x => String(x)).filter(Boolean);
}

interface RunRow {
    id: string;
    name: string;
    list_names: string[] | null;
    status: string;
    created_at: string;
    assignment_completed_at: string | null;
    total_contacts: number | null;
    assigned_contacts: number | null;
}

interface RunCounts {
    assigned: number;
    good: number;
    general: number;
    buckets: { bucket_name: string; contacts: number }[];
}

export function createAgentApi(deps: AgentApiDeps) {
    const { supabase } = deps;

    // Bucket counts of a completed run don't change until it is re-run,
    // which moves assignment_completed_at, so that is part of the key.
    const runCountsCache = new Map<string, { key: string; at: number; value: RunCounts }>();
    const OPEN_RUN_TTL_MS = 60_000;

    async function runCounts(run: RunRow): Promise<RunCounts> {
        const key = `${run.status}:${run.assignment_completed_at ?? ''}`;
        const hit = runCountsCache.get(run.id);
        if (hit && hit.key === key && (run.status === 'completed' || Date.now() - hit.at < OPEN_RUN_TTL_MS)) {
            return hit.value;
        }
        const { data, error } = await supabase.rpc('get_bucket_assignment_counts', { p_run_id: run.id });
        if (error) throw new Error(`bucket counts for run ${run.id}: ${error.message}`);
        const buckets = ((data || []) as any[])
            .map(r => ({ bucket_name: String(r.bucket_name), contacts: num(r.contact_count) }))
            .sort((a, b) => b.contacts - a.contacts);
        let assigned = 0, general = 0;
        for (const b of buckets) {
            assigned += b.contacts;
            if (b.bucket_name === 'General') general += b.contacts;
        }
        const value = { assigned, good: assigned - general, general, buckets };
        runCountsCache.set(run.id, { key, at: Date.now(), value });
        return value;
    }

    // Good vs General for the metrics: counts only the run's General rows
    // (bucket_assignments_run_bucket_idx) and takes the assigned total from
    // the run row. Far cheaper than grouping every bucket.
    //
    // The retention cron (20260804_bucketing_retention_cron.sql) deletes
    // the per-contact rows of old runs once the tables pass 5M rows, but
    // leaves the run row with its assigned_contacts. Such a run is
    // `purged`: its good/General split is gone and it is reported apart.
    type Quality = { purged: boolean; assigned: number; good: number; general: number };
    const qualityCache = new Map<string, { key: string; at: number; value: Quality }>();
    async function runQuality(run: RunRow): Promise<Quality> {
        const key = `${run.status}:${run.assignment_completed_at ?? ''}:${run.assigned_contacts ?? ''}`;
        const hit = qualityCache.get(run.id);
        // Re-check completed runs hourly too: the purge can remove them.
        const ttl = run.status === 'completed' ? 60 * 60_000 : OPEN_RUN_TTL_MS;
        if (hit && hit.key === key && Date.now() - hit.at < ttl) return hit.value;
        const [anyRes, generalRes] = await Promise.all([
            supabase.from('bucket_assignments').select('contact_id').eq('bucketing_run_id', run.id).limit(1),
            supabase.from('bucket_assignments').select('contact_id', { count: 'exact', head: true })
                .eq('bucketing_run_id', run.id).eq('bucket_name', 'General'),
        ]);
        if (anyRes.error) throw new Error(`rows of run ${run.id}: ${anyRes.error.message}`);
        if (generalRes.error) throw new Error(`General count for run ${run.id}: ${generalRes.error.message}`);
        let value: Quality;
        if (!anyRes.data?.length) {
            value = { purged: true, assigned: num(run.assigned_contacts), good: 0, general: 0 };
        } else {
            let assigned = run.assigned_contacts;
            if (assigned == null) {
                const { count, error } = await supabase.from('bucket_assignments')
                    .select('contact_id', { count: 'exact', head: true }).eq('bucketing_run_id', run.id);
                if (error) throw new Error(`assigned count for run ${run.id}: ${error.message}`);
                assigned = count;
            }
            const general = num(generalRes.count);
            value = { purged: false, assigned: num(assigned), good: Math.max(num(assigned) - general, 0), general };
        }
        qualityCache.set(run.id, { key, at: Date.now(), value });
        return value;
    }

    async function loadRuns(): Promise<RunRow[]> {
        const { data, error } = await supabase
            .from('bucketing_runs')
            .select('id,name,list_names,status,created_at,assignment_completed_at,total_contacts,assigned_contacts')
            .order('created_at', { ascending: false });
        if (error) throw new Error(`bucketing runs: ${error.message}`);
        return (data || []) as RunRow[];
    }

    // Per-list view joined from the stats cache, import_lists, runs and
    // the queue state. Shared by getMetrics and listLists.
    async function loadListRows() {
        const [statsRes, listsRes, queueRes, runs] = await Promise.all([
            supabase.rpc('get_list_enrichment_stats'),
            supabase.from('import_lists').select('id,name,created_at,manually_bucketed'),
            supabase.rpc('get_list_enrichment_queue_state'),
            loadRuns(),
        ]);
        if (statsRes.error || !Array.isArray(statsRes.data)) {
            throw new Error(`list stats: ${statsRes.error?.message || 'no rows'}`);
        }
        if (listsRes.error) throw new Error(`import lists: ${listsRes.error.message}`);

        const listMeta = new Map<string, any>();
        for (const l of (listsRes.data || []) as any[]) listMeta.set(l.name, l);

        const queueByList = new Map<string, string>();
        if (!queueRes.error && Array.isArray(queueRes.data)) {
            for (const r of queueRes.data as any[]) queueByList.set(r.lead_list_name, r.queue_state);
        }

        // Runs per list, newest first (loadRuns orders by created_at desc).
        const runsByList = new Map<string, RunRow[]>();
        for (const run of runs) {
            for (const n of run.list_names || []) {
                if (!runsByList.has(n)) runsByList.set(n, []);
                runsByList.get(n)!.push(run);
            }
        }

        const now = Date.now();
        let oldestRefresh = 0;
        const rows = (statsRes.data as any[]).map(s => {
            const name = s.lead_list_name as string;
            const meta = listMeta.get(name);
            const total = num(s.total_count);
            const enriched = num(s.completed_count);
            const failed = num(s.failed_count);
            const listRuns = runsByList.get(name) || [];
            const latestCompleted = listRuns.find(r => r.status === 'completed') || null;
            const manually = !!meta?.manually_bucketed;
            const refreshedAt = (s.refreshed_at as string | null) || null;
            if (refreshedAt) oldestRefresh = Math.max(oldestRefresh, now - Date.parse(refreshedAt));
            return {
                list_name: name,
                list_id: meta?.id ?? null,
                imported_at: meta?.created_at ?? null,
                total_contacts: total,
                enriched,
                failed,
                waiting_for_enrichment: Math.max(total - enriched - failed, 0),
                queue_state: (queueByList.get(name) as string | undefined) ?? null,
                bucketed: listRuns.length > 0 || manually,
                manually_marked_bucketed: manually,
                bucketing_run_ids: listRuns.map(r => r.id),
                latest_completed_run_id: latestCompleted?.id ?? null,
                stats_refreshed_at: refreshedAt,
            };
        });

        if (oldestRefresh > STATS_STALE_MS) deps.kickStatsRefresh(null, 'agent api read stale stats');

        return { rows, runs };
    }

    // ------------------------------------------------------------------
    // Metrics
    // ------------------------------------------------------------------

    async function getMetrics() {
        const [{ rows, runs }, live, cacheRes] = await Promise.all([
            loadListRows(),
            deps.readLiveJobStats().catch(() => null),
            supabase.from('bucketing_global_stats_cache').select('bucket_assigned,refreshed_at').maybeSingle(),
        ]);

        let total = 0, enriched = 0, failed = 0, waiting = 0;
        let bucketedLists = 0, contactsInBucketed = 0;
        let notBucketedEnriched = 0, notBucketedFailed = 0, notBucketedWaiting = 0;
        let oldest: string | null = null;
        for (const r of rows) {
            total += r.total_contacts;
            enriched += r.enriched;
            failed += r.failed;
            waiting += r.waiting_for_enrichment;
            if (r.bucketed) {
                bucketedLists++;
                contactsInBucketed += r.total_contacts;
            } else {
                notBucketedEnriched += r.enriched;
                notBucketedFailed += r.failed;
                notBucketedWaiting += r.waiting_for_enrichment;
            }
            if (r.stats_refreshed_at && (!oldest || r.stats_refreshed_at < oldest)) oldest = r.stats_refreshed_at;
        }

        // Good vs General over each list's latest completed run. A run that
        // is the latest for several lists is counted once.
        const runById = new Map(runs.map(r => [r.id, r]));
        const qualityRunIds = [...new Set(rows.map(r => r.latest_completed_run_id).filter(Boolean) as string[])];
        const qualityRuns: any[] = [];
        const purgedRuns: any[] = [];
        let qAssigned = 0, qGood = 0, qGeneral = 0;
        const errors: string[] = [];
        // A few at a time: each is an index count over one run's General rows.
        for (let i = 0; i < qualityRunIds.length; i += 4) {
            const batch = qualityRunIds.slice(i, i + 4).map(id => runById.get(id)!);
            const results = await Promise.allSettled(batch.map(run => runQuality(run)));
            results.forEach((res, j) => {
                const run = batch[j];
                if (res.status === 'fulfilled' && res.value.purged) {
                    purgedRuns.push({
                        run_id: run.id, run_name: run.name, lists: run.list_names || [],
                        completed_at: run.assignment_completed_at, assigned: res.value.assigned,
                    });
                } else if (res.status === 'fulfilled') {
                    qAssigned += res.value.assigned;
                    qGood += res.value.good;
                    qGeneral += res.value.general;
                    qualityRuns.push({
                        run_id: run.id, run_name: run.name, lists: run.list_names || [],
                        completed_at: run.assignment_completed_at,
                        assigned: res.value.assigned, good: res.value.good, general: res.value.general,
                    });
                } else {
                    errors.push(res.reason?.message || String(res.reason));
                }
            });
        }

        const cache = cacheRes.data as any;
        return {
            as_of: new Date().toISOString(),
            definitions: {
                waiting_for_enrichment: 'Imported but not enriched yet (never queued, queued, or being processed).',
                enriched: 'Enrichment finished with a result.',
                failed: 'Enrichment ran and failed (dead site, scrape error, ...). Still counts as processed.',
                bucketed_list: 'A list used in any bucketing run, or marked bucketed by hand.',
                enriched_not_bucketed: 'Processed contacts (enriched + failed) in lists that are not bucketed yet.',
                good: 'Contacts assigned to a named bucket in their list\'s latest completed bucketing run. Runs whose detail was purged by the retention cleanup are listed under quality.purged_runs instead.',
                general: 'Contacts that fell into the General bucket (no usable industry, or too few to form a bucket).',
            },
            contacts: {
                total,
                lists: rows.length,
            },
            enrichment: {
                enriched,
                failed,
                waiting_for_enrichment: waiting,
                queue: live ? { in_queue: live.inQueue, processing: live.processing, live_jobs: live.liveJobs } : null,
                stats_oldest_refresh: oldest,
            },
            bucketing: {
                lists_bucketed: bucketedLists,
                lists_not_bucketed: rows.length - bucketedLists,
                contacts_in_bucketed_lists: contactsInBucketed,
                enriched_not_bucketed: {
                    total: notBucketedEnriched + notBucketedFailed,
                    enriched: notBucketedEnriched,
                    failed: notBucketedFailed,
                },
                waiting_for_enrichment_in_unbucketed_lists: notBucketedWaiting,
                contacts_with_bucket_assignment: cache ? num(cache.bucket_assigned) : null,
                contacts_with_bucket_assignment_as_of: cache?.refreshed_at ?? null,
                runs_total: runs.length,
                runs_completed: runs.filter(r => r.status === 'completed').length,
                quality: {
                    assigned: qAssigned,
                    good: qGood,
                    general: qGeneral,
                    good_pct: qAssigned ? Math.round((qGood / qAssigned) * 1000) / 10 : null,
                    runs: qualityRuns,
                    // Old runs whose per-contact rows the retention cleanup
                    // deleted: still bucketed, but good/General is unknown.
                    purged_runs: {
                        count: purgedRuns.length,
                        contacts: purgedRuns.reduce((s, r) => s + r.assigned, 0),
                        runs: purgedRuns,
                    },
                    errors: errors.length ? errors : undefined,
                },
            },
        };
    }

    async function listLists(opts: { bucketed?: boolean | null } = {}) {
        const { rows } = await loadListRows();
        const filtered = opts.bucketed === undefined || opts.bucketed === null
            ? rows : rows.filter(r => r.bucketed === opts.bucketed);
        filtered.sort((a, b) => String(b.imported_at ?? '').localeCompare(String(a.imported_at ?? '')));
        return { lists: filtered };
    }

    // ------------------------------------------------------------------
    // Bucketing runs
    // ------------------------------------------------------------------

    async function listRuns() {
        const runs = await loadRuns();
        return {
            runs: runs.map(r => ({
                run_id: r.id,
                name: r.name,
                status: r.status,
                lists: r.list_names || [],
                created_at: r.created_at,
                completed_at: r.assignment_completed_at,
                total_contacts: r.total_contacts,
                assigned_contacts: r.assigned_contacts,
            })),
        };
    }

    async function getRun(runId: string) {
        if (!UUID_RE.test(runId)) throw new AgentApiError(400, 'run_id must be a UUID');
        const { data, error } = await supabase
            .from('bucketing_runs')
            .select('id,name,list_names,status,created_at,assignment_completed_at,total_contacts,assigned_contacts')
            .eq('id', runId).maybeSingle();
        if (error) throw new Error(error.message);
        if (!data) throw new AgentApiError(404, 'bucketing run not found');
        const run = data as RunRow;
        let counts: RunCounts | null = null;
        let generalBreakdown: any[] = [];
        if (run.status === 'completed' || run.status === 'assigning') {
            counts = await runCounts(run);
            const { data: g } = await supabase.rpc('get_bucket_general_breakdown', { p_run_id: run.id });
            generalBreakdown = ((g || []) as any[]).map(r => ({
                reason: r.general_reason, source: r.source, contacts: num(r.contact_count),
            }));
        }
        return {
            run_id: run.id,
            name: run.name,
            status: run.status,
            lists: run.list_names || [],
            created_at: run.created_at,
            completed_at: run.assignment_completed_at,
            total_contacts: run.total_contacts,
            assigned: counts?.assigned ?? null,
            good: counts?.good ?? null,
            general: counts?.general ?? null,
            buckets: counts?.buckets ?? [],
            general_breakdown: generalBreakdown,
            note: !counts
                ? 'Bucket counts exist once Phase 1b assignment has run.'
                : counts.assigned === 0 && num(run.assigned_contacts) > 0
                    ? 'This run\'s per-contact rows were deleted by the retention cleanup, so its bucket counts are gone. total_contacts is what it assigned.'
                    : undefined,
        };
    }

    async function listBucketContacts(runId: string, opts: { bucket?: string; cursor?: string; limit?: any }) {
        if (!UUID_RE.test(runId)) throw new AgentApiError(400, 'run_id must be a UUID');
        const limit = clampLimit(opts.limit);
        let q: any = supabase.from('bucket_assignments')
            .select(ASSIGNMENT_COLUMNS)
            .eq('bucketing_run_id', runId);
        if (opts.bucket) q = q.eq('bucket_name', opts.bucket);
        if (opts.cursor) q = q.gt('contact_id', opts.cursor);
        q = q.order('contact_id', { ascending: true }).limit(limit + 1);
        const { data, error } = await q;
        if (error) throw new Error(error.message);
        const page = ((data || []) as any[]).slice(0, limit);
        const hasMore = (data || []).length > limit;

        const contactById = await hydrateContacts(page.map(r => r.contact_id));
        return {
            contacts: page.map(a => {
                const { bucketing_run_id, contact_id, ...assignment } = a;
                return { contact_id, ...(contactById.get(contact_id) || {}), bucket: assignment };
            }),
            next_cursor: hasMore ? page[page.length - 1].contact_id : null,
        };
    }

    // ------------------------------------------------------------------
    // Contacts
    // ------------------------------------------------------------------

    function flattenContact(row: any) {
        const { enrichments, ...contact } = row;
        const e = Array.isArray(enrichments) ? enrichments[0] : enrichments;
        return {
            ...contact,
            enrichment: e
                ? { status: e.status, classification: e.classification, confidence: e.confidence, reasoning: e.reasoning, error_message: e.error_message, processed_at: e.processed_at }
                : { status: 'new' },
        };
    }

    async function hydrateContacts(ids: string[]): Promise<Map<string, any>> {
        const out = new Map<string, any>();
        for (let i = 0; i < ids.length; i += 200) {
            const slice = ids.slice(i, i + 200);
            if (!slice.length) continue;
            const { data, error } = await supabase
                .from('contacts')
                .select(`*, enrichments(${ENRICHMENT_COLUMNS})`)
                .in('contact_id', slice);
            if (error) throw new Error(error.message);
            for (const c of (data || []) as any[]) {
                const flat = flattenContact(c);
                delete flat.contact_id;
                out.set(c.contact_id, flat);
            }
        }
        return out;
    }

    // Latest assignment per contact (newest run wins).
    async function latestAssignments(ids: string[]): Promise<Map<string, any>> {
        const out = new Map<string, any>();
        const all: any[] = [];
        for (let i = 0; i < ids.length; i += 200) {
            const slice = ids.slice(i, i + 200);
            if (!slice.length) continue;
            const { data, error } = await supabase
                .from('bucket_assignments')
                .select(ASSIGNMENT_COLUMNS)
                .in('contact_id', slice);
            if (error) throw new Error(error.message);
            all.push(...((data || []) as any[]));
        }
        for (const a of all) {
            const prev = out.get(a.contact_id);
            if (!prev || String(a.assigned_at ?? '') > String(prev.assigned_at ?? '')) out.set(a.contact_id, a);
        }
        return out;
    }

    async function searchContacts(opts: {
        list?: any; status?: any; search?: any; email?: any; cursor?: any; limit?: any; include_buckets?: any;
    }) {
        const limit = clampLimit(opts.limit);
        const lists = asStringList(opts.list);
        const status = opts.status ? String(opts.status) : null;
        if (status && !(ENRICHMENT_STATUSES as readonly string[]).includes(status)) {
            throw new AgentApiError(400, `status must be one of ${ENRICHMENT_STATUSES.join(', ')}`);
        }
        const search = typeof opts.search === 'string' ? opts.search.trim() : '';
        const email = typeof opts.email === 'string' ? opts.email.trim() : '';
        let cursor: number | null = null;
        if (opts.cursor !== undefined && opts.cursor !== null && opts.cursor !== '') {
            cursor = Number(opts.cursor);
            if (!Number.isInteger(cursor) || cursor < 0) throw new AgentApiError(400, 'cursor must be the next_cursor value of the previous page');
        }
        const includeBuckets = !(opts.include_buckets === false || opts.include_buckets === 'false');

        // 'new' = no enrichment row (left join + IS NULL); any other status
        // needs an inner join so the filter drops contacts without one.
        const embed = status && status !== 'new'
            ? `enrichments!inner(${ENRICHMENT_COLUMNS})`
            : `enrichments(${ENRICHMENT_COLUMNS})`;
        let q: any = supabase.from('contacts').select(`*, ${embed}`);
        if (lists.length === 1) q = q.eq('lead_list_name', lists[0]);
        else if (lists.length > 1) q = q.in('lead_list_name', lists);
        if (status === 'new') q = q.filter('enrichments', 'is', 'null');
        else if (status) q = q.eq('enrichments.status', status);
        if (email) q = q.eq('email', email);
        if (search) {
            const term = `"%${escapeSearchTerm(search)}%"`;
            q = q.or(SEARCH_COLUMNS.map(c => `${c}.ilike.${term}`).join(','));
        }
        if (cursor !== null) q = q.gt('id', cursor);
        q = q.order('id', { ascending: true }).limit(limit + 1);

        const { data, error } = await q;
        if (error) {
            if ((error as any).code === '57014') {
                throw new AgentApiError(504, 'Query timed out. Narrow it down: pass a list, or use email instead of a broad search.');
            }
            throw new Error(error.message);
        }
        const page = ((data || []) as any[]).slice(0, limit).map(flattenContact);
        const hasMore = (data || []).length > limit;

        if (includeBuckets && page.length) {
            const byId = await latestAssignments(page.map(c => c.contact_id));
            for (const c of page) {
                const a = byId.get(c.contact_id);
                c.bucket = a ? (({ contact_id, ...rest }) => rest)(a) : null;
            }
        }
        return { contacts: page, next_cursor: hasMore ? page[page.length - 1].id : null };
    }

    async function getContact(contactId: string) {
        if (!UUID_RE.test(contactId)) throw new AgentApiError(400, 'contact_id must be a UUID');
        const { data, error } = await supabase
            .from('contacts')
            .select(`*, enrichments(${ENRICHMENT_COLUMNS})`)
            .eq('contact_id', contactId)
            .maybeSingle();
        if (error) throw new Error(error.message);
        if (!data) throw new AgentApiError(404, 'contact not found');
        const contact = flattenContact(data);

        const { data: assigns, error: aErr } = await supabase
            .from('bucket_assignments')
            .select(ASSIGNMENT_COLUMNS)
            .eq('contact_id', contactId);
        if (aErr) throw new Error(aErr.message);
        const runIds = [...new Set(((assigns || []) as any[]).map(a => a.bucketing_run_id))];
        const runNames = new Map<string, string>();
        if (runIds.length) {
            const { data: rs } = await supabase.from('bucketing_runs').select('id,name').in('id', runIds);
            for (const r of (rs || []) as any[]) runNames.set(r.id, r.name);
        }
        const buckets = ((assigns || []) as any[])
            .map(({ contact_id, ...a }) => ({ ...a, run_name: runNames.get(a.bucketing_run_id) ?? null }))
            .sort((a, b) => String(b.assigned_at ?? '').localeCompare(String(a.assigned_at ?? '')));
        return { ...contact, buckets };
    }

    return { getMetrics, listLists, listRuns, getRun, listBucketContacts, searchContacts, getContact };
}

export type AgentApi = ReturnType<typeof createAgentApi>;
