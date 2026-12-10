/**
 * /api/v1: the read-only agent API, as REST routes and as one MCP endpoint
 * (POST /api/v1/mcp, Streamable HTTP, stateless, JSON responses). Both sit
 * behind the agent API key and call the same functions in agentApi.ts.
 *
 * The MCP side is a small JSON-RPC handler written here rather than the
 * MCP SDK: the server only offers tools, keeps no session, and never
 * streams, so initialize / ping / tools/list / tools/call is all it needs.
 */

import express, { type Request, type Response, type RequestHandler } from 'express';
import { AgentApiError, type AgentApi } from './agentApi';

const MCP_PROTOCOL_VERSIONS = ['2025-06-18', '2025-03-26', '2024-11-05'];
const SERVER_INFO = { name: 'qs-enrichment-app', title: 'QS Enrichment App', version: '1.0.0' };

const MCP_INSTRUCTIONS = [
    'Read-only access to the QS Enrichment App: contacts imported in lists, their enrichment (industry classification) and their bucketing.',
    'Pipeline: import a list -> enrich each contact -> bucket the list (each contact lands in a named bucket = good, or in General).',
    'Start with get_metrics for the headline numbers. Use list_lists for per-list numbers, list_bucketing_runs / get_bucketing_run for buckets,',
    'and search_contacts / get_contact / list_bucket_contacts for contact-level rows. Paged tools return next_cursor; pass it back as cursor until it is null.',
].join(' ');

const pageProps = {
    limit: { type: 'integer', minimum: 1, maximum: 500, description: 'Rows per page (default 100, max 500).' },
    cursor: { type: 'string', description: 'next_cursor from the previous page. Omit for the first page.' },
};

const TOOLS: { name: string; title: string; description: string; inputSchema: any; run: (api: AgentApi, a: any) => Promise<any> }[] = [
    {
        name: 'get_metrics',
        title: 'Pipeline metrics',
        description: 'Headline numbers across all lists: total contacts; enriched, failed and waiting for enrichment (plus live queue); lists bucketed vs not; contacts enriched but not bucketed; good (named bucket) vs General from each list\'s latest completed bucketing run. Includes a definitions block.',
        inputSchema: { type: 'object', properties: {}, additionalProperties: false },
        run: api => api.getMetrics(),
    },
    {
        name: 'list_lists',
        title: 'Lists with their numbers',
        description: 'Every imported list with total contacts, enriched, failed, waiting for enrichment, queue state, whether it is bucketed and its bucketing run ids. Newest first.',
        inputSchema: {
            type: 'object',
            properties: { bucketed: { type: 'boolean', description: 'Only bucketed (true) or only not-bucketed (false) lists.' } },
            additionalProperties: false,
        },
        run: (api, a) => api.listLists({ bucketed: typeof a.bucketed === 'boolean' ? a.bucketed : null }),
    },
    {
        name: 'list_bucketing_runs',
        title: 'Bucketing runs',
        description: 'All bucketing runs, newest first, with status, the lists each one covers and contact totals.',
        inputSchema: { type: 'object', properties: {}, additionalProperties: false },
        run: api => api.listRuns(),
    },
    {
        name: 'get_bucketing_run',
        title: 'One bucketing run with bucket counts',
        description: 'One bucketing run: contacts per bucket, good (named buckets) vs General, and why contacts went to General.',
        inputSchema: {
            type: 'object',
            properties: { run_id: { type: 'string', description: 'Bucketing run id (UUID).' } },
            required: ['run_id'],
            additionalProperties: false,
        },
        run: (api, a) => api.getRun(String(a.run_id ?? '')),
    },
    {
        name: 'list_bucket_contacts',
        title: 'Contacts in a bucket',
        description: 'Contacts of one bucketing run, optionally only one bucket, with contact fields, enrichment and the bucket assignment. Paged.',
        inputSchema: {
            type: 'object',
            properties: {
                run_id: { type: 'string', description: 'Bucketing run id (UUID).' },
                bucket: { type: 'string', description: 'Exact bucket name, e.g. "General" or a name from get_bucketing_run.' },
                ...pageProps,
            },
            required: ['run_id'],
            additionalProperties: false,
        },
        run: (api, a) => api.listBucketContacts(String(a.run_id ?? ''), { bucket: a.bucket, cursor: a.cursor, limit: a.limit }),
    },
    {
        name: 'search_contacts',
        title: 'Search contacts',
        description: 'Contacts with their enrichment and latest bucket. Filter by list(s), enrichment status, exact email, or a text search over name, email, company, website and industry. Pass a list when searching: a search over every contact can time out. Paged.',
        inputSchema: {
            type: 'object',
            properties: {
                list: { type: 'array', items: { type: 'string' }, description: 'List name(s), exactly as list_lists returns them.' },
                status: { type: 'string', enum: ['new', 'pending', 'processing', 'completed', 'failed'], description: 'Enrichment status. new = never queued for enrichment; completed = enriched.' },
                email: { type: 'string', description: 'Exact email address.' },
                search: { type: 'string', description: 'Text to look for (case-insensitive, partial match).' },
                include_buckets: { type: 'boolean', description: 'Add each contact\'s latest bucket assignment (default true).' },
                ...pageProps,
            },
            additionalProperties: false,
        },
        run: (api, a) => api.searchContacts(a),
    },
    {
        name: 'get_contact',
        title: 'One contact',
        description: 'One contact by contact_id (UUID): all contact fields, its enrichment, and its bucket assignment in every bucketing run.',
        inputSchema: {
            type: 'object',
            properties: { contact_id: { type: 'string', description: 'Contact id (UUID).' } },
            required: ['contact_id'],
            additionalProperties: false,
        },
        run: (api, a) => api.getContact(String(a.contact_id ?? '')),
    },
];

function sendError(res: Response, err: any) {
    if (err instanceof AgentApiError) return res.status(err.status).json({ error: err.message });
    console.error('[agent-api]', err?.message || err);
    res.status(500).json({ error: err?.message || 'internal error' });
}

const wrap = (fn: (req: Request) => Promise<any>): RequestHandler => async (req, res) => {
    try {
        res.set('Cache-Control', 'no-store').json(await fn(req));
    } catch (err) {
        sendError(res, err);
    }
};

// ---- MCP (JSON-RPC 2.0) ---------------------------------------------------

type JsonRpcMessage = { jsonrpc?: string; id?: string | number | null; method?: string; params?: any };

async function handleRpc(api: AgentApi, msg: JsonRpcMessage): Promise<any | null> {
    const isRequest = msg && typeof msg === 'object' && 'id' in msg && msg.id !== null && msg.id !== undefined;
    const reply = (result: any) => ({ jsonrpc: '2.0', id: msg.id, result });
    const fail = (code: number, message: string) => ({ jsonrpc: '2.0', id: isRequest ? msg.id : null, error: { code, message } });

    if (!msg || typeof msg !== 'object' || msg.jsonrpc !== '2.0' || typeof msg.method !== 'string') {
        // A response or garbage. Responses from the client need no answer.
        if (msg && typeof msg === 'object' && ('result' in msg || 'error' in msg)) return null;
        return fail(-32600, 'Invalid Request');
    }
    // Notifications (no id) get no response.
    if (!isRequest) return null;

    switch (msg.method) {
        case 'initialize': {
            const asked = msg.params?.protocolVersion;
            return reply({
                protocolVersion: MCP_PROTOCOL_VERSIONS.includes(asked) ? asked : MCP_PROTOCOL_VERSIONS[0],
                capabilities: { tools: { listChanged: false } },
                serverInfo: SERVER_INFO,
                instructions: MCP_INSTRUCTIONS,
            });
        }
        case 'ping':
            return reply({});
        case 'tools/list':
            return reply({
                tools: TOOLS.map(t => ({
                    name: t.name, title: t.title, description: t.description, inputSchema: t.inputSchema,
                    annotations: { readOnlyHint: true, openWorldHint: false },
                })),
            });
        case 'tools/call': {
            const name = msg.params?.name;
            const tool = TOOLS.find(t => t.name === name);
            if (!tool) return fail(-32602, `Unknown tool: ${name}`);
            const args = msg.params?.arguments && typeof msg.params.arguments === 'object' ? msg.params.arguments : {};
            try {
                const result = await tool.run(api, args);
                return reply({
                    content: [{ type: 'text', text: JSON.stringify(result) }],
                    structuredContent: result,
                    isError: false,
                });
            } catch (err: any) {
                if (!(err instanceof AgentApiError)) console.error(`[agent-mcp] ${name}:`, err?.message || err);
                // Tool errors go back as results so the model can read them.
                return reply({ content: [{ type: 'text', text: `Error: ${err?.message || 'internal error'}` }], isError: true });
            }
        }
        default:
            return fail(-32601, `Method not found: ${msg.method}`);
    }
}

// ---- Router ----------------------------------------------------------------

export function createAgentRouter(api: AgentApi, requireAgentKey: RequestHandler) {
    const router = express.Router();

    router.use((req, res, next) => {
        const t0 = Date.now();
        res.on('finish', () => console.log(`[agent-api] ${req.method} ${req.originalUrl.split('?')[0]} ${res.statusCode} ${Date.now() - t0}ms`));
        next();
    });
    router.use(requireAgentKey);
    router.use(express.json({ limit: '1mb' }));

    router.get('/', (_req, res) => {
        res.json({
            name: SERVER_INFO.title,
            description: 'Read-only API for the QS Enrichment App. Send the key as "Authorization: Bearer <key>".',
            mcp: { url: '/api/v1/mcp', transport: 'streamable-http' },
            endpoints: {
                'GET /api/v1/metrics': 'Headline pipeline numbers with definitions.',
                'GET /api/v1/lists?bucketed=true|false': 'Per-list numbers.',
                'GET /api/v1/bucketing/runs': 'All bucketing runs.',
                'GET /api/v1/bucketing/runs/:run_id': 'One run: contacts per bucket, good vs General.',
                'GET /api/v1/bucketing/runs/:run_id/contacts?bucket=&limit=&cursor=': 'Contacts in a run / bucket (paged).',
                'GET /api/v1/contacts?list=&status=&email=&search=&limit=&cursor=&include_buckets=': 'Contacts with enrichment and latest bucket (paged; repeat list= for several lists).',
                'GET /api/v1/contacts/:contact_id': 'One contact with enrichment and all bucket assignments.',
            },
            paging: 'Paged endpoints return next_cursor; pass it back as cursor until it is null.',
        });
    });

    router.get('/metrics', wrap(() => api.getMetrics()));
    router.get('/lists', wrap(req => {
        const b = req.query.bucketed;
        return api.listLists({ bucketed: b === 'true' ? true : b === 'false' ? false : null });
    }));
    router.get('/bucketing/runs', wrap(() => api.listRuns()));
    router.get('/bucketing/runs/:id', wrap(req => api.getRun(String(req.params.id))));
    router.get('/bucketing/runs/:id/contacts', wrap(req => api.listBucketContacts(String(req.params.id), {
        bucket: typeof req.query.bucket === 'string' ? req.query.bucket : undefined,
        cursor: typeof req.query.cursor === 'string' ? req.query.cursor : undefined,
        limit: req.query.limit,
    })));
    router.get('/contacts', wrap(req => api.searchContacts(req.query as any)));
    router.get('/contacts/:id', wrap(req => api.getContact(String(req.params.id))));

    router.post('/mcp', async (req, res) => {
        const body = req.body;
        try {
            if (Array.isArray(body)) {
                const out = (await Promise.all(body.map(m => handleRpc(api, m)))).filter(Boolean);
                return out.length ? res.json(out) : res.status(202).end();
            }
            const out = await handleRpc(api, body);
            return out ? res.json(out) : res.status(202).end();
        } catch (err: any) {
            res.status(500).json({ jsonrpc: '2.0', id: null, error: { code: -32603, message: err?.message || 'internal error' } });
        }
    });
    // Stateless server: no server-to-client stream, no sessions to end.
    router.all('/mcp', (_req, res) => res.set('Allow', 'POST').status(405).json({ error: 'Use POST for MCP requests' }));

    // Answer here instead of falling through to the password gate.
    router.use((_req, res) => res.status(404).json({ error: 'Not found. GET /api/v1 lists the endpoints.' }));
    // Bad JSON bodies and the like.
    router.use((err: any, _req: Request, res: Response, _next: any) => {
        if (err?.type === 'entity.parse.failed') {
            return res.status(400).json({ jsonrpc: '2.0', id: null, error: { code: -32700, message: 'Parse error' } });
        }
        sendError(res, err);
    });

    return router;
}
