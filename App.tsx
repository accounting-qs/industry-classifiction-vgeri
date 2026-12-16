
import React, { useState, useEffect, useCallback, useRef } from 'react';
import { Routes, Route, Navigate, useLocation, useNavigate } from 'react-router-dom';
import { AppTab, Contact, Enrichment, BatchStats, OpenAIHalt, MergedContact, FilterCondition, FilterOperator, BucketingRun, BucketProposal, BucketCount, BucketAssignmentCount, LibraryBucket } from './types';
import { BucketingTab } from './BucketingTab';
import { ConnectorsTab } from './ConnectorsTab';

const TAB_TO_PATH: Record<AppTab, string> = {
  [AppTab.DASHBOARD]: '/dashboard',
  [AppTab.IMPORT]: '/import',
  [AppTab.MANAGER]: '/contacts',
  [AppTab.ENRICHMENT]: '/pipeline',
  [AppTab.BUCKETING]: '/bucketing',
  [AppTab.CONNECTORS]: '/connectors',
  [AppTab.PROXIES]: '/proxies',
};

function tabFromPath(pathname: string): AppTab {
  if (pathname.startsWith('/dashboard')) return AppTab.DASHBOARD;
  if (pathname.startsWith('/import')) return AppTab.IMPORT;
  if (pathname.startsWith('/pipeline')) return AppTab.ENRICHMENT;
  if (pathname.startsWith('/bucketing')) return AppTab.BUCKETING;
  if (pathname.startsWith('/connectors')) return AppTab.CONNECTORS;
  if (pathname.startsWith('/proxies')) return AppTab.PROXIES;
  if (pathname.startsWith('/contacts')) return AppTab.MANAGER;
  return AppTab.IMPORT;
}
import {
  Users,
  Zap,
  Database,
  Loader2,
  DatabaseZap,
  ChevronLeft,
  ChevronRight,
  Maximize2,
  Square,
  Trash2,
  Download,
  Filter,
  ArrowUpDown,
  MoreHorizontal,
  RefreshCw,
  Plus,
  X,
  Search,
  Settings2,
  ChevronDown,
  Clock,
  List,
  ListFilter,
  ExternalLink,
  Cpu,
  Activity,
  Play,
  BarChart2,
  Upload,
  FileSpreadsheet,
  ArrowRight,
  ArrowLeft,
  CheckCircle2,
  AlertCircle,
  FileUp,
  Columns3,
  Import,
  Layers,
  Pencil,
  Check,
  KeyRound,
  Sun,
  Moon,
  Monitor,
  PieChart,
  LayoutDashboard,
  Pause,
  Ban,
} from 'lucide-react';

/**
 * IMPLEMENTATION NOTE: Option B - Asynchronous Background Processing
 * This component handles the 'Pipeline' as a non-blocking queue.
 * startEnrichmentQueue enqueues the tasks in Supabase and returns immediately.
 * processQuantumPipeline is called without await to run in the background.
 */

interface LogEntry {
  id?: string;
  timestamp: string;
  instance_id: string;
  module: string;
  message: string;
  level: 'info' | 'warn' | 'error' | 'phase';
}

type ThemeChoice = 'light' | 'dark' | 'system';

// Server-side enqueue progress for one import list (from
// /api/import-lists/stats → row.enqueue). POST /api/enrich answers 202
// before any contact is resolved; this is how the row shows what that
// click is actually doing, and why it failed if it did.
type ListEnqueueState = {
  phase: 'resolving' | 'queueing' | 'failed';
  queued: number;
  total: number;
  error?: string | null;
};

// One row of /api/import-lists/stats, keyed by list name client-side.
type ListStats = {
  completed: number;
  failed: number;
  total: number;
  queue_state: 'running' | 'queued' | 'paused' | 'cancelled' | null;
  enqueue: ListEnqueueState | null;
};

// Folds a stats row into an import-list row. A list missing from the
// stats snapshot has no enrichments yet, so it reads as 0 rather than
// staying undefined (which the UI renders as "still loading").
function withListStats<T extends { contact_count: number }>(l: T, s: ListStats | undefined) {
  if (!s) return { ...l, enriched_count: 0, failed_count: 0, queue_state: null, enqueue: null };
  return {
    ...l,
    enriched_count: s.completed,
    failed_count: s.failed,
    contact_count: s.total || l.contact_count || 0,
    queue_state: s.queue_state,
    enqueue: s.enqueue,
  };
}

interface ExportJob {
  id: string;
  listName: string;
  status: 'building' | 'ready' | 'failed';
  rowCount: number;
  totalRows: number;
  createdAt: string;
  completedAt?: string;
  error?: string;
}

interface DeleteJob {
  id: string;
  listId: string;
  listName: string;
  status: 'running' | 'done' | 'failed';
  contactsTotal: number;
  contactsDeleted: number;
  enrichmentsDeleted: number;
  createdAt: string;
  completedAt?: string;
  error?: string;
}

export default function App() {
  const location = useLocation();
  const navigate = useNavigate();
  const activeTab = tabFromPath(location.pathname);
  const setActiveTab = useCallback((tab: AppTab) => {
    navigate(TAB_TO_PATH[tab]);
  }, [navigate]);
  const [contacts, setContacts] = useState<MergedContact[]>([]);
  const [totalCount, setTotalCount] = useState(0);
  const [currentPage, setCurrentPage] = useState(() => {
    const saved = localStorage.getItem('qs_current_page');
    return saved ? parseInt(saved, 10) : 1;
  });
  const [pageSize, setPageSize] = useState(() => {
    const saved = localStorage.getItem('qs_page_size');
    return saved ? parseInt(saved, 10) : 25;
  });

  const [activeFilters, setActiveFilters] = useState<FilterCondition[]>(() => {
    const saved = localStorage.getItem('active_filters_v3');
    return saved ? JSON.parse(saved) : [];
  });

  const [theme, setTheme] = useState<ThemeChoice>(() => {
    const saved = localStorage.getItem('qs_theme');
    return saved === 'light' || saved === 'dark' || saved === 'system' ? saved : 'system';
  });

  const [stats, setStats] = useState<BatchStats>({ total: 0, completed: 0, failed: 0, isProcessing: false });
  const [openaiHalt, setOpenaiHalt] = useState<OpenAIHalt | null>(null);
  const [logs, setLogs] = useState<LogEntry[]>([]);
  const [activeLogFilter, setActiveLogFilter] = useState('live');
  const [isLiveTail, setIsLiveTail] = useState(true);
  const [hasNewLogs, setHasNewLogs] = useState(false);
  const [isLogDropdownOpen, setIsLogDropdownOpen] = useState(false);
  const lastLogTimeRef = useRef<number>(0);

  const logContainerRef = useRef<HTMLDivElement>(null);

  // Auto-scroll logs to bottom
  useEffect(() => {
    if (logContainerRef.current) {
      if (isLiveTail && activeLogFilter === 'live') {
        logContainerRef.current.scrollTop = logContainerRef.current.scrollHeight;
        setHasNewLogs(false);
        if (logs.length > 0) lastLogTimeRef.current = new Date(logs[0].timestamp).getTime();
      } else if (!isLiveTail && activeLogFilter === 'live' && logs.length > 0) {
        const latestTime = new Date(logs[0].timestamp).getTime();
        if (latestTime > lastLogTimeRef.current) {
          setHasNewLogs(true);
        }
      }
    }
  }, [logs, isLiveTail, activeLogFilter]);

  const handleLogScroll = (e: React.UIEvent<HTMLDivElement>) => {
    const { scrollTop, scrollHeight, clientHeight } = e.currentTarget;
    const isAtBottom = scrollHeight - scrollTop - clientHeight < 20;

    if (activeLogFilter === 'live') {
      if (isAtBottom && !isLiveTail) {
        setIsLiveTail(true);
        setHasNewLogs(false);
        if (logs.length > 0) lastLogTimeRef.current = new Date(logs[0].timestamp).getTime();
      } else if (!isAtBottom && isLiveTail) {
        setIsLiveTail(false);
      }
    }
  };
  const [selectedIds, setSelectedIds] = useState<Set<string>>(new Set());
  const [isAllFilteredSelected, setIsAllFilteredSelected] = useState(false);
  const [searchQuery, setSearchQuery] = useState('');
  const [debouncedSearchQuery, setDebouncedSearchQuery] = useState('');
  const [isStopping, setIsStopping] = useState(false);
  const [leadListOptions, setLeadListOptions] = useState<string[]>([]);
  const [activeListFilter, setActiveListFilter] = useState<string | null>(null);
  const [contactsLoading, setContactsLoading] = useState(false);
  const [importLists, setImportLists] = useState<{ id: string; name: string; contact_count: number; created_at: string; enriched_count?: number; failed_count?: number; bucketed?: boolean; manually_bucketed?: boolean; bucketing_run_count?: number; queue_state?: 'running' | 'queued' | 'paused' | 'cancelled' | null; enqueue?: ListEnqueueState | null }[]>([]);
  const [listStatsSource, setListStatsSource] = useState<'rpc' | 'fallback'>('rpc');
  const [importListsLoading, setImportListsLoading] = useState(true);
  // Tracks the lazy /api/import-lists/stats fetch independently of the
  // list shell fetch. While true and a row's enriched_count is still
  // undefined, the progress column shows a spinner instead of "0% · N
  // pending" — otherwise a freshly-rendered list looks like every
  // contact failed enrichment.
  const [importListsStatsLoading, setImportListsStatsLoading] = useState(true);
  const [showListModal, setShowListModal] = useState(false);
  const [exportJobs, setExportJobs] = useState<ExportJob[]>([]);
  const [deleteJobs, setDeleteJobs] = useState<DeleteJob[]>([]);

  const stopRequestedRef = useRef(false);

  useEffect(() => {
    localStorage.setItem('active_filters_v3', JSON.stringify(activeFilters));
    setIsAllFilteredSelected(false);
    setCurrentPage(1);
  }, [activeFilters]);

  // Reset page when list filter changes
  useEffect(() => {
    setCurrentPage(1);
  }, [activeListFilter]);

  // Debounce search query
  useEffect(() => {
    const handler = setTimeout(() => {
      setDebouncedSearchQuery(searchQuery);
      setCurrentPage(1);
    }, 400);
    return () => clearTimeout(handler);
  }, [searchQuery]);

  useEffect(() => {
    localStorage.setItem('qs_current_page', currentPage.toString());
    localStorage.setItem('qs_page_size', pageSize.toString());
  }, [currentPage, pageSize]);

  useEffect(() => {
    localStorage.setItem('qs_theme', theme);
    const mql = window.matchMedia('(prefers-color-scheme: light)');
    const apply = () => {
      const resolved = theme === 'system' ? (mql.matches ? 'light' : 'dark') : theme;
      document.documentElement.dataset.theme = resolved;
    };
    apply();
    if (theme !== 'system') return;
    // Live-follow OS changes only while in system mode.
    mql.addEventListener('change', apply);
    return () => mql.removeEventListener('change', apply);
  }, [theme]);

  const loadData = useCallback(async () => {
    setContactsLoading(true);
    try {
      const combinedFilters: FilterCondition[] = activeListFilter
        ? [...activeFilters, { id: '__list_pill__', column: 'lead_list_name', operator: 'equals' as FilterOperator, value: activeListFilter }]
        : activeFilters;
      // Runs on the server with its service_role client; the browser has
      // no Supabase access of its own.
      const res = await fetch('/api/contacts/page', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ page: currentPage, pageSize, filters: combinedFilters, search: debouncedSearchQuery }),
      });
      const body = await res.json().catch(() => ({}));
      if (!res.ok) throw new Error(body.error || `Contacts request failed (HTTP ${res.status})`);
      const { data, count } = body as { data: MergedContact[]; count: number };
      setContacts(data);
      setTotalCount(count);
    } catch (err: any) {
      addLog(`Error: ${err.message}`);
    } finally {
      setContactsLoading(false);
    }
  }, [currentPage, pageSize, activeFilters, activeListFilter, debouncedSearchQuery]);

  useEffect(() => { loadData(); }, [loadData]);

  // Refresh both the distinct list names (used by filter builder) and the rich import_lists metadata (used by the list modal).
  // The list shell is fetched first (cheap query, renders immediately);
  // the enrichment progress aggregate is fetched separately so a slow
  // or missing stats RPC can't block the table from painting.
  //
  // Out-of-order protection: with the 5s auto-poll, a slow tick-N
  // response can land AFTER tick-N+1's — overwriting fresh numbers
  // with older ones made the stats visibly jump back and forth between
  // two values on consecutive loads. Each invocation aborts the
  // previous tick's in-flight requests and stamps itself with a seq;
  // handlers ignore everything but the newest seq.
  //
  // The list fetch and the stats fetch also race each other, and the
  // stats one (two ~5ms cache reads) usually wins. The stats handler
  // can only fold counts into rows that already exist, so on a fresh
  // page load they were mapped over an empty array and dropped. The
  // Import tab hid it by re-polling 5s later; /bucketing/setup doesn't
  // re-poll by itself and sat on "0 enriched" for every list. The
  // latest snapshot is kept here so whichever response lands second
  // applies it. null until the first stats response.
  const refreshSeqRef = useRef(0);
  const refreshAbortRef = useRef<AbortController | null>(null);
  const listStatsRef = useRef<Map<string, ListStats> | null>(null);
  const refreshLists = useCallback(() => {
    refreshAbortRef.current?.abort();
    const ctrl = new AbortController();
    refreshAbortRef.current = ctrl;
    const seq = ++refreshSeqRef.current;
    const isCurrent = () => seq === refreshSeqRef.current;

    fetch('/api/distinct/lead_list_name', { signal: ctrl.signal })
      .then(res => res.json())
      .then(data => { if (isCurrent() && Array.isArray(data)) setLeadListOptions(data); })
      .catch(() => { });
    setImportListsLoading(true);
    fetch('/api/import-lists', { signal: ctrl.signal })
      .then(res => res.json())
      .then(data => {
        if (!isCurrent()) return;
        // Accept both legacy (bare array) and new ({ lists, stats_source? }) shapes
        // so a rolling deploy doesn't leave the client stranded. `stats_source`
        // is no longer set here — it comes from the /stats endpoint below.
        const lists = Array.isArray(data) ? data : (data && Array.isArray(data.lists) ? data.lists : null);
        if (lists) {
          // Merge with any stats we already have in state — avoids the
          // progress bars flickering to 0% between the list fetch
          // landing and the stats fetch landing.
          //
          // contact_count is preserved from state too: this endpoint
          // carries import_lists.contact_count (the CSV row count,
          // pre-dedup) while the stats fetch supplies the live
          // post-dedup total. Both land each poll tick in either order
          // — letting this one overwrite the total made rows flip
          // between two values (e.g. 59,797 ↔ 59,511) on a per-tick
          // coin flip, DONE/Resume buttons included. The raw value is
          // only used before the first stats response (old === undefined).
          // Once a stats snapshot exists it's applied directly instead.
          const stats = listStatsRef.current;
          setImportLists(prev => {
            if (stats) return lists.map((l: any) => withListStats(l, stats.get(l.name)));
            const prevByName: Record<string, { contact_count?: number; enriched_count?: number; failed_count?: number; queue_state?: 'running' | 'queued' | 'paused' | 'cancelled' | null; enqueue?: ListEnqueueState | null }> = {};
            for (const p of prev) prevByName[p.name] = p;
            return lists.map((l: any) => {
              const old = prevByName[l.name];
              return {
                ...l,
                contact_count: old?.contact_count ?? l.contact_count,
                enriched_count: old?.enriched_count,
                failed_count: old?.failed_count,
                queue_state: old?.queue_state ?? null,
                enqueue: old?.enqueue ?? null,
              };
            });
          });
        }
      })
      .catch(() => { })
      .finally(() => { if (isCurrent()) setImportListsLoading(false); });

    // Fire-and-forget stats fetch. The row-level `statsLoading` flag
    // stays on until this resolves (or rejects), so the progress
    // column can render a spinner instead of misleading 0% bars while
    // the aggregate is in flight. The endpoint serves a cached
    // snapshot (instant + internally consistent); the server decides
    // out of band when to recompute it.
    setImportListsStatsLoading(true);
    fetch('/api/import-lists/stats', { signal: ctrl.signal })
      .then(res => res.ok ? res.json() : Promise.reject(new Error(`stats ${res.status}`)))
      .then(data => {
        if (!isCurrent() || !data || !Array.isArray(data.stats)) return;
        const byName = new Map<string, ListStats>();
        for (const row of data.stats) {
          byName.set(row.lead_list_name, {
            completed: row.completed,
            failed: row.failed,
            total: row.total,
            queue_state: (['running', 'queued', 'paused', 'cancelled'] as const).includes(row.queue_state as any) ? (row.queue_state as 'running' | 'queued' | 'paused' | 'cancelled') : null,
            enqueue: (row.enqueue && typeof row.enqueue === 'object' && ['resolving', 'queueing', 'failed'].includes(row.enqueue.phase))
              ? { phase: row.enqueue.phase, queued: Number(row.enqueue.queued) || 0, total: Number(row.enqueue.total) || 0, error: row.enqueue.error ?? null }
              : null,
          });
        }
        listStatsRef.current = byName;
        setImportLists(prev => prev.map(l => withListStats(l, byName.get(l.name))));
        setListStatsSource(data.stats_source === 'fallback' ? 'fallback' : 'rpc');
      })
      .catch(() => {
        if (!isCurrent()) return; // aborted by a newer tick — not a failure
        // Stats endpoint itself failed — surface the banner so the user
        // knows the progress numbers can't be trusted. Mark every row's
        // counts as 0 so the spinner gives up (better to show empty
        // bars + the banner than spin forever).
        setListStatsSource('fallback');
        setImportLists(prev => prev.map(l =>
          l.enriched_count === undefined ? { ...l, enriched_count: 0, failed_count: 0 } : l
        ));
      })
      .finally(() => { if (isCurrent()) setImportListsStatsLoading(false); });
  }, []);

  useEffect(() => { refreshLists(); }, [refreshLists]);

  // Auto-poll the import lists + stats while the Import tab is visible so
  // the queue_state badge transitions (queued → running → none) without
  // requiring a manual refresh. Pure DB reads, so cheap. 5s cadence is a
  // good balance: post-FIFO-advance the badge clears within a tab cycle.
  // The bucketing setup screen polls too — its list picker shows the
  // same enriched counts, and a list still enriching should tick up there
  // rather than freeze at whatever it was when the page opened.
  const pollListStats = activeTab === AppTab.IMPORT || location.pathname.startsWith('/bucketing/setup');
  useEffect(() => {
    if (!pollListStats) return;
    const tick = setInterval(() => { refreshLists(); }, 5_000);
    return () => clearInterval(tick);
  }, [pollListStats, refreshLists]);

  // OpenAI auto-pause banner: polled on every page (the endpoint is an
  // in-memory read), faster while a pause is showing.
  const fetchOpenaiHalt = useCallback(async () => {
    try {
      const res = await fetch('/api/worker/openai-halt');
      if (res.ok) setOpenaiHalt((await res.json()).halt ?? null);
    } catch { /* next tick retries */ }
  }, []);
  useEffect(() => {
    fetchOpenaiHalt();
    const t = setInterval(fetchOpenaiHalt, openaiHalt ? 5_000 : 20_000);
    return () => clearInterval(t);
  }, [fetchOpenaiHalt, !!openaiHalt]);

  const retryOpenaiNow = async () => {
    try {
      const res = await fetch('/api/worker/openai-halt/retry', { method: 'POST' });
      if (res.ok) setOpenaiHalt((await res.json()).halt ?? null);
    } catch { /* banner keeps showing; user can click again */ }
  };

  // Poll server for status — only when on the Pipeline tab or actively processing
  useEffect(() => {
    // Skip polling entirely when on the Contacts tab and nothing is processing
    const shouldPoll = activeTab === AppTab.ENRICHMENT || stats.isProcessing;
    if (!shouldPoll) return;

    const fetchStatus = async () => {
      try {
        const res = await fetch(`/api/status?timeRange=${activeLogFilter}`);
        if (res.ok) {
          const data = await res.json();
          // Merge: keep client-side log entries (instance_id='local') and combine with server logs
          setLogs(prevLogs => {
            const clientLogs = prevLogs.filter(l => l.instance_id === 'local');
            const serverLogs = data.logs || [];
            // Merge and deduplicate by timestamp+message, keep newest first
            const merged = [...clientLogs, ...serverLogs];
            const seen = new Set<string>();
            return merged.filter(l => {
              const key = `${l.timestamp}|${l.message}`;
              if (seen.has(key)) return false;
              seen.add(key);
              return true;
            }).sort((a: any, b: any) => new Date(b.timestamp).getTime() - new Date(a.timestamp).getTime()).slice(0, 500);
          });
          setStats(data.stats);
        }
      } catch (e) {
        console.error("Status fetch error:", e);
      }
    };

    fetchStatus(); // Fetch once on mount/tab change

    const interval = setInterval(fetchStatus, 2500);

    return () => {
      clearInterval(interval);
    };
  }, [stats.isProcessing, activeTab, activeLogFilter]);

  const addLog = (msg: string, module: string = 'Pipeline', level: LogEntry['level'] = 'info') => {
    const entry: LogEntry = {
      timestamp: new Date().toISOString(),
      instance_id: 'local',
      module,
      message: msg,
      level
    };
    setLogs(prev => [entry, ...prev].slice(0, 500));
  };

  const updateContactUI = useCallback((contactId: string, updates: Partial<MergedContact>) => {
    setContacts(prev => prev.map(c => c.contact_id === contactId ? { ...c, ...updates } : c));
  }, []);

  const stopEnrichment = async () => {
    if (stats.isProcessing && !isStopping) {
      setIsStopping(true);
      addLog("⚠️ Stop signal sent. Halting backend pipeline...");
      try {
        const response = await fetch('/api/stop', { method: 'POST' });
        if (response.ok) {
          addLog("🛑 Worker acknowledges stop command. Finalizing current batch...");
        } else {
          addLog("❌ Failed to send stop command to backend.");
        }
      } catch (err: any) {
        addLog(`❌ Error stopping pipeline: ${err.message}`);
      } finally {
        setIsStopping(false);
      }
    }
  };

  const resetPipeline = async () => {
    if (!window.confirm('Clear all queued and in-progress items? Completed enrichments are kept. Running worker will be stopped.')) return;
    addLog('🧹 Sending reset command to server...');
    try {
      const response = await fetch('/api/reset', { method: 'POST' });
      const data = await response.json().catch(() => ({}));
      if (!response.ok) {
        addLog(`❌ Reset failed: ${data.error || response.status}`);
        return;
      }
      addLog(`✅ Pipeline reset: ${(data.cleared || 0).toLocaleString()} queued items cleared.`);
      setStats({ total: 0, completed: 0, failed: 0, isProcessing: false });
    } catch (err: any) {
      addLog(`❌ Reset error: ${err.message}`);
    }
  };

  /**
   * Detached Background Logic (Moved to server.ts)
   */
  const processQuantumPipeline = async (batch: MergedContact[]) => {
    // This local logic is being deprecated in favor of server-side processing
    addLog("ℹ️ Local worker is now deprecated. Requests are handled by the server.");
  };


  /**
   * Core Enrichment Trigger (Calls Monolithic Backend)
   */
  const startEnrichmentQueue = async () => {
    let payload: any = {};
    let totalBatchSize = 0;

    if (isAllFilteredSelected) {
      addLog(`📦 Generating database query for all ${totalCount} matching contacts natively on the backend...`);
      const enrichFilters: FilterCondition[] = activeListFilter
        ? [...activeFilters, { id: '__list_pill__', column: 'lead_list_name', operator: 'equals' as FilterOperator, value: activeListFilter }]
        : activeFilters;
      payload = { filters: enrichFilters, searchQuery: debouncedSearchQuery };
      totalBatchSize = totalCount;
    } else {
      const selectedContacts = contacts.filter(c => selectedIds.has(c.contact_id));
      if (selectedContacts.length === 0) return;
      payload = { contactIds: selectedContacts.map(b => b.contact_id) };
      totalBatchSize = selectedContacts.length;
    }

    if (totalBatchSize === 0) return;

    try {
      addLog(`🚀 Deploying background enrichment cluster for ${totalBatchSize} records...`);

      const response = await fetch('/api/enrich', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify(payload)
      });

      if (!response.ok) {
        const errData = await response.json();
        throw new Error(`Server Error: ${errData.error || response.status}`);
      }

      addLog(`✅ 202 Accepted: Backend cluster is scaling up to process ${totalBatchSize} records asynchronously.`);
      setActiveTab(AppTab.ENRICHMENT);
      setSelectedIds(new Set());
      setIsAllFilteredSelected(false);

      // Initialize UI Stats temporarily until the polling grabs the real data 5s later
      setStats({ total: totalBatchSize, completed: 0, failed: 0, isProcessing: true });

    } catch (e: any) {
      addLog(`❌ Error starting queue: ${e.message}`);
    }
  };


  const resumePendingQueue = async () => {
    addLog("▶️ Sending resume command to server...");
    try {
      const response = await fetch('/api/resume', { method: 'POST' });
      const data = await response.json();
      if (response.ok) {
        if (data.resumed > 0) {
          addLog(`✅ Pipeline resumed: ${data.resumed} items to process.`);
          setStats(prev => ({ ...prev, isProcessing: true }));
        } else {
          addLog("ℹ️ No pending jobs found to resume.");
        }
      } else {
        addLog(`⚠️ ${data.error || 'Failed to resume'}`);
      }
    } catch (e: any) {
      addLog(`❌ Resume error: ${e.message}`);
    }
  };

  const exportToCSV = () => {
    if (!contacts.length) return;
    const headers = ['Contact ID', 'Email', 'First Name', 'Last Name', 'Website', 'Industry', 'Enrichment Classification', 'Confidence', 'Cost', 'Status', 'Processed At'];
    const rows = contacts.map(c => [
      c.contact_id, c.email, c.first_name, c.last_name, c.company_website,
      c.industry || '', c.classification || '', c.confidence || '', c.cost || '0',
      c.status || 'pending', c.processed_at || ''
    ]);
    const csvContent = [headers.join(','), ...rows.map(row => row.map(v => `"${String(v).replace(/"/g, '""')}"`).join(','))].join('\n');
    const blob = new Blob([csvContent], { type: 'text/csv;charset=utf-8;' });
    const url = URL.createObjectURL(blob);
    const link = document.createElement('a');
    link.href = url;
    link.download = `quantum_export_${new Date().toISOString().slice(0, 10)}.csv`;
    link.click();
  };

  const openList = (name: string | null) => {
    setActiveListFilter(name);
    setShowListModal(false);
  };

  const renameImportList = useCallback((oldName: string, newName: string) => {
    // Keep the active pill in sync — the contacts now live under the new
    // name, so the existing filter would suddenly match nothing.
    setActiveListFilter(prev => (prev === oldName ? newName : prev));
    setLeadListOptions(prev => prev.map(n => (n === oldName ? newName : n)));
    refreshLists();
  }, [refreshLists]);

  // Toggle the manual "bucketed" override on a list. The derived flag
  // (membership in any bucketing_runs row) is left alone — this only
  // flips the side-channel column the UI ORs into the displayed
  // badge. Optimistic update so the badge flips immediately, with a
  // refresh in finally to reconcile against the server.
  const setListBucketed = useCallback(async (id: string, manually_bucketed: boolean) => {
    setImportLists(prev => prev.map(l =>
      l.id === id ? { ...l, manually_bucketed, bucketed: manually_bucketed || ((l.bucketing_run_count || 0) > 0) } : l
    ));
    try {
      const res = await fetch(`/api/import-lists/${encodeURIComponent(id)}/bucketed`, {
        method: 'PATCH',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ manually_bucketed }),
      });
      if (!res.ok) {
        const err = await res.json().catch(() => ({}));
        window.alert(err.error || `Update failed (${res.status})`);
      }
    } catch (e: any) {
      window.alert(e?.message || 'Update failed');
    } finally {
      refreshLists();
    }
  }, [refreshLists]);

  // Kicks off a server-side deletion job and returns once the worker is
  // running. The actual delete (chunked enrichments + contacts + list_row)
  // runs independently of this HTTP connection, so the user can navigate
  // or close the tab and the work still completes — progress polled via
  // refreshDeleteJobs.
  const deleteImportList = useCallback(async (id: string, name: string): Promise<boolean> => {
    try {
      const res = await fetch(`/api/import-lists/${encodeURIComponent(id)}`, { method: 'DELETE' });
      const data = await res.json().catch(() => ({}));
      if (!res.ok) {
        window.alert(data.error || `Delete failed (${res.status})`);
        return false;
      }
      const job = data as DeleteJob;
      // Splice the new job into local state so the row shows progress
      // immediately, without waiting for the next poll tick.
      setDeleteJobs(prev => {
        const others = prev.filter(j => j.id !== job.id);
        return [...others, job];
      });
      // Drop the active filter if it pointed at the list we just queued
      // for deletion — otherwise the contacts table would briefly show
      // "0 results" while the worker drains.
      setActiveListFilter(prev => (prev === name ? null : prev));
      setLeadListOptions(prev => prev.filter(n => n !== name));
      addLog(`🗑️ Deleting list "${name}" in the background — safe to navigate away.`);
      return true;
    } catch (e: any) {
      window.alert(e?.message || 'Delete failed');
      return false;
    }
  }, []);

  const refreshDeleteJobs = useCallback(async () => {
    try {
      const res = await fetch('/api/delete-jobs');
      if (!res.ok) return;
      const jobs: DeleteJob[] = await res.json();
      setDeleteJobs(prev => {
        // Detect transitions running → done so we can fire side effects
        // exactly once per completion (refresh the list table, log).
        for (const next of jobs) {
          const before = prev.find(j => j.id === next.id);
          if (before?.status === 'running' && next.status === 'done') {
            addLog(`✅ List "${next.listName}" deleted: ${next.contactsDeleted.toLocaleString()} contacts, ${next.enrichmentsDeleted.toLocaleString()} enrichments removed.`);
            refreshLists();
          } else if (before?.status === 'running' && next.status === 'failed') {
            addLog(`❌ Delete failed for "${next.listName}": ${next.error || 'unknown error'}`);
            refreshLists();
          }
        }
        return jobs;
      });
    } catch { /* transient; next poll will retry */ }
  }, [refreshLists]);

  const clearDeleteJob = useCallback(async (jobId: string) => {
    try {
      await fetch(`/api/delete-jobs/${encodeURIComponent(jobId)}`, { method: 'DELETE' });
      setDeleteJobs(prev => prev.filter(j => j.id !== jobId));
    } catch { /* non-fatal */ }
  }, []);

  // mode='resume'   → only enqueue contacts with no enrichment row yet
  //                   (status='new'). Default for partial / never-run lists.
  // mode='reenrich' → enqueue every contact in the list, including
  //                   already-completed ones. Used when the list is at
  //                   100% and the user explicitly wants a full re-run
  //                   (e.g. AI model changed). The jobProcessor's domain
  //                   cache still short-circuits most cache-hit domains so
  //                   re-enriching a fully-done list is mostly a row-churn
  //                   operation, not a full AI re-bill.
  const enrichList = async (name: string, contactCount: number, mode: 'resume' | 'reenrich' = 'resume') => {
    setShowListModal(false);
    // Use 'in' operator so resolveFilteredContactIds (server.ts) takes the
    // DB-side RPC fast-path (resolve_enrichment_targets) instead of paginating
    // thousands of IDs one 1000-row PostgREST page at a time.
    const baseFilter: FilterCondition = { id: '__list_modal__', column: 'lead_list_name', operator: 'in' as FilterOperator, value: [name] };
    const filters: FilterCondition[] = mode === 'reenrich'
      ? [baseFilter]
      : [baseFilter, { id: '__resume_mode__', column: 'status', operator: 'in' as FilterOperator, value: ['new'] }];
    const verb = mode === 'reenrich' ? 'Re-enriching' : 'Resuming';
    addLog(`🚀 ${verb} enrichment for list "${name}"${mode === 'resume' ? ' — only contacts without an enrichment row will be queued.' : ' — every contact in the list will be re-classified.'}`);
    try {
      const res = await fetch('/api/enrich', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ filters, searchQuery: '' })
      });
      const body = await res.json().catch(() => ({}));
      if (!res.ok) {
        addLog(`❌ Enrich error: ${body.error || res.status}`);
        return;
      }
      // joined_existing_queue=true means another list is already running
      // and this one was appended behind it (FIFO serial). Keep the user
      // on Import so they can see the new Queued badge land instead of
      // switching them to the Pipeline tab where nothing about THIS list
      // would be visible until the FIFO advances. For a fresh start
      // (joined_existing_queue absent/false), the Pipeline tab is the
      // right place because that's where progress streams.
      const joined = body?.joined_existing_queue === true;
      if (joined) {
        addLog(`✅ "${name}" queued behind the active list (FIFO serial). It'll start when the current list finishes.`);
        // Force a fresh stats fetch so the new Queued badge appears
        // without waiting for the next 5s auto-poll cycle.
        refreshLists();
      } else {
        addLog(`✅ Accepted — "${name}" is being queued in the background. The Import row shows progress; this log has the detail.`);
        // Stay on Import: the row itself shows what the click is doing
        // (Resolving… / Queueing N / M… / Enrich failed: …) and flips to
        // Pause / Cancel once every item has landed. No optimistic
        // isProcessing flip either — /api/status reports the real state.
        // The Pipeline tab still carries the detailed log.
        refreshLists();
      }
    } catch (e: any) {
      addLog(`❌ Enrich error: ${e.message}`);
    }
  };

  // Per-list run controls — pause / continue / cancel a single list's run.
  //   pause    → parks the list's job; Continue resumes only the un-enriched
  //              contacts that were still queued.
  //   continue → un-parks and drains the remaining queued items.
  //   cancel   → clears the list's queued items (keeps completed/failed);
  //              the row then offers a full "Re-Run enrichment".
  const controlList = async (name: string, action: 'pause' | 'continue' | 'cancel') => {
    const verb = action === 'pause' ? 'Pausing' : action === 'continue' ? 'Continuing' : 'Cancelling';
    addLog(`⏯️ ${verb} enrichment for list "${name}"...`);
    try {
      const res = await fetch('/api/enrich/control', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ listName: name, action }),
      });
      const body = await res.json().catch(() => ({}));
      if (!res.ok) {
        addLog(`❌ ${action} error: ${body.error || res.status}`);
        return;
      }
      addLog(`✅ ${body.message || `${action} ok`}`);
      // Refresh immediately so the row's badge/buttons reflect the new state
      // without waiting for the next 5s auto-poll cycle.
      refreshLists();
    } catch (e: any) {
      addLog(`❌ ${action} error: ${e.message}`);
    }
  };

  const refreshExportJobs = useCallback(async () => {
    try {
      const res = await fetch('/api/export-jobs');
      if (!res.ok) return;
      const jobs: ExportJob[] = await res.json();
      setExportJobs(jobs);
    } catch { /* transient; next poll will retry */ }
  }, []);

  // Load export jobs + refresh lists/stats when the modal or the Import tab
  // opens so the user always sees the latest progress and the Export button
  // state even if they left the page mid-build.
  useEffect(() => {
    if (showListModal || activeTab === AppTab.IMPORT) {
      refreshExportJobs();
      refreshDeleteJobs();
      refreshLists();
    }
  }, [showListModal, activeTab, refreshExportJobs, refreshDeleteJobs, refreshLists]);

  // Poll while any job is building — completion flips the button to Download.
  useEffect(() => {
    if (!showListModal && activeTab !== AppTab.IMPORT) return;
    const anyBuilding = exportJobs.some(j => j.status === 'building');
    if (!anyBuilding) return;
    const t = setInterval(refreshExportJobs, 3000);
    return () => clearInterval(t);
  }, [showListModal, activeTab, exportJobs, refreshExportJobs]);

  // Mirror polling for delete jobs — progress bar updates while the
  // worker drains the list, and the list table refreshes on completion.
  // 2s feels responsive without hammering the server during a 30–60s job.
  useEffect(() => {
    if (!showListModal && activeTab !== AppTab.IMPORT) return;
    const anyRunning = deleteJobs.some(j => j.status === 'running');
    if (!anyRunning) return;
    const t = setInterval(refreshDeleteJobs, 2000);
    return () => clearInterval(t);
  }, [showListModal, activeTab, deleteJobs, refreshDeleteJobs]);

  const startExportList = async (name: string) => {
    try {
      const res = await fetch('/api/export-list/start', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ name })
      });
      if (!res.ok) {
        const err = await res.json().catch(() => ({}));
        addLog(`❌ Export error: ${err.error || res.status}`);
        return;
      }
      const job: ExportJob = await res.json();
      setExportJobs(prev => {
        const others = prev.filter(j => j.listName !== name || j.status === 'ready');
        return [...others, job];
      });
    } catch (e: any) {
      addLog(`❌ Export error: ${e.message}`);
    }
  };

  const clearExportJob = async (jobId: string) => {
    try {
      const res = await fetch(`/api/export-jobs/${encodeURIComponent(jobId)}`, { method: 'DELETE' });
      if (!res.ok) {
        const err = await res.json().catch(() => ({}));
        addLog(`❌ Clear export error: ${err.error || res.status}`);
        return;
      }
      setExportJobs(prev => prev.filter(j => j.id !== jobId));
    } catch (e: any) {
      addLog(`❌ Clear export error: ${e.message}`);
    }
  };

  return (
    <div className="flex h-screen bg-[#1c1c1c] overflow-hidden text-[#ededed] font-sans">
      <aside className="w-64 bg-[#1c1c1c] border-r border-[#2e2e2e] flex flex-col shrink-0 z-50">
        <div className="p-4 flex items-center gap-4">
          <div className="bg-[#3ecf8e] p-1.5 rounded-md min-w-[24px]">
            <DatabaseZap className="text-black w-4 h-4" />
          </div>
          <h1 className="text-sm font-bold text-white">Quantum Scaling</h1>
        </div>
        <nav className="flex-1 px-2 py-4 space-y-1 overflow-hidden">
          <SidebarIconButton active={activeTab === AppTab.DASHBOARD} href="/dashboard" onClick={() => navigate('/dashboard')} icon={<LayoutDashboard className={`w-5 h-5 ${activeTab === AppTab.DASHBOARD ? 'text-[#3ecf8e]' : ''}`} />} label="Dashboard" />
          <SidebarIconButton active={activeTab === AppTab.IMPORT} href="/import" onClick={() => navigate('/import')} icon={<Upload className="w-5 h-5" />} label="Import CSV" />
          <SidebarIconButton active={activeTab === AppTab.MANAGER} href="/contacts" onClick={() => navigate('/contacts')} icon={<Users className="w-5 h-5" />} label="Contacts" />
          <SidebarIconButton active={activeTab === AppTab.ENRICHMENT} href="/pipeline" onClick={() => navigate('/pipeline')} icon={<Zap className={`w-5 h-5 ${stats.isProcessing ? 'text-[#3ecf8e] animate-pulse' : ''}`} />} label="Pipeline Monitor" />
          <SidebarIconButton active={activeTab === AppTab.BUCKETING} href="/bucketing" onClick={() => navigate('/bucketing')} icon={<Layers className="w-5 h-5" />} label="Bucketing" />
        </nav>
        <div className="p-2 border-t border-[#2e2e2e] space-y-1">
          <SidebarIconButton active={activeTab === AppTab.CONNECTORS} href="/connectors" onClick={() => navigate('/connectors')} icon={<KeyRound className="w-5 h-5" />} label="Connectors" />
          <SidebarIconButton active={activeTab === AppTab.PROXIES} href="/proxies" onClick={() => navigate('/proxies')} icon={<BarChart2 className={`w-5 h-5 ${activeTab === AppTab.PROXIES ? 'text-[#3ecf8e]' : ''}`} />} label="Proxy Performance" />
        </div>
      </aside>

      <main className="flex-1 flex flex-col min-w-0 bg-[#1c1c1c]">
        <header className="h-12 border-b border-[#2e2e2e] px-4 flex items-center justify-between bg-[#1c1c1c] shrink-0">
          <div className="flex items-center gap-2 text-xs text-gray-400 font-medium">
            <Database className="w-4 h-4" />
            <span>/</span> <span className="text-white font-semibold capitalize">{activeTab}</span>
          </div>
          <div className="flex items-center gap-3">
            <span className="text-[10px] text-gray-500 font-mono uppercase">gpt-4.1-mini / Background Mode</span>
            <ThemeToggle theme={theme} onChange={setTheme} />
          </div>
        </header>
        {openaiHalt && <OpenAIHaltBanner halt={openaiHalt} onRetryNow={retryOpenaiNow} />}

        <div className="flex-1 overflow-hidden flex flex-col">
          {(() => {
            const importElement = (
              <CSVImportWizard
                onComplete={() => { navigate('/contacts'); loadData(); refreshLists(); }}
                importLists={importLists}
                importListsLoading={importListsLoading}
                importListsStatsLoading={importListsStatsLoading}
                listStatsSource={listStatsSource}
                exportJobs={exportJobs}
                activeListFilter={activeListFilter}
                onOpenList={(name) => { setActiveListFilter(name); navigate('/contacts'); }}
                onEnrichList={enrichList}
                onControlList={controlList}
                onStartExport={startExportList}
                onClearExport={clearExportJob}
                onRefreshLists={refreshLists}
                onRenameList={renameImportList}
                onDeleteList={deleteImportList}
                onSetListBucketed={setListBucketed}
                deleteJobs={deleteJobs}
                onClearDeleteJob={clearDeleteJob}
              />
            );
            const pipelineElement = (
              <PipelineMonitor
                stats={stats}
                logs={logs}
                resumePendingQueue={resumePendingQueue}
                stopEnrichment={stopEnrichment}
                resetPipeline={resetPipeline}
                isStopping={isStopping}
                setLogs={setLogs}
                logContainerRef={logContainerRef}
                activeLogFilter={activeLogFilter}
                setActiveLogFilter={setActiveLogFilter}
                isLiveTail={isLiveTail}
                setIsLiveTail={setIsLiveTail}
                hasNewLogs={hasNewLogs}
                setHasNewLogs={setHasNewLogs}
                isLogDropdownOpen={isLogDropdownOpen}
                setIsLogDropdownOpen={setIsLogDropdownOpen}
                handleLogScroll={handleLogScroll}
              />
            );
            const contactsElement = (
              <DataTable
                data={contacts}
                activeFilters={activeFilters}
                onFiltersChange={setActiveFilters}
                columns={[
                  { key: 'contact_id', label: 'contact_id', type: 'uuid', defaultWidth: 140 },
                  { key: 'lead_list_name', label: 'lead_list', type: 'text', defaultWidth: 150 },
                  { key: 'email', label: 'email', type: 'text', defaultWidth: 200 },
                  { key: 'first_name', label: 'first_name', type: 'text', defaultWidth: 100 },
                  { key: 'last_name', label: 'last_name', type: 'text', defaultWidth: 100 },
                  { key: 'company_website', label: 'website', type: 'text', defaultWidth: 180 },
                  { key: 'industry', label: 'industry', type: 'text', defaultWidth: 160 },
                  { key: 'classification', label: 'enrichment classification', type: 'text', defaultWidth: 200 },
                  { key: 'confidence', label: 'confidence', type: 'confidence', defaultWidth: 110 },
                  { key: 'cost', label: 'cost', type: 'currency', defaultWidth: 90 },
                  { key: 'status', label: 'status', type: 'status', defaultWidth: 140 },
                  { key: 'processed_at', label: 'processed_at', type: 'date', defaultWidth: 130 }
                ]}
                selectedIds={selectedIds}
                isAllFilteredSelected={isAllFilteredSelected}
                onSetIsAllFilteredSelected={setIsAllFilteredSelected}
                onToggleRow={(id: string) => {
                  const n = new Set(selectedIds);
                  if (n.has(id)) n.delete(id); else n.add(id);
                  setSelectedIds(n);
                  setIsAllFilteredSelected(false);
                }}
                onToggleAll={() => {
                  if (selectedIds.size === contacts.length && contacts.length > 0) {
                    setSelectedIds(new Set());
                    setIsAllFilteredSelected(false);
                  } else {
                    setSelectedIds(new Set(contacts.map(c => c.contact_id)));
                  }
                }}
                onEnrichSelected={startEnrichmentQueue}
                onExportCSV={exportToCSV}
                isProcessing={stats.isProcessing}
                currentPage={currentPage}
                pageSize={pageSize}
                totalCount={totalCount}
                onPageChange={(p: number) => setCurrentPage(p)}
                onPageSizeChange={setPageSize}
                searchQuery={searchQuery}
                onSearchQueryChange={setSearchQuery}
                leadListOptions={leadListOptions}
                activeListFilter={activeListFilter}
                activeListContactCount={importLists.find(l => l.name === activeListFilter)?.contact_count || 0}
                onListFilterChange={setActiveListFilter}
                onOpenListModal={() => setShowListModal(true)}
                onEnrichActiveList={() => {
                  if (!activeListFilter) return;
                  const list = importLists.find(l => l.name === activeListFilter);
                  enrichList(activeListFilter, list?.contact_count || 0);
                }}
                isLoadingContacts={contactsLoading}
              />
            );
            return (
              <Routes>
                <Route path="/" element={<Navigate to="/dashboard" replace />} />
                <Route path="/dashboard" element={<EnrichmentDashboard />} />
                <Route path="/import" element={importElement} />
                <Route path="/contacts" element={contactsElement} />
                <Route path="/pipeline" element={pipelineElement} />
                <Route path="/bucketing" element={<BucketingTab view="index" importLists={importLists} />} />
                <Route path="/bucketing/setup" element={<BucketingTab view="setup" importLists={importLists} />} />
                <Route path="/bucketing/library" element={<BucketingTab view="library" importLists={importLists} />} />
                <Route path="/bucketing/taxonomy" element={<BucketingTab view="taxonomy" importLists={importLists} />} />
                <Route path="/bucketing/runs/:runId" element={<BucketingTab view="detail" importLists={importLists} />} />
                <Route path="/connectors" element={<ConnectorsTab />} />
                <Route path="/proxies" element={<ProxyStatsDashboard />} />
                <Route path="*" element={<Navigate to="/import" replace />} />
              </Routes>
            );
          })()}
        </div>
      </main>

      {showListModal && (
        <ListSelectorModal
          lists={importLists}
          loading={importListsLoading}
          statsLoading={importListsStatsLoading}
          statsSource={listStatsSource}
          activeListFilter={activeListFilter}
          exportJobs={exportJobs}
          onClose={() => setShowListModal(false)}
          onOpenList={openList}
          onEnrichList={enrichList}
          onControlList={controlList}
          onStartExport={startExportList}
          onClearExport={clearExportJob}
          onRenameList={renameImportList}
          onDeleteList={deleteImportList}
          onSetListBucketed={setListBucketed}
          deleteJobs={deleteJobs}
          onClearDeleteJob={clearDeleteJob}
          onGoToImport={() => { setShowListModal(false); setActiveTab(AppTab.IMPORT); }}
        />
      )}
    </div>
  );
}

// Shown on every page while the worker is auto-paused because OpenAI is
// rejecting all requests (see JobProcessor.haltForOpenAI).
function OpenAIHaltBanner({ halt, onRetryNow }: { halt: OpenAIHalt; onRetryNow: () => void }) {
  const [, setTick] = useState(0);
  useEffect(() => {
    const t = setInterval(() => setTick(n => n + 1), 15_000);
    return () => clearInterval(t);
  }, []);

  // The stored message is the raw API error; show OpenAI's own sentence.
  const reason = halt.message.match(/"message":\s*"((?:[^"\\]|\\.)*)"/)?.[1] || halt.message;
  const title = halt.kind === 'quota'
    ? 'Enrichment paused: the OpenAI account is out of credits'
    : 'Enrichment paused: OpenAI is rejecting every request';

  let when: string;
  if (halt.state === 'retrying' || !halt.resumeAt) {
    when = 'Trying OpenAI again now…';
  } else {
    const at = new Date(halt.resumeAt);
    const mins = Math.max(0, Math.ceil((at.getTime() - Date.now()) / 60_000));
    const clock = at.toLocaleTimeString([], { hour: '2-digit', minute: '2-digit' });
    when = `Trying again automatically at ${clock} (${mins <= 1 ? 'in about a minute' : `in ${mins} min`}).`;
  }

  return (
    <div className="openai-halt-banner px-4 py-2.5 bg-amber-500/10 border-b border-amber-500/30 text-amber-300 text-[12px] flex items-start gap-2 shrink-0" role="alert">
      <AlertCircle className="w-4 h-4 shrink-0 mt-0.5" />
      <div className="flex-1 min-w-0">
        <p className="font-semibold">{title}</p>
        <p className="openai-halt-detail text-amber-300/80 mt-0.5 break-words">
          {halt.kind === 'quota' ? 'Add credits or raise the limit at platform.openai.com. ' : `OpenAI says: “${reason}” `}
          No contacts are being marked failed; queued contacts stay in the queue. {when}
          {halt.attempt > 1 && ` This is try ${halt.attempt}.`}
        </p>
      </div>
      {halt.state === 'paused' && (
        <button
          onClick={onRetryNow}
          className="shrink-0 flex items-center gap-1 px-2.5 py-1 rounded-md text-[11px] font-bold bg-amber-500/20 hover:bg-amber-500/30 text-amber-200 border border-amber-500/40 transition-colors"
        >
          <RefreshCw className="w-3 h-3" /> Try now
        </button>
      )}
    </div>
  );
}

function ThemeToggle({ theme, onChange }: { theme: ThemeChoice; onChange: (t: ThemeChoice) => void }) {
  const [open, setOpen] = useState(false);
  const menuRef = useRef<HTMLDivElement>(null);

  useEffect(() => {
    if (!open) return;
    const onClick = (e: MouseEvent) => {
      if (menuRef.current && !menuRef.current.contains(e.target as Node)) setOpen(false);
    };
    document.addEventListener('mousedown', onClick);
    return () => document.removeEventListener('mousedown', onClick);
  }, [open]);

  const ActiveIcon = theme === 'light' ? Sun : theme === 'dark' ? Moon : Monitor;
  const items: { value: ThemeChoice; label: string; Icon: React.ComponentType<{ className?: string }> }[] = [
    { value: 'light', label: 'Light', Icon: Sun },
    { value: 'dark', label: 'Dark', Icon: Moon },
    { value: 'system', label: 'System', Icon: Monitor },
  ];

  return (
    <div className="relative" ref={menuRef}>
      <button
        onClick={() => setOpen(o => !o)}
        className="flex items-center gap-1.5 px-2 py-1 text-gray-300 hover:text-white bg-[#222] hover:bg-[#2e2e2e] rounded-md text-[11px] border border-[#333] transition-colors"
        title="Theme"
      >
        <ActiveIcon className="w-3.5 h-3.5" />
        <ChevronDown className={`w-3 h-3 transition-transform ${open ? 'rotate-180' : ''}`} />
      </button>
      {open && (
        <div className="absolute right-0 top-full mt-2 w-36 bg-[#1e1e1e] border border-[#333] rounded-lg shadow-2xl py-1 z-50">
          {items.map(({ value, label, Icon }) => (
            <button
              key={value}
              onClick={() => { onChange(value); setOpen(false); }}
              className={`w-full flex items-center gap-2.5 px-3 py-1.5 text-[11px] transition-colors ${
                theme === value
                  ? 'bg-[#3ecf8e]/10 text-[#3ecf8e] font-bold'
                  : 'text-gray-300 hover:bg-[#2e2e2e] hover:text-white'
              }`}
            >
              <Icon className="w-3.5 h-3.5" />
              <span className="flex-1 text-left">{label}</span>
              {theme === value && <Check className="w-3 h-3" />}
            </button>
          ))}
        </div>
      )}
    </div>
  );
}

type DedupStats = {
  import_list_id: string;
  total_rows: number;
  inserted: number;
  updated: number;
  within_file_dupes: number;
  cross_list_dupes: number;
  invalid: number;
  source_breakdown: Record<string, number>;
  invalid_breakdown: Record<string, number>;
  created_at: string;
  updated_at: string;
};

function DedupStatsModal({ listId, listName, onClose }: { listId: string; listName: string; onClose: () => void }) {
  const [stats, setStats] = useState<DedupStats | null>(null);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    let cancelled = false;
    (async () => {
      setLoading(true);
      setError(null);
      try {
        const res = await fetch(`/api/import-lists/${encodeURIComponent(listId)}/dedup`);
        if (cancelled) return;
        if (res.status === 404) {
          setStats(null);
          setError('No dedup stats were recorded for this list. It was likely imported before this feature existed.');
        } else if (!res.ok) {
          const j = await res.json().catch(() => ({}));
          setError(j.error || `Request failed (${res.status})`);
        } else {
          setStats(await res.json());
        }
      } catch (e: any) {
        if (!cancelled) setError(e?.message || 'Failed to load dedup stats');
      } finally {
        if (!cancelled) setLoading(false);
      }
    })();
    return () => { cancelled = true; };
  }, [listId]);

  const totalDupes = (stats?.within_file_dupes || 0) + (stats?.cross_list_dupes || 0);
  const denom = stats?.total_rows && stats.total_rows > 0 ? stats.total_rows : 1;
  const pct = (n: number) => `${((n / denom) * 100).toFixed(1)}%`;
  const sortedSources: [string, number][] = stats
    ? (Object.entries(stats.source_breakdown) as [string, number][]).sort((a, b) => b[1] - a[1])
    : [];
  const sortedInvalid: [string, number][] = stats
    ? (Object.entries(stats.invalid_breakdown) as [string, number][]).sort((a, b) => b[1] - a[1])
    : [];

  return (
    <div className="fixed inset-0 z-50 flex items-center justify-center bg-black/60 backdrop-blur-sm" onClick={onClose}>
      <div className="bg-[#0e0e0e] border border-[#2e2e2e] rounded-2xl w-full max-w-2xl max-h-[85vh] flex flex-col shadow-2xl" onClick={e => e.stopPropagation()}>
        <div className="flex items-center justify-between px-6 py-4 border-b border-[#2e2e2e]">
          <div>
            <h3 className="text-sm font-bold text-white flex items-center gap-2">
              <PieChart className="w-4 h-4 text-[#3ecf8e]" />
              Dedup breakdown
            </h3>
            <p className="text-[10px] text-gray-500 mt-0.5 truncate max-w-[480px]">{listName}</p>
          </div>
          <button
            onClick={onClose}
            className="text-gray-500 hover:text-white text-lg font-bold w-8 h-8 flex items-center justify-center rounded-lg hover:bg-[#2e2e2e] transition-colors"
          >
            <X className="w-4 h-4" />
          </button>
        </div>

        <div className="flex-1 overflow-y-auto custom-scrollbar p-6 space-y-5">
          {loading ? (
            <div className="flex flex-col items-center justify-center py-10 text-center">
              <Loader2 className="w-6 h-6 text-[#3ecf8e] animate-spin mb-3" />
              <p className="text-xs text-gray-500">Loading dedup stats…</p>
            </div>
          ) : error ? (
            <div className="bg-amber-500/10 border border-amber-500/30 text-amber-300 text-[12px] rounded-lg p-4 flex items-start gap-2">
              <AlertCircle className="w-4 h-4 shrink-0 mt-0.5" />
              <span>{error}</span>
            </div>
          ) : stats ? (
            <>
              <div className="grid grid-cols-2 sm:grid-cols-4 gap-3">
                <div className="bg-[#1c1c1c] border border-[#2e2e2e] rounded-xl p-3">
                  <p className="text-xl font-bold text-white tabular-nums">{stats.total_rows.toLocaleString()}</p>
                  <p className="text-[9px] text-gray-500 uppercase tracking-wider font-bold mt-1">Total rows</p>
                </div>
                <div className="bg-[#1c1c1c] border border-[#2e2e2e] rounded-xl p-3">
                  <p className="text-xl font-bold text-[#3ecf8e] tabular-nums">{stats.inserted.toLocaleString()}</p>
                  <p className="text-[9px] text-gray-500 uppercase tracking-wider font-bold mt-1">Inserted</p>
                </div>
                <div className="bg-[#1c1c1c] border border-[#2e2e2e] rounded-xl p-3">
                  <p className="text-xl font-bold text-amber-400 tabular-nums">{totalDupes.toLocaleString()}</p>
                  <p className="text-[9px] text-gray-500 uppercase tracking-wider font-bold mt-1">Duplicates</p>
                  {stats.total_rows > 0 && (
                    <p className="text-[9px] text-gray-600 mt-0.5">{pct(totalDupes)} of file</p>
                  )}
                </div>
                <div className="bg-[#1c1c1c] border border-[#2e2e2e] rounded-xl p-3">
                  <p className="text-xl font-bold text-rose-400 tabular-nums">{stats.invalid.toLocaleString()}</p>
                  <p className="text-[9px] text-gray-500 uppercase tracking-wider font-bold mt-1">Invalid</p>
                </div>
              </div>

              <div className="bg-[#1c1c1c] border border-[#2e2e2e] rounded-xl p-4">
                <p className="text-[10px] font-bold text-gray-400 uppercase tracking-wider mb-3">Within this file</p>
                <div className="flex items-baseline justify-between">
                  <span className="text-sm text-gray-300">Same email seen more than once in the upload</span>
                  <span className="text-sm font-mono font-bold text-amber-300 tabular-nums">{stats.within_file_dupes.toLocaleString()}</span>
                </div>
              </div>

              <div className="bg-[#1c1c1c] border border-[#2e2e2e] rounded-xl p-4">
                <p className="text-[10px] font-bold text-gray-400 uppercase tracking-wider mb-3">From other lists</p>
                {sortedSources.length === 0 ? (
                  <p className="text-[11px] text-gray-500 italic">No duplicates came from other existing lists.</p>
                ) : (
                  <div className="space-y-2">
                    {sortedSources.map(([src, count]) => {
                      const sliceDenom = stats.cross_list_dupes > 0 ? stats.cross_list_dupes : 1;
                      const slicePct = ((count / sliceDenom) * 100).toFixed(1);
                      const widthPct = Math.min(100, (count / sliceDenom) * 100);
                      return (
                        <div key={src}>
                          <div className="flex items-baseline justify-between mb-1">
                            <span className="text-[12px] text-gray-300 truncate max-w-[60%]" title={src}>{src}</span>
                            <span className="text-[11px] font-mono text-gray-400 tabular-nums">
                              {count.toLocaleString()}
                              <span className="text-gray-600 ml-2">{slicePct}%</span>
                            </span>
                          </div>
                          <div className="h-1.5 bg-[#0e0e0e] rounded-full overflow-hidden">
                            <div className="h-full bg-[#3ecf8e]/60" style={{ width: `${widthPct}%` }} />
                          </div>
                        </div>
                      );
                    })}
                  </div>
                )}
              </div>

              {sortedInvalid.length > 0 && (
                <div className="bg-[#1c1c1c] border border-[#2e2e2e] rounded-xl p-4">
                  <p className="text-[10px] font-bold text-gray-400 uppercase tracking-wider mb-3">Invalid by reason</p>
                  <div className="space-y-1.5">
                    {sortedInvalid.map(([reason, count]) => (
                      <div key={reason} className="flex items-baseline justify-between">
                        <span className="text-[12px] text-gray-300 truncate max-w-[70%]" title={reason}>{reason}</span>
                        <span className="text-[11px] font-mono text-rose-300 tabular-nums">{count.toLocaleString()}</span>
                      </div>
                    ))}
                  </div>
                </div>
              )}

              <p className="text-[10px] text-gray-600 text-center">
                Captured at upload · {new Date(stats.updated_at).toLocaleString()}
              </p>
            </>
          ) : null}
        </div>
      </div>
    </div>
  );
}

function ImportedListsTable({
  lists,
  loading,
  statsLoading = false,
  statsSource,
  activeListFilter,
  exportJobs,
  deleteJobs,
  onOpenList,
  onEnrichList,
  onControlList,
  onStartExport,
  onClearExport,
  onRenameList,
  onDeleteList,
  onClearDeleteJob,
  onSetListBucketed,
  onGoToImport,
  showAllListsRow = true,
}: {
  lists: { id: string; name: string; contact_count: number; created_at: string; enriched_count?: number; failed_count?: number; bucketed?: boolean; manually_bucketed?: boolean; bucketing_run_count?: number; queue_state?: 'running' | 'queued' | 'paused' | 'cancelled' | null; enqueue?: ListEnqueueState | null }[];
  loading: boolean;
  statsLoading?: boolean;
  statsSource: 'rpc' | 'fallback';
  activeListFilter: string | null;
  exportJobs: ExportJob[];
  deleteJobs?: DeleteJob[];
  onOpenList: (name: string | null) => void;
  onEnrichList: (name: string, contactCount: number, mode?: 'resume' | 'reenrich') => void;
  onControlList: (name: string, action: 'pause' | 'continue' | 'cancel') => void;
  onStartExport: (name: string) => void;
  onClearExport: (jobId: string) => void;
  onRenameList?: (oldName: string, newName: string) => void;
  onDeleteList?: (id: string, name: string) => Promise<boolean>;
  onClearDeleteJob?: (jobId: string) => void;
  onSetListBucketed?: (id: string, manually_bucketed: boolean) => void;
  onGoToImport?: () => void;
  showAllListsRow?: boolean;
}) {
  // Pick the most recent job per list so the button reflects the current
  // attempt (e.g. a fresh build supersedes a stale failed job).
  const latestJobByList = new Map<string, ExportJob>();
  for (const j of exportJobs) {
    const existing = latestJobByList.get(j.listName);
    const stamp = j.completedAt || j.createdAt;
    if (!existing || stamp.localeCompare(existing.completedAt || existing.createdAt) > 0) {
      latestJobByList.set(j.listName, j);
    }
  }

  // Same idea for delete jobs, keyed by the list's stable id so a
  // rename mid-delete doesn't decouple the row from its job.
  const latestDeleteJobByListId = new Map<string, DeleteJob>();
  for (const j of (deleteJobs || [])) {
    const existing = latestDeleteJobByListId.get(j.listId);
    const stamp = j.completedAt || j.createdAt;
    if (!existing || stamp.localeCompare(existing.completedAt || existing.createdAt) > 0) {
      latestDeleteJobByListId.set(j.listId, j);
    }
  }

  const [editingId, setEditingId] = useState<string | null>(null);
  const [editingValue, setEditingValue] = useState('');
  const [renamingId, setRenamingId] = useState<string | null>(null);
  const [confirmingDeleteId, setConfirmingDeleteId] = useState<string | null>(null);
  const [dedupModalFor, setDedupModalFor] = useState<{ id: string; name: string } | null>(null);
  // React batches state updates within an event tick, so editingId can still
  // read as `l.id` inside the onBlur that fires right after a Save click.
  // The ref short-circuits the second call without waiting for the re-render.
  const submitGuardRef = useRef(false);

  const beginRename = (l: { id: string; name: string }) => {
    setEditingId(l.id);
    setEditingValue(l.name);
  };

  const cancelRename = () => {
    setEditingId(null);
    setEditingValue('');
  };

  // Kick off the server-side delete job. The handler returns as soon as
  // the worker is queued — actual progress comes from the polled
  // deleteJobs prop, so closing the tab no longer cancels the work.
  const handleDelete = async (l: { id: string; name: string }) => {
    if (!onDeleteList) return;
    setConfirmingDeleteId(null);
    await onDeleteList(l.id, l.name);
  };

  const submitRename = async (l: { id: string; name: string }) => {
    if (submitGuardRef.current) return;
    if (editingId !== l.id) return;
    submitGuardRef.current = true;
    const newName = editingValue.trim();
    setEditingId(null);
    if (!newName || newName === l.name) {
      setEditingValue('');
      submitGuardRef.current = false;
      return;
    }
    setRenamingId(l.id);
    try {
      const res = await fetch(`/api/import-lists/${encodeURIComponent(l.id)}`, {
        method: 'PATCH',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ name: newName }),
      });
      if (!res.ok) {
        const err = await res.json().catch(() => ({}));
        window.alert(err.error || `Rename failed (${res.status})`);
        return;
      }
      onRenameList?.(l.name, newName);
    } catch (e: any) {
      window.alert(e?.message || 'Rename failed');
    } finally {
      setRenamingId(null);
      setEditingValue('');
      submitGuardRef.current = false;
    }
  };

  return (
    <>
      {statsSource === 'fallback' && (
        <div className="px-6 py-2.5 bg-amber-500/10 border-b border-amber-500/30 text-amber-400 text-[11px] flex items-start gap-2">
          <AlertCircle className="w-3.5 h-3.5 shrink-0 mt-0.5" />
          <span>
            <span className="font-bold">Progress stats unavailable.</span> The stats endpoint failed — rows show their last loaded counts (or 0). Auto-retrying every few seconds; if this persists, check the server logs and that <code className="bg-black/30 px-1 rounded">supabase/migrations/20260612_list_stats_cache.sql</code> is applied.
          </span>
        </div>
      )}

      {loading && lists.length === 0 ? (
        <div className="flex flex-col items-center justify-center py-20 px-6 text-center">
          <Loader2 className="w-8 h-8 text-[#3ecf8e] animate-spin mb-3" />
          <p className="text-sm font-bold text-gray-400">Loading lists…</p>
          <p className="text-[11px] text-gray-600 mt-1">Aggregating enrichment stats</p>
        </div>
      ) : lists.length === 0 ? (
        <div className="flex flex-col items-center justify-center py-20 px-6 text-center">
          <Upload className="w-10 h-10 text-gray-700 mb-3" />
          <p className="text-sm font-bold text-gray-400">No lists yet</p>
          <p className="text-[11px] text-gray-600 mt-1 mb-5">Import a CSV to get started.</p>
          {onGoToImport && (
            <button
              onClick={onGoToImport}
              className="px-4 py-2 bg-[#3ecf8e] text-black rounded-lg text-xs font-bold hover:bg-[#2fb37a] transition-colors flex items-center gap-1.5"
            >
              <Upload className="w-3.5 h-3.5" /> Import CSV
            </button>
          )}
        </div>
      ) : (
        <table className="w-full text-[11px]">
          <thead className="sticky top-0 bg-[#0e0e0e] z-10">
            <tr className="border-b border-[#2e2e2e]">
              {/* w-auto + the explicit widths on the other columns push the
                  list name column to absorb the remaining horizontal space,
                  which is what stops long names from wrapping. */}
              <th className="px-5 py-2.5 text-left text-[9px] font-bold text-gray-500 uppercase tracking-wider w-auto">List Name</th>
              <th className="px-5 py-2.5 text-right text-[9px] font-bold text-gray-500 uppercase tracking-wider w-[110px]">Contacts</th>
              <th className="px-5 py-2.5 text-left text-[9px] font-bold text-gray-500 uppercase tracking-wider w-[170px]">Enrichment Progress</th>
              <th className="px-5 py-2.5 text-right text-[9px] font-bold text-gray-500 uppercase tracking-wider">Imported</th>
              <th className="px-5 py-2.5 text-right text-[9px] font-bold text-gray-500 uppercase tracking-wider">Actions</th>
            </tr>
          </thead>
          <tbody className="divide-y divide-[#2e2e2e]">
            {showAllListsRow && (
              <tr
                onClick={() => onOpenList(null)}
                className={`cursor-pointer transition-colors ${!activeListFilter ? 'bg-[#3ecf8e]/10 text-[#3ecf8e]' : 'hover:bg-white/[0.02] text-gray-300'}`}
              >
                <td className="px-5 py-2.5 font-bold">All lists</td>
                <td className="px-5 py-2.5 text-right text-gray-500 font-mono">—</td>
                <td className="px-5 py-2.5 text-gray-500">—</td>
                <td className="px-5 py-2.5 text-right text-gray-500">—</td>
                <td className="px-5 py-2.5 text-right text-[10px] text-gray-500 italic">Click to view all</td>
              </tr>
            )}
            {lists.map(l => {
              const active = activeListFilter === l.name;
              const job = latestJobByList.get(l.name);
              const deleteJob = latestDeleteJobByListId.get(l.id);
              const isEditing = editingId === l.id;
              const isRenaming = renamingId === l.id;
              const isDeleting = deleteJob?.status === 'running';
              const deleteFailed = deleteJob?.status === 'failed';
              const isConfirmingDelete = confirmingDeleteId === l.id;
              const rowLocked = isEditing || isRenaming || isDeleting || isConfirmingDelete;
              const deletePct = isDeleting && deleteJob && deleteJob.contactsTotal > 0
                ? Math.min(100, Math.round((deleteJob.contactsDeleted / deleteJob.contactsTotal) * 100))
                : 0;
              return (
                <tr
                  key={l.id}
                  onClick={() => { if (!rowLocked) onOpenList(l.name); }}
                  className={`transition-colors ${rowLocked ? '' : 'cursor-pointer'} ${active ? 'bg-[#3ecf8e]/10' : 'hover:bg-white/[0.02]'} ${isConfirmingDelete || deleteFailed ? 'bg-red-500/5' : ''}`}
                >
                  <td className={`px-5 py-2.5 font-medium ${active ? 'text-[#3ecf8e]' : 'text-gray-300'}`}>
                    {isEditing ? (
                      <input
                        autoFocus
                        value={editingValue}
                        onChange={e => setEditingValue(e.target.value)}
                        onClick={e => e.stopPropagation()}
                        onKeyDown={e => {
                          e.stopPropagation();
                          if (e.key === 'Enter') { e.preventDefault(); submitRename(l); }
                          else if (e.key === 'Escape') { e.preventDefault(); cancelRename(); }
                        }}
                        onBlur={() => submitRename(l)}
                        className="w-full bg-[#1c1c1c] border border-[#3ecf8e] rounded px-2 py-1 text-[11px] text-white outline-none"
                      />
                    ) : isRenaming ? (
                      <span className="flex items-center gap-2 text-gray-400">
                        <Loader2 className="w-3 h-3 animate-spin" />
                        Renaming…
                      </span>
                    ) : isDeleting ? (
                      <div className="flex flex-col gap-1">
                        <span className="flex items-center gap-2 text-red-400 text-[11px]">
                          <Loader2 className="w-3 h-3 animate-spin shrink-0" />
                          Deleting {l.name}
                        </span>
                        <div className="flex items-center gap-2">
                          <div className="flex-1 h-1 bg-[#1c1c1c] rounded-full overflow-hidden max-w-[260px]">
                            <div className="h-full bg-red-500 transition-all" style={{ width: `${deletePct}%` }} />
                          </div>
                          <span className="text-[9px] font-mono text-gray-500 tabular-nums shrink-0">
                            {deleteJob!.contactsDeleted.toLocaleString()} / {deleteJob!.contactsTotal.toLocaleString()}
                          </span>
                        </div>
                      </div>
                    ) : deleteFailed ? (
                      <span className="flex items-center gap-2 text-red-400">
                        <AlertCircle className="w-3 h-3" />
                        {l.name} <span className="text-[10px] text-red-400/70 font-normal">— delete failed: {deleteJob!.error || 'unknown error'}</span>
                      </span>
                    ) : (
                      <div className="flex flex-col gap-1">
                        <span>{l.name}</span>
                        <span className="inline-flex items-center gap-1.5">
                          {l.queue_state === 'running' && (
                            <span
                              className="inline-flex items-center gap-1 px-1.5 py-0.5 rounded text-[9px] font-bold bg-[#3ecf8e]/15 text-[#3ecf8e] border border-[#3ecf8e]/40"
                              title="Enrichment running — worker is currently processing this list."
                            >
                              <Loader2 className="w-2.5 h-2.5 animate-spin" /> Enriching
                            </span>
                          )}
                          {l.queue_state === 'queued' && (
                            <span
                              className="inline-flex items-center gap-1 px-1.5 py-0.5 rounded text-[9px] font-bold bg-amber-500/15 text-amber-300 border border-amber-500/40"
                              title="Queued — another list is enriching ahead of this one. FIFO: it'll start when the current list drains."
                            >
                              <Zap className="w-2.5 h-2.5" /> Queued
                            </span>
                          )}
                          {l.queue_state === 'paused' && (
                            <span
                              className="inline-flex items-center gap-1 px-1.5 py-0.5 rounded text-[9px] font-bold bg-amber-500/15 text-amber-300 border border-amber-500/40"
                              title="Paused — this run is parked. Continue resumes the remaining un-enriched contacts."
                            >
                              <Pause className="w-2.5 h-2.5" /> Paused
                            </span>
                          )}
                          {l.queue_state === 'cancelled' && (
                            <span
                              className="inline-flex items-center gap-1 px-1.5 py-0.5 rounded text-[9px] font-bold bg-red-500/15 text-red-400 border border-red-500/40"
                              title="Cancelled — the queued items were cleared (completed rows kept). Re-Run to enrich the whole list again."
                            >
                              <Ban className="w-2.5 h-2.5" /> Cancelled
                            </span>
                          )}
                          {l.bucketed && (
                            <span
                              className="inline-flex items-center gap-1 px-1.5 py-0.5 rounded text-[9px] font-bold bg-[#3ecf8e]/15 text-[#3ecf8e] border border-[#3ecf8e]/30"
                              title={
                                (l.bucketing_run_count || 0) > 0
                                  ? `Used in ${l.bucketing_run_count} bucketing run${(l.bucketing_run_count || 1) === 1 ? '' : 's'}${l.manually_bucketed ? ' (also marked manually)' : ''}`
                                  : 'Marked as bucketed manually'
                              }
                            >
                              <Layers className="w-2.5 h-2.5" /> Bucketed
                            </span>
                          )}
                          {onSetListBucketed && !l.bucketed && (
                            <button
                              onClick={e => { e.stopPropagation(); onSetListBucketed(l.id, true); }}
                              className="inline-flex items-center gap-1 px-1.5 py-0.5 rounded text-[9px] font-bold bg-[#1c1c1c] border border-[#2e2e2e] text-gray-400 hover:text-[#3ecf8e] hover:border-[#3ecf8e]/40 transition-colors"
                              title="Mark this list as bucketed (manual override)"
                            >
                              <Layers className="w-2.5 h-2.5" /> Mark bucketed
                            </button>
                          )}
                          {onSetListBucketed && l.bucketed && l.manually_bucketed && (l.bucketing_run_count || 0) === 0 && (
                            <button
                              onClick={e => { e.stopPropagation(); onSetListBucketed(l.id, false); }}
                              className="inline-flex items-center gap-1 px-1.5 py-0.5 rounded text-[9px] font-bold bg-[#1c1c1c] border border-[#2e2e2e] text-gray-500 hover:text-red-400 hover:border-red-500/40 transition-colors"
                              title="Remove manual bucketed marking"
                            >
                              <X className="w-2.5 h-2.5" /> Unmark
                            </button>
                          )}
                        </span>
                      </div>
                    )}
                  </td>
                  <td className="px-5 py-2.5 text-gray-400 text-right font-mono">{l.contact_count.toLocaleString()}</td>
                  <td className="px-5 py-2.5"><EnrichmentProgress list={l} statsLoading={statsLoading} /></td>
                  <td className="px-5 py-2.5 text-gray-500 text-right">
                    {new Date(l.created_at).toLocaleDateString('en-US', { month: 'short', day: 'numeric', year: 'numeric', hour: '2-digit', minute: '2-digit' })}
                  </td>
                  <td className="px-5 py-2.5 text-right">
                    <div className="flex items-center justify-end gap-1.5">
                      {isEditing ? (
                        <>
                          <button
                            onMouseDown={e => { e.preventDefault(); e.stopPropagation(); submitRename(l); }}
                            className="px-2 py-1 rounded-md text-[10px] font-bold bg-[#3ecf8e] text-black hover:bg-[#2fb37a] transition-colors flex items-center gap-1"
                            title="Save name (Enter)"
                          >
                            <Check className="w-3 h-3" /> Save
                          </button>
                          <button
                            onMouseDown={e => { e.preventDefault(); e.stopPropagation(); cancelRename(); }}
                            className="px-2 py-1 rounded-md text-[10px] font-bold bg-[#1c1c1c] border border-[#2e2e2e] text-gray-300 hover:border-gray-500 hover:text-white transition-colors flex items-center gap-1"
                            title="Cancel (Esc)"
                          >
                            <X className="w-3 h-3" /> Cancel
                          </button>
                        </>
                      ) : isConfirmingDelete ? (
                        <>
                          <span className="text-[10px] text-red-400 font-bold mr-1">
                            Delete {l.contact_count.toLocaleString()} contacts + enrichments?
                          </span>
                          <button
                            onClick={e => { e.stopPropagation(); handleDelete(l); }}
                            className="px-2 py-1 rounded-md text-[10px] font-bold bg-red-500 text-white hover:bg-red-600 transition-colors flex items-center gap-1"
                            title="Confirm delete"
                          >
                            <Trash2 className="w-3 h-3" /> Yes, delete
                          </button>
                          <button
                            onClick={e => { e.stopPropagation(); setConfirmingDeleteId(null); }}
                            className="px-2 py-1 rounded-md text-[10px] font-bold bg-[#1c1c1c] border border-[#2e2e2e] text-gray-300 hover:border-gray-500 hover:text-white transition-colors flex items-center gap-1"
                            title="Cancel"
                          >
                            <X className="w-3 h-3" /> Cancel
                          </button>
                        </>
                      ) : isDeleting ? (
                        <span className="text-[10px] text-red-400 font-bold flex items-center gap-1">
                          <Loader2 className="w-3 h-3 animate-spin" />
                          Deleting… {deletePct}%
                        </span>
                      ) : deleteFailed ? (
                        <>
                          {onDeleteList && (
                            <button
                              onClick={e => { e.stopPropagation(); onDeleteList(l.id, l.name); }}
                              className="px-2 py-1 rounded-md text-[10px] font-bold bg-red-500/15 border border-red-500/40 text-red-400 hover:bg-red-500/25 transition-colors flex items-center gap-1"
                              title="Retry deletion"
                            >
                              <RefreshCw className="w-3 h-3" /> Retry
                            </button>
                          )}
                          {onClearDeleteJob && deleteJob && (
                            <button
                              onClick={e => { e.stopPropagation(); onClearDeleteJob(deleteJob.id); }}
                              className="p-1 rounded-md bg-[#1c1c1c] border border-[#2e2e2e] text-gray-500 hover:text-white hover:border-gray-500 transition-colors"
                              title="Dismiss error"
                            >
                              <X className="w-3 h-3" />
                            </button>
                          )}
                        </>
                      ) : (
                        <>
                          <button
                            onClick={e => { e.stopPropagation(); onOpenList(l.name); }}
                            className="px-2 py-1 rounded-md text-[10px] font-bold bg-[#1c1c1c] border border-[#2e2e2e] text-gray-300 hover:border-gray-500 hover:text-white transition-colors flex items-center gap-1"
                            title="Open contacts"
                          >
                            <ExternalLink className="w-3 h-3" /> Open
                          </button>
                          <button
                            onClick={e => { e.stopPropagation(); setDedupModalFor({ id: l.id, name: l.name }); }}
                            className="px-2 py-1 rounded-md text-[10px] font-bold bg-[#1c1c1c] border border-[#2e2e2e] text-gray-300 hover:border-[#3ecf8e]/40 hover:text-[#3ecf8e] transition-colors flex items-center gap-1"
                            title="Show dedup breakdown for this upload"
                          >
                            <PieChart className="w-3 h-3" /> Dedup
                          </button>
                          {onRenameList && (
                            <button
                              onClick={e => { e.stopPropagation(); beginRename(l); }}
                              disabled={isRenaming}
                              className="px-2 py-1 rounded-md text-[10px] font-bold bg-[#1c1c1c] border border-[#2e2e2e] text-gray-300 hover:border-gray-500 hover:text-white transition-colors flex items-center gap-1 disabled:opacity-50"
                              title="Rename list"
                            >
                              <Pencil className="w-3 h-3" /> Rename
                            </button>
                          )}
                          {(() => {
                            // Per-list run-state machine over queue_state
                            // (from get_list_enrichment_queue_state):
                            //   running / queued → Pause + Cancel
                            //   paused           → Continue + Cancel
                            //   cancelled        → Re-Run enrichment (all)
                            //   null (idle)      → Enrich / Resume / Re-enrich
                            //
                            // Semantics: Pause parks the run; Continue resumes
                            // only the remaining un-enriched contacts. Cancel
                            // clears the queued items (keeps completed/failed);
                            // Re-Run re-queues every contact in the list.
                            const qs = l.queue_state;
                            const total = l.contact_count || 0;
                            const done = (l.enriched_count || 0) + (l.failed_count || 0);

                            const ctrlBtn = 'px-2 py-1 rounded-md text-[10px] font-bold flex items-center gap-1 whitespace-nowrap transition-colors border';
                            const pauseCls = `${ctrlBtn} bg-[#1c1c1c] border-[#2e2e2e] text-amber-300 hover:border-amber-400/50 hover:text-amber-200`;
                            const cancelCls = `${ctrlBtn} bg-[#1c1c1c] border-[#2e2e2e] text-red-400 hover:border-red-500/50 hover:text-red-300`;
                            const goCls = `${ctrlBtn} border-transparent bg-[#3ecf8e] text-black hover:bg-[#2fb37a]`;

                            const cancelBtn = (
                              <button
                                onClick={e => { e.stopPropagation(); onControlList(l.name, 'cancel'); }}
                                className={cancelCls}
                                title="Cancel this run — clears the queued items (keeps completed rows). You can then Re-Run the whole list."
                              >
                                <Ban className="w-3 h-3 shrink-0" /> Cancel
                              </button>
                            );

                            // Enqueue in flight for this row: POST /api/enrich
                            // answered 202 and the server is still resolving
                            // contacts or inserting job_items. Show what it's
                            // doing — a working click used to look exactly
                            // like a dead one. This wins over the queue badge:
                            // items land in batches, so the list looks
                            // 'queued' minutes before the fill is complete.
                            // Cancel is offered once a job row exists.
                            const eq = l.enqueue;
                            if (eq && eq.phase !== 'failed') {
                              const busyLabel = eq.phase === 'resolving'
                                ? 'Resolving contacts…'
                                : eq.queued > 0
                                  ? `Queueing ${eq.queued.toLocaleString()} / ${eq.total.toLocaleString()}…`
                                  : `Queueing ${eq.total.toLocaleString()} contacts…`;
                              return (
                                <>
                                  <button
                                    disabled
                                    className={`${ctrlBtn} border-transparent bg-[#3ecf8e]/50 text-black cursor-wait`}
                                    title="Enrichment is being queued in the background — the row switches to Pause / Cancel once every item has landed."
                                  >
                                    <Loader2 className="w-3 h-3 shrink-0 animate-spin" /> {busyLabel}
                                  </button>
                                  {eq.phase === 'queueing' && cancelBtn}
                                </>
                              );
                            }

                            if (qs === 'running' || qs === 'queued') {
                              return (
                                <>
                                  <button
                                    onClick={e => { e.stopPropagation(); onControlList(l.name, 'pause'); }}
                                    className={pauseCls}
                                    title="Pause this run — stops after in-flight items; Continue resumes the remaining un-enriched contacts."
                                  >
                                    <Pause className="w-3 h-3 shrink-0" /> Pause
                                  </button>
                                  {cancelBtn}
                                </>
                              );
                            }

                            if (qs === 'paused') {
                              return (
                                <>
                                  <button
                                    onClick={e => { e.stopPropagation(); onControlList(l.name, 'continue'); }}
                                    className={goCls}
                                    title="Continue — resume enrichment for the remaining un-enriched contacts."
                                  >
                                    <Play className="w-3 h-3 shrink-0" /> Continue
                                  </button>
                                  {cancelBtn}
                                </>
                              );
                            }

                            if (qs === 'cancelled') {
                              return (
                                <button
                                  onClick={e => { e.stopPropagation(); onEnrichList(l.name, l.contact_count, 'reenrich'); }}
                                  className={goCls}
                                  title="Re-Run enrichment for every contact in this list (all contacts — enriched, failed, and un-enriched)."
                                >
                                  <RefreshCw className="w-3 h-3 shrink-0" /> Re-Run enrichment
                                </button>
                              );
                            }

                            const enqueueError = eq?.phase === 'failed' ? (eq.error || 'unknown error') : null;

                            // Idle — the original three-state button.
                            const allDone = total > 0 && done >= total;
                            const fresh = done === 0;
                            const mode: 'resume' | 'reenrich' = allDone ? 'reenrich' : 'resume';
                            const label = allDone ? 'Re-enrich' : fresh ? 'Enrich' : 'Resume';
                            const title = allDone
                              ? 'Re-enrich every contact in this list (re-runs classification on already-done rows)'
                              : fresh
                                ? 'Enrich all contacts in this list'
                                : 'Resume — only contacts without an enrichment row will be queued';
                            return (
                              <>
                                {enqueueError && (
                                  <span
                                    className="text-[10px] text-red-400 max-w-[240px] truncate flex items-center gap-1"
                                    title={`The last Enrich click failed on the server: ${enqueueError} — click ${label} to retry.`}
                                  >
                                    <AlertCircle className="w-3 h-3 shrink-0" /> Enrich failed: {enqueueError}
                                  </span>
                                )}
                                <button
                                  onClick={e => { e.stopPropagation(); onEnrichList(l.name, l.contact_count, mode); }}
                                  className={goCls}
                                  title={enqueueError ? `Retry — ${title}` : title}
                                >
                                  <Zap className="w-3 h-3 shrink-0" /> {label}
                                </button>
                              </>
                            );
                          })()}
                          <ExportButton job={job} listName={l.name} onStart={onStartExport} onClear={onClearExport} />
                          {onDeleteList && (
                            <button
                              onClick={e => { e.stopPropagation(); setConfirmingDeleteId(l.id); }}
                              className="p-1 rounded-md bg-[#1c1c1c] border border-[#2e2e2e] text-gray-500 hover:text-red-400 hover:border-red-500/40 transition-colors"
                              title="Delete list (removes contacts + enrichments)"
                            >
                              <Trash2 className="w-3 h-3" />
                            </button>
                          )}
                        </>
                      )}
                    </div>
                  </td>
                </tr>
              );
            })}
          </tbody>
        </table>
      )}
      {dedupModalFor && (
        <DedupStatsModal
          listId={dedupModalFor.id}
          listName={dedupModalFor.name}
          onClose={() => setDedupModalFor(null)}
        />
      )}
    </>
  );
}

function ListSelectorModal({
  lists,
  loading,
  statsLoading = false,
  statsSource,
  activeListFilter,
  exportJobs,
  deleteJobs,
  onClose,
  onOpenList,
  onEnrichList,
  onControlList,
  onStartExport,
  onClearExport,
  onRenameList,
  onDeleteList,
  onClearDeleteJob,
  onSetListBucketed,
  onGoToImport,
}: {
  lists: { id: string; name: string; contact_count: number; created_at: string; enriched_count?: number; failed_count?: number; bucketed?: boolean; manually_bucketed?: boolean; bucketing_run_count?: number; queue_state?: 'running' | 'queued' | 'paused' | 'cancelled' | null; enqueue?: ListEnqueueState | null }[];
  loading: boolean;
  statsLoading?: boolean;
  statsSource: 'rpc' | 'fallback';
  activeListFilter: string | null;
  exportJobs: ExportJob[];
  deleteJobs?: DeleteJob[];
  onClose: () => void;
  onOpenList: (name: string | null) => void;
  onEnrichList: (name: string, contactCount: number, mode?: 'resume' | 'reenrich') => void;
  onControlList: (name: string, action: 'pause' | 'continue' | 'cancel') => void;
  onStartExport: (name: string) => void;
  onClearExport: (jobId: string) => void;
  onRenameList?: (oldName: string, newName: string) => void;
  onDeleteList?: (id: string, name: string) => Promise<boolean>;
  onClearDeleteJob?: (jobId: string) => void;
  onSetListBucketed?: (id: string, manually_bucketed: boolean) => void;
  onGoToImport: () => void;
}) {
  return (
    <div className="fixed inset-0 z-50 flex items-center justify-center bg-black/60 backdrop-blur-sm" onClick={onClose}>
      <div className="bg-[#0e0e0e] border border-[#2e2e2e] rounded-2xl w-full max-w-5xl max-h-[85vh] flex flex-col shadow-2xl" onClick={e => e.stopPropagation()}>
        <div className="flex items-center justify-between px-6 py-4 border-b border-[#2e2e2e]">
          <div>
            <h3 className="text-sm font-bold text-white flex items-center gap-2"><List className="w-4 h-4 text-[#3ecf8e]" /> Select list</h3>
            <p className="text-[10px] text-gray-500 mt-0.5">{lists.length} {lists.length === 1 ? 'list' : 'lists'} · sorted by upload date</p>
          </div>
          <button
            onClick={onClose}
            className="text-gray-500 hover:text-white text-lg font-bold w-8 h-8 flex items-center justify-center rounded-lg hover:bg-[#2e2e2e] transition-colors"
          >
            ×
          </button>
        </div>

        <div className="flex-1 overflow-y-auto custom-scrollbar">
          <ImportedListsTable
            lists={lists}
            loading={loading}
            statsLoading={statsLoading}
            statsSource={statsSource}
            activeListFilter={activeListFilter}
            exportJobs={exportJobs}
            deleteJobs={deleteJobs}
            onOpenList={onOpenList}
            onEnrichList={onEnrichList}
            onControlList={onControlList}
            onStartExport={onStartExport}
            onClearExport={onClearExport}
            onRenameList={onRenameList}
            onDeleteList={onDeleteList}
            onClearDeleteJob={onClearDeleteJob}
            onSetListBucketed={onSetListBucketed}
            onGoToImport={onGoToImport}
          />
        </div>

        <div className="px-6 py-3 border-t border-[#2e2e2e] flex justify-end">
          <button
            onClick={onClose}
            className="px-4 py-2 bg-[#2e2e2e] text-gray-300 rounded-lg text-xs font-bold hover:bg-[#3e3e3e] transition-colors"
          >
            Close
          </button>
        </div>
      </div>
    </div>
  );
}

function EnrichmentProgress({ list, statsLoading = false }: {
  list: { contact_count: number; enriched_count?: number; failed_count?: number };
  statsLoading?: boolean;
}) {
  const total = list.contact_count || 0;

  // The lazy /api/import-lists/stats fetch hasn't landed yet for this
  // row — render an animated placeholder so the bar doesn't read as
  // "0% · N pending" (which previously made every list look like the
  // enrichment had failed before the stats request even returned).
  // Uses `animate-pulse` (standard Tailwind) instead of a custom
  // shimmer keyframe because Tailwind is loaded from the CDN at
  // runtime with no build step — custom animations would no-op.
  if (statsLoading && list.enriched_count === undefined) {
    return (
      <div className="flex flex-col gap-1 min-w-[150px]">
        <div className="flex items-center gap-2">
          <div className="flex-1 h-1.5 bg-[#1c1c1c] rounded-full overflow-hidden">
            <div className="h-full w-1/3 bg-[#3ecf8e]/40 rounded-full animate-pulse" />
          </div>
          <Loader2 className="w-3 h-3 text-gray-500 animate-spin shrink-0" />
        </div>
        <div className="text-[9px] text-gray-600 font-mono flex items-center gap-1">
          <span className="animate-pulse">loading stats…</span>
          <span className="text-gray-700">· {total.toLocaleString()} contacts</span>
        </div>
      </div>
    );
  }

  const completed = list.enriched_count || 0;
  const failed = list.failed_count || 0;
  const pending = Math.max(0, total - completed - failed);

  if (total === 0) return <span className="text-gray-500">—</span>;

  const completedPct = (completed / total) * 100;
  const failedPct = (failed / total) * 100;
  const processedPct = Math.min(100, completedPct + failedPct);
  const isDone = pending === 0 && (completed + failed) > 0;

  return (
    <div className="flex flex-col gap-1 min-w-[150px]">
      <div className="flex items-center gap-2">
        <div className="flex-1 h-1.5 bg-[#1c1c1c] rounded-full overflow-hidden flex">
          <div
            className="h-full bg-[#3ecf8e] transition-all"
            style={{ width: `${completedPct}%` }}
          />
          <div
            className="h-full bg-amber-500/70 transition-all"
            style={{ width: `${failedPct}%` }}
          />
        </div>
        {isDone ? (
          <span className="text-[9px] font-bold text-[#3ecf8e] flex items-center gap-0.5 shrink-0">
            <CheckCircle2 className="w-3 h-3" /> DONE
          </span>
        ) : (
          <span className="text-[9px] font-mono text-gray-400 shrink-0 tabular-nums">
            {Math.round(processedPct)}%
          </span>
        )}
      </div>
      <div className="text-[9px] text-gray-500 font-mono flex gap-2">
        <span className="text-[#3ecf8e]">✓ {completed.toLocaleString()}</span>
        {failed > 0 && <span className="text-amber-500/90">✕ {failed.toLocaleString()}</span>}
        {pending > 0 && <span className="text-gray-500">· {pending.toLocaleString()} pending</span>}
      </div>
    </div>
  );
}

function ExportButton({ job, listName, onStart, onClear }: {
  job: ExportJob | undefined;
  listName: string;
  onStart: (name: string) => void;
  onClear: (jobId: string) => void;
}) {
  if (job?.status === 'ready') {
    return (
      <div className="inline-flex items-center gap-1">
        <a
          href={`/api/export-list/download?id=${encodeURIComponent(job.id)}`}
          onClick={e => e.stopPropagation()}
          className="px-2 py-1 rounded-md text-[10px] font-bold bg-[#3ecf8e]/15 border border-[#3ecf8e]/40 text-[#3ecf8e] hover:bg-[#3ecf8e]/25 transition-colors flex items-center gap-1"
          title={`${job.rowCount.toLocaleString()} rows · ready`}
        >
          <Download className="w-3 h-3" /> Download
        </a>
        <button
          onClick={e => { e.stopPropagation(); onClear(job.id); }}
          className="p-1 rounded-md bg-[#1c1c1c] border border-[#2e2e2e] text-gray-500 hover:text-red-400 hover:border-red-500/40 transition-colors"
          title="Delete prepared CSV"
        >
          <Trash2 className="w-3 h-3" />
        </button>
      </div>
    );
  }
  if (job?.status === 'building') {
    const pct = job.totalRows > 0 ? Math.min(100, Math.round((job.rowCount / job.totalRows) * 100)) : 0;
    return (
      <div className="inline-flex items-center gap-1">
        <button
          disabled
          onClick={e => e.stopPropagation()}
          className="px-2 py-1 rounded-md text-[10px] font-bold bg-[#1c1c1c] border border-[#2e2e2e] text-gray-400 flex items-center gap-1 cursor-default"
          title={`Building CSV: ${job.rowCount.toLocaleString()} rows so far`}
        >
          <Loader2 className="w-3 h-3 animate-spin" /> Building… {pct}%
        </button>
        <button
          onClick={e => { e.stopPropagation(); onClear(job.id); }}
          className="p-1 rounded-md bg-[#1c1c1c] border border-[#2e2e2e] text-gray-500 hover:text-red-400 hover:border-red-500/40 transition-colors"
          title="Abandon this export (background writer will finish but be orphaned)"
        >
          <Trash2 className="w-3 h-3" />
        </button>
      </div>
    );
  }
  const failed = job?.status === 'failed';
  return (
    <div className="inline-flex items-center gap-1">
      <button
        onClick={e => { e.stopPropagation(); onStart(listName); }}
        className={`px-2 py-1 rounded-md text-[10px] font-bold flex items-center gap-1 transition-colors ${
          failed
            ? 'bg-red-500/10 border border-red-500/40 text-red-400 hover:bg-red-500/20'
            : 'bg-[#1c1c1c] border border-[#2e2e2e] text-gray-300 hover:border-gray-500 hover:text-white'
        }`}
        title={failed ? `Previous export failed: ${job?.error || 'unknown'} — click to retry` : 'Build a CSV on the server; download when ready'}
      >
        <Download className="w-3 h-3" /> {failed ? 'Retry export' : 'Export'}
      </button>
      {failed && (
        <button
          onClick={e => { e.stopPropagation(); onClear(job!.id); }}
          className="p-1 rounded-md bg-[#1c1c1c] border border-[#2e2e2e] text-gray-500 hover:text-red-400 hover:border-red-500/40 transition-colors"
          title="Clear failed export"
        >
          <Trash2 className="w-3 h-3" />
        </button>
      )}
    </div>
  );
}

function SidebarIconButton({ active, onClick, icon, label, href }: any) {
  // Render as <a href> so right-click / cmd+click can open the route in a new
  // tab. Left-clicks still go through the SPA navigate handler — we only let
  // the browser handle the link when the user is explicitly opening it in a
  // new tab/window (modifier key or non-primary button).
  const handleClick = (e: React.MouseEvent<HTMLAnchorElement>) => {
    if (e.defaultPrevented) return;
    if (e.button !== 0) return;
    if (e.metaKey || e.ctrlKey || e.shiftKey || e.altKey) return;
    e.preventDefault();
    onClick?.();
  };
  return (
    <a
      href={href || '#'}
      onClick={handleClick}
      className={`w-full flex items-center gap-4 p-2 rounded-md transition-all ${active ? 'bg-[#2e2e2e] text-[#3ecf8e]' : 'text-gray-400 hover:text-white hover:bg-[#2e2e2e]'}`}
    >
      <div className="min-w-[20px]">{icon}</div>
      <span className="text-[13px] font-semibold capitalize">{label}</span>
    </a>
  );
}

// BUCKETING TAB lives in BucketingTab.tsx — see that file for the full v2 UI
// (3-level chain, library, generic/DQ first-class, save-to-library).

function StatCard({ label, value, color, size = 'lg' }: any) {
  return (
    <div className="bg-[#1c1c1c] border border-[#2e2e2e] rounded-xl p-6 shadow-sm">
      <p className="text-[10px] font-bold text-gray-500 uppercase tracking-widest mb-1">{label}</p>
      <p className={`${size === 'sm' ? 'text-xl' : 'text-3xl'} font-bold ${color}`}>{value}</p>
    </div>
  );
}

interface DashboardStats {
  phase0: { total_imported: number; enriched: number; failed: number; pending: number };
  bucketing: { taxonomy_finalized: number; bucket_assigned: number; awaiting_bucketing: number; run_count: number; completed_run_count: number };
}

// Two-segment horizontal progress bar (done = green, secondary = amber)
// over a total — same visual language as EnrichmentProgress, scaled up
// for the dashboard's headline funnels.
function FunnelBar({ total, primary, secondary }: { total: number; primary: number; secondary?: number }) {
  if (total <= 0) return <div className="h-2 bg-[#1c1c1c] rounded-full" />;
  const primaryPct = Math.min(100, (primary / total) * 100);
  const secondaryPct = Math.min(100 - primaryPct, ((secondary || 0) / total) * 100);
  return (
    <div className="h-2 bg-[#1c1c1c] rounded-full overflow-hidden flex">
      <div className="h-full bg-[#3ecf8e] transition-all" style={{ width: `${primaryPct}%` }} />
      <div className="h-full bg-amber-500/70 transition-all" style={{ width: `${secondaryPct}%` }} />
    </div>
  );
}

// App-wide enrichment overview: Phase 0 (enrichment) + Phase 1a/1b
// (bucketing) funnels. Reads /api/dashboard/stats on load with a manual
// Refresh button (no polling) — see get_dashboard_stats() RPC.
function EnrichmentDashboard() {
  const [stats, setStats] = useState<DashboardStats | null>(null);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);
  const [lastRefreshed, setLastRefreshed] = useState<Date | null>(null);

  const fetchStats = useCallback(() => {
    setLoading(true);
    setError(null);
    fetch('/api/dashboard/stats')
      .then(res => res.ok ? res.json() : res.json().then(b => Promise.reject(new Error(b.error || `HTTP ${res.status}`))))
      .then((data: DashboardStats) => {
        setStats(data);
        setLastRefreshed(new Date());
      })
      .catch(err => setError(err.message || 'Failed to load dashboard stats'))
      .finally(() => setLoading(false));
  }, []);

  useEffect(() => { fetchStats(); }, [fetchStats]);

  const fmt = (n: number) => n.toLocaleString();
  const p0 = stats?.phase0;
  const bk = stats?.bucketing;
  const enrichedPct = p0 && p0.total_imported > 0 ? Math.round(((p0.enriched + p0.failed) / p0.total_imported) * 100) : 0;
  const assignedPct = bk && bk.taxonomy_finalized > 0 ? Math.round((bk.bucket_assigned / bk.taxonomy_finalized) * 100) : 0;
  const processed = (p0?.enriched || 0) + (p0?.failed || 0);                       // finished Phase 0 (enriched + failed)
  const awaitingEnrichment = p0?.pending || 0;                                     // imported but enrichment not yet done
  const awaitingBucketing = bk?.awaiting_bucketing || 0;                           // processed leads in lists not yet bucketed
  const totalBucketed = Math.max(bk?.taxonomy_finalized || 0, bk?.bucket_assigned || 0);
  const awaitingPct = p0 && p0.total_imported > 0 ? Math.round((awaitingEnrichment / p0.total_imported) * 100) : 0;

  return (
    <div className="flex-1 p-8 overflow-y-auto custom-scrollbar bg-[#1c1c1c]">
      <div className="max-w-4xl mx-auto">
        <div className="flex items-center justify-between mb-6">
          <div>
            <h2 className="text-2xl font-bold flex items-center gap-3 text-white">
              <LayoutDashboard className="w-6 h-6 text-[#3ecf8e]" />
              Enrichment Dashboard
            </h2>
            <p className="text-sm text-gray-500 mt-2">
              How many leads are in each phase, across the whole app.
              {lastRefreshed && (
                <span className="text-gray-600"> · updated {lastRefreshed.toLocaleTimeString()}</span>
              )}
            </p>
          </div>
          <button
            onClick={fetchStats}
            disabled={loading}
            className="flex items-center gap-2 px-4 py-2 bg-[#2e2e2e] hover:bg-[#3e3e3e] border border-[#3e3e3e] text-white rounded-lg font-bold text-xs transition-colors disabled:opacity-60"
          >
            <RefreshCw className={`w-3.5 h-3.5 ${loading ? 'animate-spin text-[#3ecf8e]' : ''}`} />
            Refresh
          </button>
        </div>

        {error && (
          <div className="mb-6 p-4 bg-rose-500/10 border border-rose-500/30 rounded-xl text-sm text-rose-300 flex items-center gap-2">
            <AlertCircle className="w-4 h-4 shrink-0" /> {error}
          </div>
        )}

        {loading && !stats ? (
          <div className="space-y-8">
            {[0, 1].map(i => (
              <div key={i} className="grid grid-cols-2 md:grid-cols-4 gap-4">
                {[0, 1, 2, 3].map(j => (
                  <div key={j} className="h-[104px] bg-[#1c1c1c] border border-[#2e2e2e] rounded-xl animate-pulse" />
                ))}
              </div>
            ))}
          </div>
        ) : (
          <div className="space-y-10">
            {/* Import — pre-enrichment backlog (before Phase 0) */}
            <section>
              <div className="flex items-center justify-between mb-3">
                <h3 className="text-xs font-bold text-gray-400 uppercase tracking-widest">Import · Pre-enrichment</h3>
                <span className="text-[11px] font-mono text-gray-500">{awaitingPct}% awaiting</span>
              </div>
              <div className="grid grid-cols-2 gap-4">
                <StatCard label="Awaiting enrichment" value={fmt(awaitingEnrichment)} color="text-amber-400" />
                <StatCard label="Total imported" value={fmt(p0?.total_imported || 0)} color="text-white" size="sm" />
              </div>
              <p className="text-[11px] text-gray-600 mt-2">
                Imported leads still waiting for enrichment to run. Cleared leads move on to Phase 0.
              </p>
            </section>

            {/* Phase 0 — Enrichment */}
            <section>
              <div className="flex items-center justify-between mb-3">
                <h3 className="text-xs font-bold text-gray-400 uppercase tracking-widest">Phase 0 · Enrichment</h3>
                <span className="text-[11px] font-mono text-gray-500">{enrichedPct}% processed</span>
              </div>
              <div className="grid grid-cols-2 md:grid-cols-4 gap-4 mb-3">
                <StatCard label="Awaiting bucketing" value={fmt(awaitingBucketing)} color="text-sky-400" />
                <StatCard label="Processed" value={fmt(processed)} color="text-white" size="sm" />
                <StatCard label="Enriched" value={fmt(p0?.enriched || 0)} color="text-[#3ecf8e]" size="sm" />
                <StatCard label="Failed" value={fmt(p0?.failed || 0)} color="text-amber-400" size="sm" />
              </div>
              <FunnelBar total={p0?.total_imported || 0} primary={p0?.enriched || 0} secondary={p0?.failed || 0} />
            </section>

            {/* Phase 1a/1b — Bucketing */}
            <section>
              <div className="flex items-center justify-between mb-3">
                <h3 className="text-xs font-bold text-gray-400 uppercase tracking-widest">Phase 1a / 1b · Bucketing</h3>
                <span className="text-[11px] font-mono text-gray-500">
                  {fmt(bk?.completed_run_count || 0)}/{fmt(bk?.run_count || 0)} runs completed
                </span>
              </div>
              <div className="grid grid-cols-2 md:grid-cols-3 gap-4 mb-3">
                <StatCard label="Total bucketed" value={fmt(totalBucketed)} color="text-white" />
                <StatCard label="Taxonomy finalized (1a)" value={fmt(bk?.taxonomy_finalized || 0)} color="text-sky-400" size="sm" />
                <StatCard label="Buckets assigned (1b)" value={fmt(bk?.bucket_assigned || 0)} color="text-[#3ecf8e]" size="sm" />
              </div>
              <FunnelBar total={bk?.taxonomy_finalized || 0} primary={bk?.bucket_assigned || 0} />
              <p className="text-[11px] text-gray-600 mt-2">
                {assignedPct}% of taxonomy-finalized contacts have a final bucket assignment. Counts are distinct contacts across all runs.
              </p>
            </section>
          </div>
        )}
      </div>
    </div>
  );
}

const FILTER_OP_LABELS: Record<string, string> = {
  equals: 'is', contains: 'contains', starts_with: 'starts with',
  greater_than: '>', less_than: '<', in: 'is', not_in: 'is not',
};

// Operators that make sense for a given filter column, gated by the
// column's data type. Stops the UI from offering e.g. "contains" on a
// numeric/date column (ilike on a non-text column errors or returns
// nothing) or lexicographic ">" on a uuid.
function operatorsForColumn(column: string, type: string): FilterOperator[] {
  if (column === 'status') return ['in'];
  if (column === 'lead_list_name') return ['in', 'not_in'];
  switch (type) {
    case 'confidence':
    case 'currency':
    case 'date':
      return ['equals', 'greater_than', 'less_than'];
    case 'uuid':
      return ['equals'];
    default: // text
      return ['equals', 'contains', 'starts_with'];
  }
}

// A fresh value suited to the column's value widget, applied when the
// column changes so a stale value from the previous widget can't leak
// into an incompatible operator (e.g. text "abc" landing on numeric ">",
// which Postgres rejects as invalid numeric input).
function defaultValueForColumn(column: string, type: string): any {
  if (column === 'status' || column === 'lead_list_name') return [];
  if (type === 'confidence') return '1';
  return '';
}

function DataTable({
  data,
  columns,
  selectedIds,
  isAllFilteredSelected,
  onSetIsAllFilteredSelected,
  onToggleRow,
  onToggleAll,
  onEnrichSelected,
  onExportCSV,
  isProcessing,
  currentPage,
  pageSize,
  totalCount,
  onPageChange,
  onPageSizeChange,
  activeFilters = [],
  onFiltersChange,
  searchQuery = '',
  onSearchQueryChange,
  leadListOptions = [],
  activeListFilter = null,
  activeListContactCount = 0,
  onListFilterChange,
  onOpenListModal,
  onEnrichActiveList,
  isLoadingContacts = false
}: any) {
  const [showPageSizeMenu, setShowPageSizeMenu] = useState(false);
  const [showFilterBuilder, setShowFilterBuilder] = useState(false);
  const totalPages = Math.ceil(totalCount / pageSize) || 1;
  const menuRef = useRef<HTMLDivElement>(null);
  const filterRef = useRef<HTMLDivElement>(null);

  // leadListOptions comes from props (fetched once at App level)

  useEffect(() => {
    function handleClickOutside(e: MouseEvent) {
      if (menuRef.current && !menuRef.current.contains(e.target as Node)) setShowPageSizeMenu(false);
      if (filterRef.current && !filterRef.current.contains(e.target as Node)) setShowFilterBuilder(false);
    }
    document.addEventListener("mousedown", handleClickOutside);
    return () => document.removeEventListener("mousedown", handleClickOutside);
  }, []);

  const addFilter = () => {
    const newFilter: FilterCondition = {
      id: Math.random().toString(36).substr(2, 9),
      column: 'email',
      operator: 'contains',
      value: ''
    };
    onFiltersChange([...activeFilters, newFilter]);
  };

  const removeFilter = (id: string) => onFiltersChange(activeFilters.filter((f: FilterCondition) => f.id !== id));

  const updateFilter = (id: string, updates: Partial<FilterCondition>) => {
    onFiltersChange(activeFilters.map((f: FilterCondition) => {
      if (f.id !== id) return f;
      const next = { ...f, ...updates };
      // When the column changes, reset to a valid operator/value for the
      // new column type so a stale value or an operator the new column
      // doesn't support can never carry over (e.g. text "abc" + ">"
      // landing on confidence, which Postgres rejects).
      if (updates.column !== undefined && updates.column !== f.column) {
        const type = columns.find((c: any) => c.key === next.column)?.type || 'text';
        const allowed = operatorsForColumn(next.column, type);
        if (!allowed.includes(next.operator)) next.operator = allowed[0];
        next.value = defaultValueForColumn(next.column, type);
      }
      return next;
    }));
  };

  const statusOptions = ['new', 'pending', 'processing', 'completed', 'failed'];
  const confidenceOptions = Array.from({ length: 11 }, (_, i) => i.toString());
  const allOnPageSelected = selectedIds.size === data.length && data.length > 0;
  const showSelectAllFilteredBanner = allOnPageSelected && totalCount > data.length && !isAllFilteredSelected;

  return (
    <div className="flex-1 flex flex-col overflow-hidden">
      <div className="h-12 border-b border-[#2e2e2e] px-4 flex items-center justify-between bg-[#1c1c1c] shrink-0 gap-4">
        <div className="flex items-center gap-4 flex-1">
          <div className="relative flex-1 max-w-sm">
            <Search className="absolute left-2.5 top-1/2 -translate-y-1/2 w-3.5 h-3.5 text-gray-500" />
            <input
              type="text"
              placeholder="Search contacts..."
              value={searchQuery}
              onChange={(e) => onSearchQueryChange(e.target.value)}
              onKeyDown={(e) => {
                if (e.key === 'Enter') {
                  // Explicitly set the debounced query now to trigger immediate search
                  onSearchQueryChange(searchQuery);
                }
              }}
              className="w-full bg-[#0e0e0e] border border-[#2e2e2e] rounded-lg py-1.5 pl-8 pr-3 text-[11px] text-gray-300 focus:border-[#3ecf8e] outline-none transition-all"
            />
          </div>

          <div className="flex items-center gap-2 overflow-x-auto no-scrollbar py-1">
            {activeFilters.map((f: FilterCondition) => (
              <div key={f.id} className="flex items-center gap-1.5 px-2 py-1 bg-[#2e2e2e] rounded-md text-[10px] text-gray-300 border border-[#3e3e3e]">
                <span className="font-bold text-[#3ecf8e]">{f.column}</span>
                <span className="opacity-50">{f.operator === 'not_in' ? 'not in' : f.operator === 'starts_with' ? 'starts with' : f.operator === 'greater_than' ? '>' : f.operator === 'less_than' ? '<' : f.operator}</span>
                <span className="font-medium text-white truncate max-w-[80px]">
                  {Array.isArray(f.value) ? f.value.join(', ') : f.value}
                </span>
                <button onClick={() => removeFilter(f.id)} className="hover:text-rose-400">
                  <X className="w-2.5 h-2.5" />
                </button>
              </div>
            ))}
          </div>

          <div className="relative" ref={filterRef}>
            <button
              onClick={() => {
                if (!showFilterBuilder && activeFilters.length === 0) {
                  addFilter(); // Auto-add a filter row when opening with no filters
                }
                setShowFilterBuilder(!showFilterBuilder);
              }}
              className={`text-[11px] font-medium px-2.5 py-1.5 flex items-center gap-1.5 border border-[#2e2e2e] rounded transition-colors ${activeFilters.length > 0 ? 'bg-[#3ecf8e22] border-[#3ecf8e44] text-[#3ecf8e]' : 'text-gray-300 hover:text-white hover:bg-[#2e2e2e]'}`}
            >
              <Filter className="w-3.5 h-3.5" />
              Filters {activeFilters.length > 0 && `(${activeFilters.length})`}
            </button>

            {showFilterBuilder && (
              <div className="absolute top-full mt-2 left-0 w-[480px] bg-[#1c1c1c] border border-[#2e2e2e] rounded-xl shadow-2xl z-50 p-5 ring-1 ring-black/50">
                <div className="flex items-center justify-between mb-4 pb-2 border-b border-[#2e2e2e]">
                  <div className="flex items-center gap-2">
                    <Filter className="w-3.5 h-3.5 text-[#3ecf8e]" />
                    <span className="text-[11px] font-bold text-gray-200 uppercase tracking-widest">Filter Conditions</span>
                  </div>
                  <button onClick={() => onFiltersChange([])} className="text-[10px] text-rose-400 hover:text-rose-300 font-bold uppercase transition-colors">Clear all</button>
                </div>

                <div className="space-y-3 max-h-[400px] overflow-auto custom-scrollbar mb-4 pr-1">
                  {activeFilters.length === 0 ? (
                    <div className="text-center py-8 opacity-40">
                      <Filter className="w-8 h-8 mx-auto mb-2 text-gray-400" />
                      <p className="text-[11px] text-gray-400">No active filters. Add a condition to start filtering.</p>
                    </div>
                  ) : (
                    activeFilters.map((filter: FilterCondition) => {
                      const colType = columns.find((c: any) => c.key === filter.column)?.type || 'text';
                      const allowedOps = operatorsForColumn(filter.column, colType);
                      return (
                      <div key={filter.id} className="flex flex-col gap-3 p-3 bg-[#0e0e0e] border border-[#2e2e2e] rounded-xl relative group hover:border-[#3ecf8e44] transition-all">
                        <button onClick={() => removeFilter(filter.id)} className="absolute top-2 right-2 p-1.5 text-gray-500 hover:text-rose-400 transition-colors">
                          <X className="w-3.5 h-3.5" />
                        </button>

                        <div className="flex items-center gap-3">
                          <div className="flex-1">
                            <label className="text-[9px] font-bold text-gray-500 uppercase mb-1 block">Column</label>
                            <select
                              value={filter.column}
                              onChange={(e) => updateFilter(filter.id, { column: e.target.value })}
                              className="w-full bg-[#1c1c1c] border border-[#2e2e2e] text-[11px] rounded-lg px-2.5 py-1.5 text-gray-200 outline-none focus:border-[#3ecf8e] transition-all"
                            >
                              {columns.map((c: any) => (
                                <option key={c.key} value={c.key}>{c.label}</option>
                              ))}
                            </select>
                          </div>

                          <div className="w-32">
                            <label className="text-[9px] font-bold text-gray-500 uppercase mb-1 block">Operator</label>
                            <select
                              value={filter.operator}
                              onChange={(e) => updateFilter(filter.id, { operator: e.target.value as FilterOperator })}
                              className="w-full bg-[#1c1c1c] border border-[#2e2e2e] text-[11px] rounded-lg px-2.5 py-1.5 text-gray-200 outline-none focus:border-[#3ecf8e] disabled:opacity-50 transition-all"
                              disabled={allowedOps.length <= 1}
                            >
                              {allowedOps.map(op => (
                                <option key={op} value={op}>{FILTER_OP_LABELS[op]}</option>
                              ))}
                            </select>
                          </div>
                        </div>

                        <div>
                          <label className="text-[9px] font-bold text-gray-500 uppercase mb-1 block">Value</label>
                          {filter.column === 'status' ? (
                            <div className="grid grid-cols-3 gap-2">
                              {statusOptions.map(opt => {
                                const isChecked = Array.isArray(filter.value) && filter.value.includes(opt);
                                return (
                                  <button
                                    key={opt}
                                    onClick={() => {
                                      const current = Array.isArray(filter.value) ? filter.value : [];
                                      const next = isChecked ? current.filter(s => s !== opt) : [...current, opt];
                                      updateFilter(filter.id, { value: next });
                                    }}
                                    className={`px-2 py-1.5 rounded-lg text-[10px] font-bold uppercase transition-all border text-center ${isChecked ? 'bg-[#3ecf8e22] border-[#3ecf8e] text-[#3ecf8e]' : 'bg-[#1c1c1c] border-[#2e2e2e] text-gray-500 hover:border-gray-600'}`}
                                  >
                                    {opt}
                                  </button>
                                );
                              })}
                            </div>
                          ) : filter.column === 'lead_list_name' ? (
                            <div className="flex flex-col gap-2 max-h-[200px] overflow-y-auto custom-scrollbar">
                              {leadListOptions.length === 0 ? (
                                <p className="text-[10px] text-gray-600 text-center py-2">No lead lists found</p>
                              ) : leadListOptions.map(opt => {
                                const isChecked = Array.isArray(filter.value) && filter.value.includes(opt);
                                return (
                                  <button
                                    key={opt}
                                    onClick={() => {
                                      const current = Array.isArray(filter.value) ? filter.value : [];
                                      const next = isChecked ? current.filter((s: string) => s !== opt) : [...current, opt];
                                      updateFilter(filter.id, { value: next });
                                    }}
                                    className={`w-full text-left px-3 py-2 rounded-lg text-[11px] font-bold transition-all border ${isChecked ? 'bg-[#3ecf8e22] border-[#3ecf8e] text-[#3ecf8e]' : 'bg-[#1c1c1c] border-[#2e2e2e] text-gray-500 hover:border-gray-600'}`}
                                  >
                                    {opt}
                                  </button>
                                );
                              })}
                            </div>
                          ) : filter.column === 'confidence' ? (
                            <select
                              value={filter.value}
                              onChange={(e) => updateFilter(filter.id, { value: e.target.value })}
                              className="w-full bg-[#1c1c1c] border border-[#2e2e2e] text-[11px] rounded-lg px-2.5 py-1.5 text-gray-200 outline-none focus:border-[#3ecf8e] transition-all"
                            >
                              {confidenceOptions.map(opt => (
                                <option key={opt} value={opt}>{opt}</option>
                              ))}
                            </select>
                          ) : colType === 'date' ? (
                            <input
                              type="date"
                              value={filter.value}
                              onChange={(e) => updateFilter(filter.id, { value: e.target.value })}
                              className="w-full bg-[#1c1c1c] border border-[#2e2e2e] text-[11px] rounded-lg px-2.5 py-1.5 text-gray-200 focus:border-[#3ecf8e] outline-none transition-all"
                            />
                          ) : colType === 'currency' ? (
                            <input
                              type="number"
                              step="any"
                              placeholder="0.00"
                              value={filter.value}
                              onChange={(e) => updateFilter(filter.id, { value: e.target.value })}
                              className="w-full bg-[#1c1c1c] border border-[#2e2e2e] text-[11px] rounded-lg px-2.5 py-1.5 text-gray-200 focus:border-[#3ecf8e] outline-none transition-all placeholder:text-gray-600"
                            />
                          ) : (
                            <input
                              type="text"
                              placeholder="Type value..."
                              value={filter.value}
                              onChange={(e) => updateFilter(filter.id, { value: e.target.value })}
                              className="w-full bg-[#1c1c1c] border border-[#2e2e2e] text-[11px] rounded-lg px-2.5 py-1.5 text-gray-200 focus:border-[#3ecf8e] outline-none transition-all placeholder:text-gray-600"
                            />
                          )}
                        </div>
                      </div>
                      );
                    })
                  )}
                </div>

                <button
                  onClick={addFilter}
                  className="w-full flex items-center justify-center gap-2 py-2.5 border border-dashed border-[#2e2e2e] rounded-xl text-[11px] font-bold text-gray-400 hover:text-[#3ecf8e] hover:border-[#3ecf8e] hover:bg-[#3ecf8e]/5 transition-all"
                >
                  <Plus className="w-3.5 h-3.5" /> Add New Condition
                </button>
              </div>
            )}
          </div>

          <button onClick={onExportCSV} className="text-[11px] font-medium text-gray-300 hover:text-white px-2.5 py-1.5 flex items-center gap-1.5 border border-[#2e2e2e] rounded hover:bg-[#2e2e2e] transition-colors"><Download className="w-3.5 h-3.5" /> Export CSV</button>
          <div className="h-4 w-px bg-[#2e2e2e] mx-1"></div>
          {(selectedIds.size > 0 || isAllFilteredSelected) && (
            <button onClick={onEnrichSelected} disabled={isProcessing} className={`text-white text-[11px] font-bold px-3 py-1.5 rounded flex items-center gap-1.5 transition-colors ${isProcessing ? 'bg-gray-700 opacity-50' : 'bg-[#3ecf8e] text-black hover:bg-[#2fb37a]'}`}>
              <Zap className="w-3.5 h-3.5" /> {isProcessing ? 'Pipeline Running...' : `Enrich ${isAllFilteredSelected ? totalCount.toLocaleString() : selectedIds.size}`}
            </button>
          )}
        </div>
        <div className="flex items-center gap-2 text-gray-500"><Settings2 className="w-3.5 h-3.5 hover:text-white cursor-pointer" /><Maximize2 className="w-3.5 h-3.5 hover:text-white cursor-pointer" /><MoreHorizontal className="w-4 h-4 hover:text-white cursor-pointer" /></div>
      </div>

      {/* Select list button + active list chip */}
      <div className="px-4 py-2 border-b border-[#2e2e2e] flex items-center gap-2 bg-[#1c1c1c] shrink-0">
        <button
          onClick={() => onOpenListModal && onOpenListModal()}
          className="flex items-center gap-1.5 px-3 py-1 rounded-md text-[11px] font-bold bg-[#0e0e0e] border border-[#2e2e2e] text-gray-300 hover:border-[#3ecf8e] hover:text-[#3ecf8e] transition-colors"
        >
          <List className="w-3.5 h-3.5" /> Select list
        </button>
        {activeListFilter ? (
          <>
            <div className="flex items-center gap-1.5 px-2 py-1 rounded-md text-[11px] font-bold bg-[#3ecf8e]/10 text-[#3ecf8e] border border-[#3ecf8e]/30">
              <span className="opacity-60 font-medium">Currently:</span>
              <span className="truncate max-w-[220px]">{activeListFilter}</span>
              <button onClick={() => onListFilterChange(null)} className="hover:text-white" title="Clear list filter">
                <X className="w-3 h-3" />
              </button>
            </div>
            <button
              onClick={() => onEnrichActiveList && onEnrichActiveList()}
              disabled={isProcessing}
              className={`flex items-center gap-1.5 px-3 py-1 rounded-md text-[11px] font-bold transition-colors ${isProcessing ? 'bg-gray-700 text-gray-400 opacity-50 cursor-not-allowed' : 'bg-[#3ecf8e] text-black hover:bg-[#2fb37a]'}`}
              title={`Enrich all contacts in ${activeListFilter}`}
            >
              <Zap className="w-3.5 h-3.5" />
              {isProcessing ? 'Pipeline Running...' : `Enrich all ${activeListContactCount ? activeListContactCount.toLocaleString() : ''} in this list`}
            </button>
          </>
        ) : (
          <span className="text-[11px] text-gray-600 font-medium">All lists</span>
        )}
      </div>

      <div className="flex-1 overflow-auto custom-scrollbar relative">
        {/* Loading indicator — indeterminate sliding bar */}
        {isLoadingContacts && (
          <>
            <style>{`
              @keyframes loading-slide {
                0% { transform: translateX(-100%); }
                100% { transform: translateX(250%); }
              }
            `}</style>
            <div className="absolute top-0 left-0 right-0 z-30 h-[3px] bg-[#2e2e2e] overflow-hidden">
              <div
                className="h-full w-[40%] bg-[#3ecf8e] rounded-full shadow-[0_0_12px_rgba(62,207,142,0.6)]"
                style={{ animation: 'loading-slide 1s ease-in-out infinite' }}
              />
            </div>
          </>
        )}
        <table className="w-full border-collapse table-fixed text-[#ededed]">
          <thead className="sticky top-0 z-20 bg-[#1c1c1c] shadow-[0_1px_0_rgba(46,46,46,1)]">
            <tr>
              <th className="w-12 p-3 text-center border-r border-[#2e2e2e] sticky left-0 bg-[#1c1c1c] z-30"><input type="checkbox" onChange={onToggleAll} checked={allOnPageSelected} className="rounded-sm bg-[#0e0e0e] text-[#3ecf8e] focus:ring-0 border-[#2e2e2e]" /></th>
              {columns.map((c: any) => (<th key={c.key} className="p-3 text-left border-r border-[#2e2e2e] uppercase text-[10px] font-bold text-gray-500 tracking-wider" style={{ width: c.defaultWidth }}>{c.label}</th>))}
            </tr>
          </thead>
          <tbody className="divide-y divide-[#2e2e2e]">
            {(showSelectAllFilteredBanner || isAllFilteredSelected) && (
              <tr className="bg-[#3ecf8e]/5 border-b border-[#3ecf8e]/20 sticky top-[37px] z-10 shadow-sm">
                <td colSpan={columns.length + 1} className="p-2 text-center text-[10px] font-medium text-gray-300">
                  {isAllFilteredSelected ? (
                    <span>All matching records selected. <button onClick={() => { onSetIsAllFilteredSelected(false); onToggleAll(); }} className="ml-2 text-[#3ecf8e] hover:underline font-bold">Clear selection</button></span>
                  ) : (
                    <span>All {data.length} records on this page selected. <button onClick={() => onSetIsAllFilteredSelected(true)} className="ml-2 text-[#3ecf8e] hover:underline font-bold underline-offset-2">Select all {totalCount.toLocaleString()} matching records?</button></span>
                  )}
                </td>
              </tr>
            )}
            {data.length === 0 ? (<tr><td colSpan={columns.length + 1} className="p-20 text-center text-gray-600 text-sm font-medium">No records matching filters</td></tr>) : data.map((r: any) => (
              <tr key={r.contact_id} className={`text-[11px] transition-colors ${selectedIds.has(r.contact_id) || isAllFilteredSelected ? 'bg-[#1c2e26]' : 'hover:bg-[#242424]'}`}>
                <td className="p-3 text-center border-r border-[#2e2e2e] sticky left-0 bg-[#1c1c1c] z-10"><input type="checkbox" checked={selectedIds.has(r.contact_id) || isAllFilteredSelected} onChange={() => onToggleRow(r.contact_id)} className="rounded-sm bg-[#0e0e0e] text-[#3ecf8e] focus:ring-0 border-[#2e2e2e]" /></td>
                {columns.map((c: any) => (<td key={c.key} className="p-3 truncate border-r border-[#2e2e2e] font-medium text-gray-300"><CellRenderer type={c.type} columnKey={c.key} value={r[c.key]} row={r} /></td>))}
              </tr>
            ))}
          </tbody>
        </table>
      </div>

      <div className="h-10 border-t border-[#2e2e2e] px-4 flex items-center justify-between bg-[#1c1c1c] shrink-0 text-[10px]">
        <div className="flex items-center gap-2">
          <button disabled={currentPage <= 1} onClick={() => onPageChange(currentPage - 1)} className="p-1 text-gray-400 hover:text-white disabled:opacity-20"><ChevronLeft className="w-4 h-4" /></button>
          <div className="flex items-center gap-1.5 text-gray-400">
            <span>Page</span>
            <input
              type="number"
              min={1}
              max={totalPages}
              value={currentPage}
              onChange={(e) => {
                const val = parseInt(e.target.value);
                if (!isNaN(val) && val >= 1 && val <= totalPages) {
                  onPageChange(val);
                }
              }}
              className="w-10 bg-[#0e0e0e] border border-[#2e2e2e] rounded px-1.5 py-0.5 text-white font-bold text-center focus:border-[#3ecf8e] outline-none [appearance:textfield] [&::-webkit-outer-spin-button]:appearance-none [&::-webkit-inner-spin-button]:appearance-none"
            />
            <span>of {totalPages}</span>
          </div>
          <button disabled={currentPage >= totalPages} onClick={() => onPageChange(currentPage + 1)} className="p-1 text-gray-400 hover:text-white disabled:opacity-20"><ChevronRight className="w-4 h-4" /></button>
        </div>
        <div className="flex items-center gap-4 text-gray-500 relative" ref={menuRef}>
          <button onClick={() => setShowPageSizeMenu(!showPageSizeMenu)} className="px-2 py-0.5 border border-[#2e2e2e] rounded bg-[#0e0e0e] text-white font-bold">{pageSize} rows</button>
          {showPageSizeMenu && (
            <div className="absolute bottom-full mb-1 right-0 w-24 bg-[#1c1c1c] border border-[#2e2e2e] rounded py-1 shadow-2xl">
              {[25, 50, 100, 500, 1000].map(s => (<button key={s} onClick={() => { onPageSizeChange(s); onPageChange(1); setShowPageSizeMenu(false); }} className={`w-full text-left px-3 py-1 hover:bg-[#2e2e2e] ${pageSize === s ? 'text-[#3ecf8e]' : ''}`}>{s}</button>))}
            </div>
          )}
          <span><span className="text-white font-bold">{totalCount.toLocaleString()}</span> records</span>
        </div>
      </div>
    </div>
  );
}

function CellRenderer({ type, columnKey, value, row }: any) {
  if (value === null || value === undefined) return <span className="text-gray-700 italic">NULL</span>;

  if (columnKey === 'company_website') {
    const url = String(value).startsWith('http') ? String(value) : `https://${value}`;
    return (
      <a href={url} target="_blank" rel="noopener noreferrer" className="flex items-center gap-1.5 text-[#3ecf8e] hover:underline truncate group">
        <span className="truncate">{String(value)}</span>
        <ExternalLink className="w-2.5 h-2.5 opacity-0 group-hover:opacity-100 transition-opacity" />
      </a>
    );
  }

  switch (type) {
    case 'status': return <StatusBadge status={value} stage={row?.processing_stage} errorMessage={row?.error_message} />;
    case 'confidence': return (
      <div className="flex items-center gap-2">
        <div className="w-8 bg-[#2e2e2e] h-1 rounded-full overflow-hidden"><div className="bg-[#3ecf8e] h-full" style={{ width: `${(value || 0) * 10}%` }} /></div>
        <span className="text-[10px] text-gray-500">{value}</span>
      </div>
    );
    case 'currency': return <span className="text-gray-400 tabular-nums">${parseFloat(value).toFixed(6)}</span>;
    case 'date': return <span className="text-gray-500">{new Date(value).toLocaleDateString()}</span>;
    case 'uuid': return <span className="text-gray-600 font-mono text-[9px]">{String(value).slice(0, 8)}...</span>;
    default: return <span className="truncate block" title={String(value)}>{String(value)}</span>;
  }
}

function StatusBadge({ status, stage, errorMessage }: { status: string, stage?: string, errorMessage?: string }) {
  const currentStatus = status || 'new';
  if (currentStatus === 'processing') {
    return (
      <div className="flex items-center gap-2 px-1.5 py-0.5 rounded border border-indigo-500/20 bg-indigo-500/10 text-indigo-400">
        <RefreshCw className="w-2.5 h-2.5 animate-spin" />
        <span className="text-[8px] font-bold uppercase tracking-wider">{stage || 'Working...'}</span>
      </div>
    );
  }
  const styles: any = {
    completed: 'text-[#3ecf8e] border-[#3ecf8e]/20 bg-[#3ecf8e]/10',
    failed: 'text-rose-400 border-rose-400/20 bg-rose-400/10',
    new: 'text-gray-400 border-gray-400/20 bg-gray-400/5',
    pending: 'text-amber-400 border-amber-400/20 bg-amber-400/10'
  };
  return <span className={`px-1.5 py-0.5 rounded border text-[8px] font-bold uppercase tracking-wider ${styles[currentStatus] || ''}`} title={errorMessage}>{currentStatus}</span>;
}

function PipelineMonitor({
  stats,
  logs,
  resumePendingQueue,
  stopEnrichment,
  resetPipeline,
  isStopping,
  setLogs,
  logContainerRef,
  activeLogFilter,
  setActiveLogFilter,
  isLiveTail,
  setIsLiveTail,
  hasNewLogs,
  setHasNewLogs,
  isLogDropdownOpen,
  setIsLogDropdownOpen,
  handleLogScroll
}: any) {
  return (
    <div className="flex-1 p-6 overflow-hidden bg-[#1c1c1c] flex flex-col h-full min-h-0">
      <div className="max-w-5xl mx-auto w-full flex-1 flex flex-col space-y-6 min-h-0 h-full">
        <div className="flex items-center justify-between">
          <div>
            <h2 className="text-xl font-bold flex items-center gap-3">
              <Zap className={stats.isProcessing ? 'text-[#3ecf8e] animate-pulse' : 'text-gray-500'} />
              Background Pipeline Monitor
            </h2>
            <p className="text-[10px] text-gray-500 mt-1 uppercase tracking-widest font-bold">Asynchronous Processing Execution</p>
          </div>
          <div className="flex items-center gap-3">
            {!stats.isProcessing && (
              <button onClick={resumePendingQueue} className="flex items-center gap-2 px-4 py-2 bg-[#3ecf8e] hover:bg-[#2fb37a] text-black rounded-lg font-bold text-xs shadow-lg transition-all">
                <Play className="w-3.5 h-3.5 fill-current" />
                Resume Queue
              </button>
            )}
            {stats.isProcessing && (
              <button onClick={stopEnrichment} disabled={isStopping} className={`flex items-center gap-2 px-4 py-2 rounded-lg font-bold text-xs transition-all ${isStopping ? 'bg-rose-900/50 text-rose-300' : 'bg-rose-500 hover:bg-rose-600 text-white shadow-lg'}`}>
                {isStopping ? <Loader2 className="w-3.5 h-3.5 animate-spin" /> : <Square className="w-3.5 h-3.5" />}
                {isStopping ? 'Stopping...' : 'Stop Local Worker'}
              </button>
            )}

            {/* Log Filter Dropdown */}
            <div className="relative">
              <button onClick={() => setIsLogDropdownOpen(!isLogDropdownOpen)} className="flex items-center gap-2 px-3 py-2 text-gray-300 hover:text-white bg-[#222] hover:bg-[#2e2e2e] rounded-lg text-xs border border-[#333] transition-colors relative">
                {activeLogFilter === 'live' ? <Activity className="w-3.5 h-3.5 text-[#3ecf8e]" /> : <Clock className="w-3.5 h-3.5 text-indigo-400" />}
                {activeLogFilter === 'live' ? 'Live Tail' : activeLogFilter === '1h' ? 'Last hour' : activeLogFilter === '4h' ? 'Last 4 hours' : activeLogFilter === '24h' ? 'Last 24 hours' : activeLogFilter === '2d' ? 'Last 2 days' : activeLogFilter === '7d' ? 'Last 7 days' : activeLogFilter === '14d' ? 'Last 14 days' : 'Last 30 days'}
                <ChevronDown className={`w-3.5 h-3.5 opacity-50 transition-transform ${isLogDropdownOpen ? 'rotate-180' : ''}`} />
              </button>

              {isLogDropdownOpen && (
                <div className="absolute right-0 top-full mt-2 w-48 bg-[#1e1e1e] border border-[#333] rounded-xl shadow-2xl py-1 z-50 overflow-hidden">
                  {[
                    { id: 'live', label: 'Live Tail', icon: Activity },
                    { id: '1h', label: 'Last hour', icon: Clock },
                    { id: '4h', label: 'Last 4 hours', icon: Clock },
                    { id: '24h', label: 'Last 24 hours', icon: Clock },
                    { id: '2d', label: 'Last 2 days', icon: Clock },
                    { id: '7d', label: 'Last 7 days', icon: Clock },
                    { id: '14d', label: 'Last 14 days', icon: Clock },
                    { id: '30d', label: 'Last 30 days', icon: Clock }
                  ].map(opt => (
                    <button
                      key={opt.id}
                      onClick={() => { setActiveLogFilter(opt.id); setIsLogDropdownOpen(false); }}
                      className={`w-full text-left px-4 py-2 text-xs flex items-center gap-3 transition-colors ${activeLogFilter === opt.id ? 'bg-indigo-500/10 text-indigo-300 font-bold' : 'text-gray-400 hover:bg-[#2e2e2e] hover:text-white'}`}
                    >
                      <opt.icon className={`w-3.5 h-3.5 ${activeLogFilter === opt.id ? 'text-indigo-400' : 'opacity-40'}`} />
                      {opt.label}
                    </button>
                  ))}
                </div>
              )}
            </div>

            <button onClick={resetPipeline} className="flex items-center gap-2 px-3 py-2 text-rose-300 hover:text-white bg-rose-950/30 hover:bg-rose-500 rounded-lg text-xs font-bold border border-rose-500/30 hover:border-rose-500 transition-colors" title="Stop worker and delete all queued/processing items">
              <Trash2 className="w-3.5 h-3.5" /> Reset Pipeline
            </button>

            <button onClick={() => setLogs([])} className="flex items-center gap-2 px-3 py-2 text-gray-400 hover:text-white hover:bg-[#2e2e2e] rounded-lg text-xs border border-[#2e2e2e] transition-colors">
              <Trash2 className="w-3.5 h-3.5" /> Clear Logs
            </button>
          </div>
        </div>
        <div className="grid grid-cols-3 gap-6">
          <StatCard label="Completed" value={stats.completed} color="text-[#3ecf8e]" />
          <StatCard label="Failures" value={stats.failed} color="text-rose-500" />
          {stats.queueingPhase ? (
            <div className="bg-[#161616] rounded-xl border border-[#2e2e2e] p-4 shadow-lg ring-1 ring-white/5">
              <div className="text-[10px] font-bold uppercase tracking-wider text-amber-400/60 mb-1">Queueing...</div>
              <div className="text-2xl font-black text-amber-400 tabular-nums">
                {(stats.queued || 0).toLocaleString()} <span className="text-sm font-normal text-gray-500">/ {stats.total.toLocaleString()}</span>
              </div>
              <div className="mt-2 h-1 bg-[#2e2e2e] rounded-full overflow-hidden">
                <div className="h-full bg-amber-400 rounded-full transition-all duration-500" style={{ width: `${stats.total > 0 ? ((stats.queued || 0) / stats.total * 100) : 0}%` }} />
              </div>
            </div>
          ) : (
            <StatCard label="In Queue" value={stats.inQueue ?? 0} color="text-indigo-400" />
          )}
        </div>
        <div className="relative flex-1 min-h-0 mb-6 group text-xs text-mono">
          <div
            ref={logContainerRef}
            onScroll={handleLogScroll}
            className="absolute inset-0 bg-[#0e0e0e] rounded-xl border border-[#2e2e2e] p-0 font-mono text-[11px] overflow-y-auto custom-scrollbar shadow-inner ring-1 ring-white/5"
          >
            {logs.length === 0 ? (
              <div className="h-full flex flex-col items-center justify-center opacity-30 text-center text-gray-500 py-20">
                <DatabaseZap className="w-12 h-12 mb-4 animate-pulse" />
                <p className="text-sm font-bold">Pipeline Idle</p>
                <p className="mt-2 text-[10px] uppercase tracking-wider">Queue records to begin processing</p>
              </div>
            ) : (
              <div className="flex flex-col-reverse min-h-full">
                {logs.map((l: any, i: number) => {
                  const date = new Date(l.timestamp);
                  const timeStr = date.toLocaleTimeString('en-US', { hour12: false, hour: '2-digit', minute: '2-digit', second: '2-digit' });
                  const isError = l.level === 'error';
                  const isWarn = l.level === 'warn';
                  const isPhase = l.level === 'phase';

                  return (
                    <div key={l.id || i} className={`group flex items-start gap-4 px-4 py-1 border-b border-white/5 hover:bg-white/[0.02] transition-colors
                            ${isError ? 'bg-rose-500/10 border-rose-500/20 text-rose-300' : ''}
                            ${isWarn ? 'text-amber-300' : ''}
                            ${isPhase ? 'bg-indigo-500/5 text-indigo-300 font-bold' : 'text-gray-400'}
                          `}>
                      <span className="opacity-30 shrink-0 select-none w-16">{timeStr}</span>
                      <span className="opacity-20 shrink-0 select-none w-12 text-[10px] font-bold">[{l.instance_id}]</span>
                      <span className={`shrink-0 w-20 flex items-center gap-1.5 font-bold uppercase text-[9px] tracking-wider
                              ${l.module === 'Scraper' ? 'text-blue-400' : ''}
                              ${l.module === 'OpenAI' ? 'text-[#3ecf8e]' : ''}
                              ${l.module === 'Sync' ? 'text-purple-400' : ''}
                              ${l.module === 'Pipeline' ? 'text-indigo-400' : ''}
                            `}>
                        {l.module === 'Scraper' && <Zap className="w-2.5 h-2.5" />}
                        {l.module === 'OpenAI' && <Cpu className="w-2.5 h-2.5" />}
                        {l.module === 'Sync' && <Database className="w-2.5 h-2.5" />}
                        {l.module === 'Pipeline' && <Activity className="w-2.5 h-2.5" />}
                        {l.module}
                      </span>
                      <span className="flex-1 break-words leading-relaxed py-0.5">
                        {l.message}
                      </span>
                    </div>
                  );
                })}
              </div>
            )}
          </div>

          {/* Floating Action Button for New Logs */}
          <div className={`absolute bottom-6 left-1/2 -translate-x-1/2 transition-all duration-300 z-20 ${hasNewLogs && !isLiveTail && activeLogFilter === 'live' ? 'opacity-100 translate-y-0 scale-100' : 'opacity-0 translate-y-4 scale-95 pointer-events-none'}`}>
            <button onClick={() => { setIsLiveTail(true); setHasNewLogs(false); if (logContainerRef.current) logContainerRef.current.scrollTop = logContainerRef.current.scrollHeight; }} className="bg-[#111] border border-gray-600 hover:border-gray-400 text-gray-200 hover:text-white rounded-md px-4 py-2 shadow-2xl text-xs font-semibold flex items-center gap-2.5 transition-all">
              <Activity className="w-3.5 h-3.5 text-[#3ecf8e] animate-pulse" />
              New logs in Live Tail
              <div className="w-px h-3 bg-gray-600 mx-1"></div>
              <X className="w-3.5 h-3.5 text-gray-400 hover:text-white" onClick={(e) => { e.stopPropagation(); setHasNewLogs(false); }} />
            </button>
          </div>

        </div>
      </div>
    </div>
  );
}

function MiniCalendar({ label, value, onChange }: { label: string; value: string; onChange: (v: string) => void }) {
  const parsed = value ? new Date(value + 'T00:00:00') : null;
  const [viewYear, setViewYear] = useState(parsed ? parsed.getFullYear() : new Date().getFullYear());
  const [viewMonth, setViewMonth] = useState(parsed ? parsed.getMonth() : new Date().getMonth());

  const MONTHS = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec'];
  const DAYS = ['Su', 'Mo', 'Tu', 'We', 'Th', 'Fr', 'Sa'];

  const daysInMonth = new Date(viewYear, viewMonth + 1, 0).getDate();
  const firstDayOfWeek = new Date(viewYear, viewMonth, 1).getDay();
  const today = new Date();
  const todayStr = `${today.getFullYear()}-${String(today.getMonth() + 1).padStart(2, '0')}-${String(today.getDate()).padStart(2, '0')}`;

  const prevMonth = () => {
    if (viewMonth === 0) { setViewMonth(11); setViewYear(y => y - 1); }
    else setViewMonth(m => m - 1);
  };
  const nextMonth = () => {
    if (viewMonth === 11) { setViewMonth(0); setViewYear(y => y + 1); }
    else setViewMonth(m => m + 1);
  };

  const selectDay = (day: number) => {
    const dateStr = `${viewYear}-${String(viewMonth + 1).padStart(2, '0')}-${String(day).padStart(2, '0')}`;
    onChange(dateStr);
  };

  return (
    <div className="flex-1 bg-[#1c1c1c] border border-[#2e2e2e] rounded-xl p-3">
      <p className="text-[10px] font-bold text-gray-500 uppercase tracking-widest mb-3">{label}</p>
      {/* Month/Year Navigation */}
      <div className="flex items-center justify-between mb-3">
        <button onClick={() => setViewYear(y => y - 1)} className="text-gray-500 hover:text-white text-xs font-bold px-1">{'‹‹'}</button>
        <button onClick={prevMonth} className="text-gray-400 hover:text-white p-0.5"><ChevronLeft className="w-3.5 h-3.5" /></button>
        <span className="text-sm font-bold text-white">{MONTHS[viewMonth]} {viewYear}</span>
        <button onClick={nextMonth} className="text-gray-400 hover:text-white p-0.5"><ChevronRight className="w-3.5 h-3.5" /></button>
        <button onClick={() => setViewYear(y => y + 1)} className="text-gray-500 hover:text-white text-xs font-bold px-1">{'››'}</button>
      </div>
      {/* Day Headers */}
      <div className="grid grid-cols-7 gap-0.5 mb-1">
        {DAYS.map(d => <div key={d} className="text-center text-[9px] font-bold text-gray-600 py-0.5">{d}</div>)}
      </div>
      {/* Day Grid */}
      <div className="grid grid-cols-7 gap-0.5">
        {Array.from({ length: firstDayOfWeek }).map((_, i) => <div key={`e${i}`} />)}
        {Array.from({ length: daysInMonth }).map((_, i) => {
          const day = i + 1;
          const dateStr = `${viewYear}-${String(viewMonth + 1).padStart(2, '0')}-${String(day).padStart(2, '0')}`;
          const isSelected = dateStr === value;
          const isToday = dateStr === todayStr;
          return (
            <button
              key={day}
              onClick={() => selectDay(day)}
              className={`text-xs h-7 w-full rounded-md font-medium transition-all
                ${isSelected ? 'bg-[#3ecf8e] text-black font-bold shadow-[0_0_8px_rgba(62,207,142,0.4)]' :
                  isToday ? 'bg-[#2e2e2e] text-[#3ecf8e] font-bold ring-1 ring-[#3ecf8e]/30' :
                    'text-gray-300 hover:bg-[#2e2e2e] hover:text-white'}`}
            >
              {day}
            </button>
          );
        })}
      </div>
    </div>
  );
}

type ProxyStat = { source: string; count: number };
type ReuseStat = { source: string; label: string; count: number };
type ErrorStat = { source: string; label: string; count: number };
type StatsResponse = {
  byProxy: ProxyStat[];
  byReuse: ReuseStat[];
  byError: ErrorStat[];
  unknown: number;
  total: number;
};

function ProxyStatsDashboard() {
  const [stats, setStats] = useState<StatsResponse>({ byProxy: [], byReuse: [], byError: [], unknown: 0, total: 0 });
  const [loading, setLoading] = useState(true);
  const [dateRange, setDateRange] = useState<string>('all');
  const [customStart, setCustomStart] = useState('');
  const [customEnd, setCustomEnd] = useState('');

  const DATE_PRESETS: { label: string; value: string }[] = [
    { label: 'Last 1 Hour', value: '1h' },
    { label: 'Last 4 Hours', value: '4h' },
    { label: 'Today', value: 'today' },
    { label: '1 Week', value: '1w' },
    { label: '1 Month', value: '1m' },
    { label: 'All Time', value: 'all' },
    { label: 'Custom', value: 'custom' },
  ];

  const getDateBounds = useCallback((): { startDate?: string; endDate?: string } => {
    const now = new Date();
    switch (dateRange) {
      case '1h': return { startDate: new Date(now.getTime() - 60 * 60 * 1000).toISOString() };
      case '4h': return { startDate: new Date(now.getTime() - 4 * 60 * 60 * 1000).toISOString() };
      case 'today': {
        const start = new Date(now);
        start.setHours(0, 0, 0, 0);
        return { startDate: start.toISOString() };
      }
      case '1w': return { startDate: new Date(now.getTime() - 7 * 24 * 60 * 60 * 1000).toISOString() };
      case '1m': return { startDate: new Date(now.getTime() - 30 * 24 * 60 * 60 * 1000).toISOString() };
      case 'custom': {
        const result: { startDate?: string; endDate?: string } = {};
        if (customStart) result.startDate = new Date(customStart).toISOString();
        if (customEnd) {
          const end = new Date(customEnd);
          end.setHours(23, 59, 59, 999);
          result.endDate = end.toISOString();
        }
        return result;
      }
      default: return {};
    }
  }, [dateRange, customStart, customEnd]);

  const fetchStats = useCallback(() => {
    setLoading(true);
    const bounds = getDateBounds();
    const params = new URLSearchParams();
    if (bounds.startDate) params.set('startDate', bounds.startDate);
    if (bounds.endDate) params.set('endDate', bounds.endDate);
    const qs = params.toString();

    fetch(`/api/stats/proxies${qs ? `?${qs}` : ''}`)
      .then(res => res.json())
      .then(data => {
        if (data && Array.isArray(data.byProxy)) {
          setStats(data);
        }
      })
      .catch(console.error)
      .finally(() => setLoading(false));
  }, [getDateBounds]);

  useEffect(() => {
    fetchStats();
  }, [dateRange, customStart, customEnd]);

  const { byProxy, byReuse, byError, unknown, total } = stats;
  const liveScrapes = byProxy.reduce((s, r) => s + r.count, 0);
  const reuseTotal = byReuse.reduce((s, r) => s + r.count, 0);
  const errorTotal = byError.reduce((s, r) => s + r.count, 0);
  const topProxy = byProxy[0];
  const pct = (n: number) => total > 0 ? Math.round((n / total) * 100) : 0;

  return (
    <div className="flex-1 p-8 overflow-y-auto custom-scrollbar bg-[#1c1c1c]">
      <div className="max-w-4xl mx-auto">
        <div className="flex items-center justify-between mb-6">
          <div>
            <h2 className="text-2xl font-bold flex items-center gap-3 text-white">
              <BarChart2 className="w-6 h-6 text-[#3ecf8e]" />
              Proxy Performance Analytics
            </h2>
            <p className="text-sm text-gray-500 mt-2">Historical success rates across all scraping tiers.</p>
          </div>
          <button
            onClick={fetchStats}
            className="flex items-center gap-2 px-4 py-2 bg-[#2e2e2e] hover:bg-[#3e3e3e] border border-[#3e3e3e] text-white rounded-lg font-bold text-xs transition-colors"
          >
            <RefreshCw className={`w-3.5 h-3.5 ${loading ? 'animate-spin text-[#3ecf8e]' : ''}`} />
            Refresh
          </button>
        </div>

        {/* Date Range Filter Bar */}
        <div className="flex flex-wrap items-center gap-2 mb-6 p-3 bg-[#0e0e0e] border border-[#2e2e2e] rounded-xl">
          {DATE_PRESETS.map(preset => (
            <button
              key={preset.value}
              onClick={() => setDateRange(preset.value)}
              className={`px-3 py-1.5 rounded-lg text-xs font-bold transition-all ${dateRange === preset.value
                ? 'bg-[#3ecf8e] text-black shadow-[0_0_12px_rgba(62,207,142,0.3)]'
                : 'bg-[#1c1c1c] text-gray-400 hover:text-white hover:bg-[#2e2e2e] border border-[#2e2e2e]'
                }`}
            >
              {preset.label}
            </button>
          ))}
        </div>

        {/* Custom Date Picker */}
        {dateRange === 'custom' && (
          <div className="mb-6 p-4 bg-[#0e0e0e] border border-[#2e2e2e] rounded-xl">
            <div className="flex items-center gap-4 mb-4">
              <div className="flex items-center gap-2 flex-1">
                <label className="text-xs font-bold text-gray-500 uppercase tracking-wider shrink-0">From</label>
                <input
                  type="text"
                  placeholder="YYYY-MM-DD"
                  value={customStart}
                  onChange={e => setCustomStart(e.target.value)}
                  className="px-3 py-1.5 bg-[#1c1c1c] border border-[#3e3e3e] rounded-lg text-sm text-white focus:border-[#3ecf8e] focus:outline-none w-full max-w-[160px] font-mono"
                />
              </div>
              <div className="flex items-center gap-2 flex-1">
                <label className="text-xs font-bold text-gray-500 uppercase tracking-wider shrink-0">To</label>
                <input
                  type="text"
                  placeholder="YYYY-MM-DD"
                  value={customEnd}
                  onChange={e => setCustomEnd(e.target.value)}
                  className="px-3 py-1.5 bg-[#1c1c1c] border border-[#3e3e3e] rounded-lg text-sm text-white focus:border-[#3ecf8e] focus:outline-none w-full max-w-[160px] font-mono"
                />
              </div>
            </div>
            <div className="flex gap-4">
              <MiniCalendar label="Start Date" value={customStart} onChange={setCustomStart} />
              <MiniCalendar label="End Date" value={customEnd} onChange={setCustomEnd} />
            </div>
          </div>
        )}

        {loading ? (
          <div className="flex flex-col items-center justify-center p-20 opacity-50">
            <Loader2 className="w-8 h-8 animate-spin text-[#3ecf8e] mb-4" />
            <p className="text-sm font-bold tracking-widest uppercase">Loading Analytics...</p>
          </div>
        ) : total === 0 ? (
          <div className="flex flex-col items-center justify-center p-20 opacity-30 border border-dashed border-[#2e2e2e] rounded-xl">
            <BarChart2 className="w-12 h-12 mb-4 text-gray-400" />
            <p className="text-sm font-bold">No Enrichment Data Yet</p>
            <p className="text-xs mt-2">Run the enrichment pipeline to start tracking usage.</p>
          </div>
        ) : (
          <div className="space-y-6">
            {/* Headline: total volume + where most of it came from */}
            <div className="grid grid-cols-4 gap-4 mb-8">
              <div className="bg-[#1c1c1c] border border-[#2e2e2e] rounded-xl p-5 shadow-sm">
                <p className="text-[10px] font-bold text-gray-500 uppercase tracking-widest mb-1">Total Volume</p>
                <p className="text-3xl font-bold text-white">{total.toLocaleString()}</p>
                <p className="text-xs text-gray-600 mt-1">all enrichments in range</p>
              </div>
              <div className="bg-[#1c1c1c] border border-[#2e2e2e] rounded-xl p-5 shadow-sm">
                <p className="text-[10px] font-bold text-gray-500 uppercase tracking-widest mb-1">Live Scrapes</p>
                <p className="text-3xl font-bold text-[#3ecf8e]">{liveScrapes.toLocaleString()}</p>
                <p className="text-xs text-gray-600 mt-1">{pct(liveScrapes)}% of total</p>
              </div>
              <div className="bg-[#1c1c1c] border border-[#2e2e2e] rounded-xl p-5 shadow-sm">
                <p className="text-[10px] font-bold text-gray-500 uppercase tracking-widest mb-1">Reuse</p>
                <p className="text-3xl font-bold text-sky-400">{reuseTotal.toLocaleString()}</p>
                <p className="text-xs text-gray-600 mt-1">{pct(reuseTotal)}% of total</p>
              </div>
              <div className="bg-[#1c1c1c] border border-[#2e2e2e] rounded-xl p-5 shadow-sm">
                <p className="text-[10px] font-bold text-gray-500 uppercase tracking-widest mb-1">Errors</p>
                <p className="text-3xl font-bold text-rose-400">{errorTotal.toLocaleString()}</p>
                <p className="text-xs text-gray-600 mt-1">{pct(errorTotal)}% of total</p>
              </div>
            </div>

            {topProxy && (
              <div className="bg-[#1c1c1c] border border-[#2e2e2e] rounded-xl p-5 shadow-sm flex items-center justify-between">
                <div>
                  <p className="text-[10px] font-bold text-gray-500 uppercase tracking-widest mb-1">Top Performing Proxy</p>
                  <p className="text-lg font-bold text-[#3ecf8e]">{topProxy.source}</p>
                </div>
                <span className="text-sm font-bold px-2 py-1 bg-[#3ecf8e]/10 text-[#3ecf8e] rounded-md border border-[#3ecf8e]/20">
                  {liveScrapes > 0 ? Math.round((topProxy.count / liveScrapes) * 100) : 0}% of scrapes
                </span>
              </div>
            )}

            {/* Per-proxy leaderboard (live scrapes only) */}
            {byProxy.length > 0 && (
              <div className="bg-[#0e0e0e] border border-[#2e2e2e] rounded-xl p-6">
                <h3 className="text-xs font-bold uppercase tracking-widest text-gray-400 border-b border-[#2e2e2e] pb-4 mb-6">
                  Live Scrapes — Volume Leaderboard
                </h3>
                <div className="space-y-5">
                  {byProxy.map((stat, idx) => {
                    const percentage = liveScrapes > 0 ? Math.round((stat.count / liveScrapes) * 100) : 0;
                    const isPremium = stat.source.toLowerCase().includes('premium');
                    return (
                      <div key={stat.source} className="group">
                        <div className="flex items-center justify-between mb-2">
                          <div className="flex items-center gap-3">
                            <span className="text-xs font-bold text-gray-600 w-4">{idx + 1}.</span>
                            <span className={`text-sm font-bold ${isPremium ? 'text-amber-400' : 'text-gray-200'}`}>
                              {stat.source}
                            </span>
                            {isPremium && <span className="text-[9px] px-1.5 py-0.5 rounded border border-amber-500/20 bg-amber-500/10 text-amber-500 uppercase font-bold tracking-wider">Premium Cost</span>}
                          </div>
                          <div className="text-right">
                            <span className="text-sm font-bold text-white">{stat.count.toLocaleString()}</span>
                            <span className="text-xs text-gray-500 ml-2 block">scrapes ({percentage}% of live)</span>
                          </div>
                        </div>
                        <div className="w-full h-2 bg-[#2e2e2e] rounded-full overflow-hidden">
                          <div
                            className={`h-full rounded-full transition-all duration-1000 ease-out ${isPremium ? 'bg-amber-400 shadow-[0_0_10px_rgba(251,191,36,0.3)]' : 'bg-[#3ecf8e] shadow-[0_0_10px_rgba(62,207,142,0.3)]'}`}
                            style={{ width: `${percentage}%` }}
                          />
                        </div>
                      </div>
                    );
                  })}
                </div>
              </div>
            )}

            {/* Reuse breakdown */}
            {byReuse.length > 0 && (
              <div className="bg-[#0e0e0e] border border-[#2e2e2e] rounded-xl p-6">
                <h3 className="text-xs font-bold uppercase tracking-widest text-gray-400 border-b border-[#2e2e2e] pb-4 mb-6">
                  Reuse — No Scrape Performed
                </h3>
                <div className="space-y-5">
                  {byReuse.map(stat => {
                    const percentage = pct(stat.count);
                    return (
                      <div key={stat.source}>
                        <div className="flex items-center justify-between mb-2">
                          <span className="text-sm font-bold text-sky-300">{stat.label}</span>
                          <div className="text-right">
                            <span className="text-sm font-bold text-white">{stat.count.toLocaleString()}</span>
                            <span className="text-xs text-gray-500 ml-2 block">{percentage}% of total</span>
                          </div>
                        </div>
                        <div className="w-full h-2 bg-[#2e2e2e] rounded-full overflow-hidden">
                          <div
                            className="h-full rounded-full transition-all duration-1000 ease-out bg-sky-400 shadow-[0_0_10px_rgba(56,189,248,0.3)]"
                            style={{ width: `${percentage}%` }}
                          />
                        </div>
                      </div>
                    );
                  })}
                </div>
              </div>
            )}

            {/* Error breakdown */}
            {byError.length > 0 && (
              <div className="bg-[#0e0e0e] border border-[#2e2e2e] rounded-xl p-6">
                <h3 className="text-xs font-bold uppercase tracking-widest text-gray-400 border-b border-[#2e2e2e] pb-4 mb-6">
                  Errors
                </h3>
                <div className="space-y-5">
                  {byError.map(stat => {
                    const percentage = pct(stat.count);
                    return (
                      <div key={stat.source}>
                        <div className="flex items-center justify-between mb-2">
                          <span className="text-sm font-bold text-rose-300">{stat.label}</span>
                          <div className="text-right">
                            <span className="text-sm font-bold text-white">{stat.count.toLocaleString()}</span>
                            <span className="text-xs text-gray-500 ml-2 block">{percentage}% of total</span>
                          </div>
                        </div>
                        <div className="w-full h-2 bg-[#2e2e2e] rounded-full overflow-hidden">
                          <div
                            className="h-full rounded-full transition-all duration-1000 ease-out bg-rose-400 shadow-[0_0_10px_rgba(251,113,133,0.3)]"
                            style={{ width: `${percentage}%` }}
                          />
                        </div>
                      </div>
                    );
                  })}
                </div>
              </div>
            )}

            {/* Uncategorized (legacy rows from before we added `source`). */}
            {unknown > 0 && (
              <div className="bg-[#0e0e0e] border border-[#2e2e2e] rounded-xl p-4 text-xs text-gray-500">
                <span className="font-bold text-gray-400">{unknown.toLocaleString()}</span> rows in this range are uncategorized (enriched before the <code className="text-gray-300">source</code> column was added). They count toward total volume but aren't attributed to a bucket.
              </div>
            )}
          </div>
        )}
      </div>
    </div>
  );
}

// ============================================
// CSV IMPORT WIZARD COMPONENT
// ============================================

const CONTACTS_FIELDS = [
  { key: 'lead_list_name', label: 'lead_list_name', description: 'Lead list source' },
  { key: 'first_name', label: 'first_name', description: 'First name' },
  { key: 'last_name', label: 'last_name', description: 'Last name' },
  { key: 'email', label: 'email', description: 'Email address' },
  { key: 'company_website', label: 'company_website', description: 'Company domain' },
  { key: 'company_name', label: 'company_name', description: 'Company name' },
  { key: 'industry', label: 'industry', description: 'Industry vertical' },
  { key: 'linkedin_url', label: 'linkedin_url', description: 'LinkedIn profile URL' },
  { key: 'title', label: 'title', description: 'Job title' },
  { key: 'seniority', label: 'seniority', description: 'Seniority' },
  { key: 'contact_country', label: 'contact_country', description: 'Contact country' },
  { key: 'employees_count', label: 'employees_count', description: 'Company employees count' },
  { key: 'company_founded_year', label: 'company_founded_year', description: 'Company founded year (funded year)' },
  { key: 'company_total_funding', label: 'company_total_funding', description: 'Company total funding (raw)' },
  { key: 'company_annual_revenue', label: 'company_annual_revenue', description: 'Company annual revenue (raw)' },
  { key: 'company_country', label: 'company_country', description: 'Company country' },
];

function CSVImportWizard({
  onComplete,
  importLists,
  importListsLoading,
  importListsStatsLoading = false,
  listStatsSource,
  exportJobs,
  activeListFilter,
  onOpenList,
  onEnrichList,
  onControlList,
  onStartExport,
  onClearExport,
  onRefreshLists,
  onRenameList,
  onDeleteList,
  onSetListBucketed,
  deleteJobs,
  onClearDeleteJob,
}: {
  onComplete: () => void;
  importLists: { id: string; name: string; contact_count: number; created_at: string; enriched_count?: number; failed_count?: number }[];
  importListsLoading: boolean;
  importListsStatsLoading?: boolean;
  listStatsSource: 'rpc' | 'fallback';
  exportJobs: ExportJob[];
  activeListFilter: string | null;
  onOpenList: (name: string | null) => void;
  onEnrichList: (name: string, contactCount: number, mode?: 'resume' | 'reenrich') => void;
  onControlList: (name: string, action: 'pause' | 'continue' | 'cancel') => void;
  onStartExport: (name: string) => void;
  onClearExport: (jobId: string) => void;
  onRefreshLists: () => void;
  onRenameList?: (oldName: string, newName: string) => void;
  onDeleteList?: (id: string, name: string) => Promise<boolean>;
  onSetListBucketed?: (id: string, manually_bucketed: boolean) => void;
  deleteJobs?: DeleteJob[];
  onClearDeleteJob?: (jobId: string) => void;
}) {
  const [step, setStep] = useState<1 | 2 | 3>(1);
  const [file, setFile] = useState<File | null>(null);
  const [csvHeaders, setCsvHeaders] = useState<string[]>([]);
  const [previewRows, setPreviewRows] = useState<Record<string, string>[]>([]);
  // Per-header value profile from the server (see profileHeaders in
  // server.ts). Sampled over ~200 rows, not just the 5 shown below.
  const [headerStats, setHeaderStats] = useState<Record<string, { sampled: number; dateLike: number; examples: string[] }>>({});
  const [mapping, setMapping] = useState<Record<string, string>>({});
  // Set when an upload landed in Storage but the confirm step did not
  // finish. Lets the error panel offer Resume instead of only "try another
  // file", which would discard a completed multi-hundred-MB transfer.
  // Ticks once a second purely so the elapsed clock on the progress panel
  // advances. Without it the whole panel can be byte-identical for minutes
  // during a single long statement, which is indistinguishable from hung.
  const [nowTick, setNowTick] = useState(() => Date.now());
  const [resumableJobId, setResumableJobId] = useState<string | null>(null);
  const [resumeMeta, setResumeMeta] = useState<{ name: string; size: number } | null>(null);
  const [resuming, setResuming] = useState(false);
  const [totalRows, setTotalRows] = useState(0);
  const [importProgress, setImportProgress] = useState(0);
  const [importStatus, setImportStatus] = useState<'idle' | 'importing' | 'done' | 'error'>('idle');
  const [importResult, setImportResult] = useState<{ inserted: number; updated: number; duplicates: number; failed: number; errors: string[]; failedContacts: { email: string; row: number; reason: string }[] }>({ inserted: 0, updated: 0, duplicates: 0, failed: 0, errors: [], failedContacts: [] });
  const [dragOver, setDragOver] = useState(false);
  // ── Storage-backed import state ───────────────────────────────────
  // The file is uploaded to Supabase Storage first and the ingest runs
  // server-side, so the browser only ever holds the File handle and a
  // job id. Nothing here scales with file size.
  const [jobId, setJobId] = useState<string | null>(null);
  const [uploadPct, setUploadPct] = useState(0);
  const [uploadPhase, setUploadPhase] = useState<'idle' | 'uploading' | 'reading' | 'ready' | 'error'>('idle');
  const [uploadError, setUploadError] = useState<string | null>(null);
  // Latest server-side job row (status/stage/progress/result counters).
  const [job, setJob] = useState<any>(null);
  const [showFailedModal, setShowFailedModal] = useState(false);
  const [showMappingWarning, setShowMappingWarning] = useState(false);
  // Blocks Start Import when the list name would silently come from a CSV
  // column instead of the user. See csvListName below.
  const [showListNameWarning, setShowListNameWarning] = useState(false);
  // Raised when a numeric firmographic column carries values a
  // spreadsheet already turned into dates. See dateMangledColumns.
  const [showDateWarning, setShowDateWarning] = useState(false);
  // Surfaced when an import lands zero new contacts. Without it the run looks
  // identical to a failure: nothing is added, and an all-duplicate import
  // registers no list either, so Import History stays empty too.
  const [showAllDuplicatesModal, setShowAllDuplicatesModal] = useState(false);
  const [listNameOverride, setListNameOverride] = useState('');
  const [overwriteDuplicates, setOverwriteDuplicates] = useState(false);
  const fileInputRef = useRef<HTMLInputElement>(null);

  // Auto-map CSV headers to contacts fields (case-insensitive, common aliases)
  const autoMap = (headers: string[]) => {
    const aliases: Record<string, string[]> = {
      email: ['email', 'e-mail', 'email_address', 'emailaddress', 'mail'],
      first_name: ['first_name', 'firstname', 'first name', 'fname', 'given_name'],
      last_name: ['last_name', 'lastname', 'last name', 'lname', 'surname', 'family_name'],
      company_website: ['company_website', 'website', 'domain', 'url', 'company_domain', 'company_url', 'web'],
      company_name: ['company_name', 'company', 'organization', 'organisation', 'org'],
      industry: ['industry', 'sector', 'vertical'],
      linkedin_url: ['linkedin_url', 'linkedin', 'linkedin_profile', 'li_url'],
      title: ['title', 'job_title', 'jobtitle', 'position', 'role'],
      lead_list_name: ['lead_list_name', 'lead_list', 'list_name', 'list', 'source'],
      seniority: ['seniority', 'seniority_level'],
      contact_country: ['contact_country', 'country'],
      employees_count: ['employees_count', 'employee_count', 'num_employees', 'headcount', 'company_size'],
      company_founded_year: ['company_founded_year', 'founded_year', 'funded_year', 'founded', 'year_founded'],
      company_total_funding: ['company_total_funding', 'total_funding'],
      company_annual_revenue: ['company_annual_revenue', 'annual_revenue', 'revenue'],
      company_country: ['company_country'],
    };

    const result: Record<string, string> = {};
    const usedTargets = new Set<string>();

    headers.forEach(header => {
      const normalized = header.toLowerCase().trim().replace(/[\s-]+/g, '_');
      for (const [field, aliasList] of Object.entries(aliases)) {
        if (!usedTargets.has(field) && aliasList.includes(normalized)) {
          result[header] = field;
          usedTargets.add(field);
          break;
        }
      }
      if (!result[header]) {
        result[header] = '__skip__';
      }
    });
    return result;
  };

  // PUT the file straight to Supabase Storage using the server-minted
  // signed URL. XHR rather than fetch() purely because fetch exposes no
  // upload-progress event, and a 1 GB transfer with no progress bar is
  // unusable. The URL authorises by itself — we deliberately send no
  // apikey or Authorization header (see POST /api/import-jobs).
  //
  // Standard uploads are not resumable, so an interrupted transfer is
  // retried whole; two retries covers a transient blip without making
  // the user re-pick the file.
  const uploadToStorage = (url: string, f: File, onPct: (p: number) => void) =>
    new Promise<void>((resolve, reject) => {
      let attempt = 0;
      const go = () => {
        attempt++;
        const xhr = new XMLHttpRequest();
        xhr.open('PUT', url, true);
        xhr.setRequestHeader('Content-Type', 'text/csv');
        xhr.upload.onprogress = (e) => {
          if (e.lengthComputable) onPct(Math.round((e.loaded / e.total) * 100));
        };
        xhr.onload = () => {
          if (xhr.status >= 200 && xhr.status < 300) return resolve();
          // 413 means the object exceeded the project's Global file size
          // limit — a Storage setting, not something a retry can fix.
          if (xhr.status === 413 || /exceeded the maximum allowed size/i.test(xhr.responseText || '')) {
            return reject(new Error(
              `This file is larger than the project's Storage "Global file size limit". ` +
              `Raise it in Supabase → Storage → Settings (Free plan caps at 50 MB; Pro allows up to 500 GB).`
            ));
          }
          if (attempt < 3) return go();
          reject(new Error(`Upload failed (HTTP ${xhr.status}). ${String(xhr.responseText || '').slice(0, 200)}`));
        };
        xhr.onerror = () => { if (attempt < 3) go(); else reject(new Error('Upload failed — network error.')); };
        xhr.send(f);
      };
      go();
    });

  const handleFileSelect = async (selectedFile: File) => {
    if (!selectedFile || !selectedFile.name.endsWith('.csv')) return;
    setFile(selectedFile);
    setStep(1);
    setImportStatus('idle');
    setImportResult({ inserted: 0, updated: 0, duplicates: 0, failed: 0, errors: [], failedContacts: [] });
    setImportProgress(0);
    setTotalRows(0);
    setJob(null);
    setUploadError(null);
    setUploadPct(0);
    setUploadPhase('uploading');

    // Note what is NOT here any more: the old wizard ran two full
    // Papa.parse passes over the file on the main thread (one purely to
    // count rows) before the user had mapped a single column. On a large
    // file that froze the tab. Headers and preview now come from the
    // server range-reading the first 256 KB of the uploaded object.
    try {
      const createRes = await fetch('/api/import-jobs', {
        method: 'POST', headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ filename: selectedFile.name }),
      });
      const created = await createRes.json();
      if (!createRes.ok) throw new Error(created.error || 'Could not start upload');

      setJobId(created.job.id);
      await uploadToStorage(created.upload.url, selectedFile, setUploadPct);

      setUploadPhase('reading');
      // The bytes are in Storage by this point. This call only reads the
      // header, so a transient failure here must not cost the upload —
      // retry before giving up, and if it still fails keep the job id so
      // "Resume" can finish the job instead of re-sending the whole file.
      let up: any = null;
      let confirmErr: string | null = null;
      for (let attempt = 1; attempt <= 3; attempt++) {
        const upRes = await fetch(`/api/import-jobs/${created.job.id}/uploaded`, { method: 'POST' });
        up = await upRes.json().catch(() => ({}));
        if (upRes.ok) { confirmErr = null; break; }
        confirmErr = up?.error || 'Could not read the uploaded file';
        if (attempt < 3) await new Promise(r => setTimeout(r, attempt * 2000));
      }
      if (confirmErr) {
        setResumableJobId(created.job.id);
        throw new Error(
          `${confirmErr} — your file finished uploading, so this is only the header read. ` +
          `Use Resume below; there is no need to upload it again.`
        );
      }

      setCsvHeaders(up.headers);
      setPreviewRows(up.previewRows || []);
      setHeaderStats(up.headerStats || {});
      setMapping(autoMap(up.headers));
      setUploadPhase('ready');
      setStep(2);
    } catch (err: any) {
      setUploadPhase('error');
      setUploadError(err.message || String(err));
    }
  };

  // Finish a job whose bytes reached Storage but whose header read did
  // not complete. Used both by the Resume button and by the reload
  // recovery below — the endpoint is idempotent, so re-running it is safe.
  const resumeJob = async (id: string, meta?: { name: string; size: number }) => {
    setResuming(true);
    try {
      const res = await fetch(`/api/import-jobs/${id}/uploaded`, { method: 'POST' });
      const up = await res.json();
      if (!res.ok) throw new Error(up.error || 'Could not read the uploaded file');
      setJobId(id);
      setCsvHeaders(up.headers);
      setPreviewRows(up.previewRows || []);
      setHeaderStats(up.headerStats || {});
      setMapping(autoMap(up.headers));
      setResumeMeta(meta || {
        name: up.job?.filename || 'uploaded file',
        size: Number(up.job?.file_size_bytes || 0),
      });
      setResumableJobId(null);
      setUploadError(null);
      setUploadPhase('ready');
      setStep(2);
      return true;
    } catch (err: any) {
      setUploadError(err.message || String(err));
      setUploadPhase('error');
      return false;
    } finally {
      setResuming(false);
    }
  };

  const handleDrop = (e: React.DragEvent) => {
    e.preventDefault();
    setDragOver(false);
    const f = e.dataTransfer.files[0];
    if (f) handleFileSelect(f);
  };

  const updateMapping = (csvHeader: string, targetField: string) => {
    setMapping(prev => {
      const next = { ...prev };
      // If another CSV col is already mapped to this target, unmap it
      if (targetField !== '__skip__') {
        Object.keys(next).forEach(k => {
          if (next[k] === targetField && k !== csvHeader) {
            next[k] = '__skip__';
          }
        });
      }
      next[csvHeader] = targetField;
      return next;
    });
  };

  const mappedFields = Object.values(mapping).filter(v => v !== '__skip__');
  // target field -> the CSV column currently claiming it. Lets a taken
  // option say *who* took it instead of just refusing to be picked: a
  // disabled <option> is styled by the OS, and on this dark theme the
  // greying is easy to miss, which reads as "the dropdown is broken".
  const mappedBy = Object.entries(mapping).reduce<Record<string, string>>((acc, [header, target]) => {
    if (typeof target === 'string' && target !== '__skip__') acc[target] = header;
    return acc;
  }, {});
  // Email is mandatory. The server skips any contact without an email
  // (an emailless row never enters the DB), so an import with no email
  // column mapped would insert nothing — better to require it upfront
  // than to let the user discover an all-skipped result after the fact.
  const hasRequiredField = mappedFields.includes('email');

  // Optional-but-recommended fields the user hasn't mapped. email is
  // excluded (it's the hard requirement, gated separately). lead_list_name
  // counts as provided when the user typed a list-name override, so we
  // don't nag about a column they're supplying by hand. Purely a
  // confirmation prompt — the user can proceed regardless.
  const unmappedFields = CONTACTS_FIELDS.filter(f =>
    f.key !== 'email' &&
    !mappedFields.includes(f.key) &&
    !(f.key === 'lead_list_name' && listNameOverride.trim())
  );

  // Intercept "Start Import": if any recommended field is unmapped, show
  // the confirmation modal first; otherwise go straight to importing.
  // The list name a mapped CSV column would supply, if the user leaves the
  // name box blank. This is how 42,114 Apollo contacts landed under
  // "Apollo Good industries 100k" instead of the list the user meant: the
  // file carried a `Lead List Name` column, that header auto-maps, and the
  // blank box let it decide silently.
  const csvListNameHeader = Object.entries(mapping)
    .find(([, target]) => target === 'lead_list_name')?.[0];
  const csvListNameValue = csvListNameHeader
    ? (previewRows.map(r => (r?.[csvListNameHeader] ?? '').trim()).find(Boolean) || '')
    : '';
  // Only a problem when the user supplied no name of their own — a typed
  // name always wins server-side.
  const listNameComesFromCsv = !listNameOverride.trim() && !!csvListNameValue;
  // Whether that name lands in an existing list or creates a new one. This
  // is the question the warning kept prompting and never answered — it was
  // read as "these contacts are already in the app", which it never meant.
  const csvListNameExisting = csvListNameValue
    ? importLists.find((l: any) => (l.name || '').trim().toLowerCase() === csvListNameValue.trim().toLowerCase())
    : undefined;

  // Columns mapped to a numeric firmographic field whose values a
  // spreadsheet has already rewritten as dates. This is how 738,077
  // contacts ended up with an employees_count of "20/4/2025" (the range
  // "4-20") and "19-Oct" ("10-19"): Excel/Sheets ate the range on the
  // way out of ZoomInfo, and the import — a faithful TEXT passthrough —
  // had no reason to object. The file is the only place it is visible.
  const DATE_PRONE_TARGETS = ['employees_count', 'company_founded_year', 'company_total_funding', 'company_annual_revenue'];
  const dateMangledColumns = Object.keys(mapping)
    .filter(header => DATE_PRONE_TARGETS.includes(mapping[header]))
    .map(header => ({ header, target: mapping[header], stat: headerStats[header] }))
    .filter(c => c.stat && c.stat.dateLike > 0);

  // Confirmation gates, most-damaging first. Each modal's "continue"
  // button resumes the chain at the next index rather than jumping
  // straight to the import, so a file that trips two gates shows both.
  const startGates: { active: boolean; open: () => void }[] = [
    { active: listNameComesFromCsv, open: () => setShowListNameWarning(true) },
    { active: dateMangledColumns.length > 0, open: () => setShowDateWarning(true) },
    { active: unmappedFields.length > 0, open: () => setShowMappingWarning(true) },
  ];
  const runGatesFrom = (from: number) => {
    for (let i = from; i < startGates.length; i++) {
      if (startGates[i].active) return startGates[i].open();
    }
    startImport();
  };

  const handleStartClick = () => runGatesFrom(0);

  // Backing out must discard the staged object too, otherwise a user who
  // changes their mind leaves a full-size CSV in the bucket until the TTL
  // sweep finds it. Completed jobs are left alone — their object is
  // already gone and the row is useful history.
  const resetWizard = () => {
    if (jobId && job?.status !== 'completed') {
      fetch(`/api/import-jobs/${jobId}`, { method: 'DELETE' }).catch(() => {});
    }
    setJobId(null); setJob(null);
    setStep(1); setFile(null); setCsvHeaders([]); setPreviewRows([]); setHeaderStats({});
    setListNameOverride(''); setOverwriteDuplicates(false);
    setImportStatus('idle'); setUploadPhase('idle'); setUploadPct(0);
    setUploadError(null); setTotalRows(0); setImportProgress(0);
  };

  // Hand the mapping to the server and poll. The browser is now just a
  // remote control: it holds no rows, sends no chunks, and can be closed
  // mid-import without stopping it. Everything the old implementation
  // needed here — the 2000-row buffer, the sendPromise chain, the
  // failedChunks retry sweep, the per-chunk result accumulators — is
  // gone, because none of that work happens in the tab any more.
  const startImport = async () => {
    if (!jobId) return;
    setStep(3);
    setImportStatus('importing');
    setImportProgress(0);
    setImportResult({ inserted: 0, updated: 0, duplicates: 0, failed: 0, errors: [], failedContacts: [] });

    try {
      const res = await fetch(`/api/import-jobs/${jobId}/start`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ mapping, listName: listNameOverride.trim(), overwriteDuplicates }),
      });
      const d = await res.json();
      if (!res.ok) throw new Error(d.error || 'Could not start the import');
    } catch (err: any) {
      setImportStatus('error');
      setImportResult(r => ({ ...r, errors: [err.message || String(err)] }));
      return;
    }
    pollJob(jobId);
  };

  // Poll a server-side job to a terminal state. Transient fetch failures
  // are ignored rather than fatal — the job keeps running on the server
  // regardless of whether this tab can currently reach it.
  const pollJob = (id: string) => {
    let stopped = false;
    const tick = async () => {
      if (stopped) return;
      try {
        const res = await fetch(`/api/import-jobs/${id}`);
        const { job: cur } = await res.json();
        if (cur) {
          setJob(cur);
          setTotalRows(Number(cur.total_rows || 0));
          setImportProgress(Number(cur.progress_rows || 0));
          setImportResult({
            inserted: Number(cur.inserted_count || 0),
            updated: Number(cur.updated_count || 0),
            duplicates: Number(cur.duplicate_count || 0),
            failed: Number(cur.invalid_count || 0),
            errors: cur.error_message ? [cur.error_message] : [],
            failedContacts: [],
          });
          if (cur.status === 'completed') { stopped = true; setImportStatus('done'); onRefreshLists(); return; }
          if (cur.status === 'failed') { stopped = true; setImportStatus('error'); return; }
        }
      } catch { /* transient — keep polling */ }
      setTimeout(tick, 1500);
    };
    tick();
  };

  useEffect(() => {
    if (importStatus !== 'importing') return;
    const t = setInterval(() => setNowTick(Date.now()), 1000);
    return () => clearInterval(t);
  }, [importStatus]);

  // An import that adds nothing is a real, common outcome — re-importing a
  // file whose leads are already in the database. It needs to be stated
  // outright: "0 new, 130,170 duplicates" is a success, but silence reads as
  // a failure, which is exactly how a 49k-row re-import got reported as
  // "imported but did not show up".
  useEffect(() => {
    if (importStatus !== 'done') return;
    const added = importResult.inserted + importResult.updated;
    if (added === 0 && importResult.duplicates > 0) setShowAllDuplicatesModal(true);
  }, [importStatus, importResult.inserted, importResult.updated, importResult.duplicates]);

  // Re-attach to an in-flight import after a refresh. This is the payoff
  // of staging in Storage: reloading the tab (or opening the app on
  // another machine) picks the job back up instead of losing it.
  useEffect(() => {
    let cancelled = false;
    (async () => {
      try {
        const res = await fetch('/api/import-jobs');
        if (!res.ok) return;
        const { jobs } = await res.json();
        const live = (jobs || []).find((x: any) => x.status === 'queued' || x.status === 'running');
        if (live && !cancelled) {
          setJobId(live.id);
          setJob(live);
          setCsvHeaders(live.csv_headers || []);
          setStep(3);
          setImportStatus('importing');
          pollJob(live.id);
          return;
        }
        if (cancelled) return;
        // Nothing running, but an upload may have completed without its
        // header read finishing — that job sits at 'awaiting_upload' (or
        // 'uploaded' if the read landed but the tab went away) with its
        // bytes already in Storage. Pick it up at the mapping step rather
        // than making the user re-send the file. A job whose object never
        // arrived fails the confirm harmlessly and is left alone.
        const stranded = (jobs || []).find(
          (x: any) => x.status === 'uploaded' || x.status === 'awaiting_upload'
        );
        if (!stranded) return;
        const ok = await resumeJob(stranded.id, stranded.file_size_bytes
          ? { name: stranded.filename || 'uploaded file', size: Number(stranded.file_size_bytes) }
          : undefined);
        if (!ok) { setUploadPhase('idle'); setUploadError(null); }
      } catch { /* nothing in flight, or server unreachable */ }
    })();
    return () => { cancelled = true; };
  }, []);

  return (
    <div className="flex-1 p-6 overflow-y-auto custom-scrollbar bg-[#1c1c1c]">
      <div className="max-w-4xl mx-auto">
        {/* Header */}
        <div className="mb-8">
          <h2 className="text-2xl font-bold flex items-center gap-3 text-white">
            <FileSpreadsheet className="w-6 h-6 text-[#3ecf8e]" />
            Import Contacts
          </h2>
          {/* No hardcoded size here any more. The real ceiling is the
              Supabase project's Storage "Global file size limit", and a
              stale number in the copy is worse than none — the old
              "Supports files up to 50MB" was never enforced anywhere. */}
          <p className="text-sm text-gray-500 mt-2">
            Upload a CSV to add contacts for enrichment. Large files are handled server-side —
            the import keeps running even if you close this tab.
          </p>
        </div>

        {/* Step Indicator */}
        <div className="flex items-center gap-3 mb-8">
          {[{ n: 1, label: 'Upload', icon: FileUp }, { n: 2, label: 'Map Fields', icon: Columns3 }, { n: 3, label: 'Import', icon: Import }].map((s, idx) => (
            <React.Fragment key={s.n}>
              <div className={`flex items-center gap-2 px-4 py-2 rounded-lg text-xs font-bold uppercase tracking-wider transition-all ${step === s.n
                ? 'bg-[#3ecf8e]/10 text-[#3ecf8e] border border-[#3ecf8e]/30'
                : step > s.n
                  ? 'bg-[#3ecf8e]/5 text-[#3ecf8e]/60 border border-[#3ecf8e]/10'
                  : 'bg-[#0e0e0e] text-gray-600 border border-[#2e2e2e]'
                }`}>
                <s.icon className="w-3.5 h-3.5" />
                {s.label}
              </div>
              {idx < 2 && <div className={`flex-1 h-px ${step > s.n ? 'bg-[#3ecf8e]/30' : 'bg-[#2e2e2e]'}`} />}
            </React.Fragment>
          ))}
        </div>

        {/* Step 1: Upload */}
        {step === 1 && (uploadPhase === 'uploading' || uploadPhase === 'reading') && (
          <div className="border-2 border-[#2e2e2e] rounded-2xl p-16 text-center bg-[#0e0e0e]">
            <Upload className="w-12 h-12 mx-auto mb-4 text-[#3ecf8e] animate-pulse" />
            <p className="text-lg font-bold text-gray-300 mb-1">
              {uploadPhase === 'uploading' ? 'Uploading to secure storage…' : 'Reading columns…'}
            </p>
            <p className="text-xs text-gray-500 mb-5">
              {file?.name || resumeMeta?.name} • {(((file?.size ?? resumeMeta?.size) || 0) / 1024 / 1024).toFixed(1)} MB
            </p>
            <div className="w-full max-w-md mx-auto h-2 bg-[#1c1c1c] rounded-full overflow-hidden">
              <div
                className="h-full bg-[#3ecf8e] transition-all duration-200"
                style={{ width: `${uploadPhase === 'reading' ? 100 : uploadPct}%` }}
              />
            </div>
            <p className="text-xs text-gray-500 mt-2">
              {uploadPhase === 'reading' ? 'Almost there…' : `${uploadPct}%`}
            </p>
            {/* Says the quiet part out loud: this is the step that makes
                the rest of the import independent of the browser. */}
            <p className="text-[10px] text-gray-600 mt-4 max-w-sm mx-auto">
              Once the upload finishes, the file is stored safely on the server. The import
              itself runs there too, so you can close this tab without losing it.
            </p>
          </div>
        )}

        {step === 1 && uploadPhase === 'error' && (
          <div className="border-2 border-red-500/30 rounded-2xl p-10 text-center bg-red-500/5">
            <AlertCircle className="w-10 h-10 mx-auto mb-3 text-red-400" />
            <p className="text-sm font-bold text-red-300 mb-2">
              {resumableJobId ? 'Upload finished, but reading it failed' : 'Upload failed'}
            </p>
            <p className="text-xs text-gray-400 max-w-lg mx-auto mb-5">{uploadError}</p>
            <div className="flex items-center justify-center gap-3">
              {resumableJobId && (
                <button
                  onClick={() => resumeJob(resumableJobId)}
                  disabled={resuming}
                  className="text-xs font-bold px-4 py-2 rounded-lg bg-[#3ecf8e] text-black hover:bg-[#35b87d] disabled:opacity-50 transition-colors"
                >
                  {resuming ? 'Resuming…' : 'Resume — file is already uploaded'}
                </button>
              )}
              <button
                onClick={() => { setUploadPhase('idle'); setUploadError(null); setFile(null); setUploadPct(0); setResumableJobId(null); }}
                className="text-xs font-bold px-4 py-2 rounded-lg bg-[#1c1c1c] border border-[#2e2e2e] text-gray-300 hover:border-gray-500 transition-colors"
              >
                Try another file
              </button>
            </div>
          </div>
        )}

        {step === 1 && (uploadPhase === 'idle' || uploadPhase === 'ready') && (
          <div
            className={`border-2 border-dashed rounded-2xl p-16 text-center transition-all cursor-pointer ${dragOver
              ? 'border-[#3ecf8e] bg-[#3ecf8e]/5'
              : 'border-[#2e2e2e] bg-[#0e0e0e] hover:border-[#3ecf8e]/40 hover:bg-[#0e0e0e]/80'
              }`}
            onDragOver={(e) => { e.preventDefault(); setDragOver(true); }}
            onDragLeave={() => setDragOver(false)}
            onDrop={handleDrop}
            onClick={() => fileInputRef.current?.click()}
          >
            <input
              ref={fileInputRef}
              type="file"
              accept=".csv"
              className="hidden"
              onChange={(e) => e.target.files?.[0] && handleFileSelect(e.target.files[0])}
            />
            <Upload className={`w-12 h-12 mx-auto mb-4 ${dragOver ? 'text-[#3ecf8e]' : 'text-gray-600'}`} />
            <p className="text-lg font-bold text-gray-300 mb-2">Drop your CSV file here</p>
            <p className="text-sm text-gray-600">or click to browse</p>
          </div>
        )}

        {/* Step 2: Field Mapping */}
        {step === 2 && (
          <div className="space-y-6">
            {/* File info */}
            <div className="flex items-center gap-4 p-4 bg-[#0e0e0e] border border-[#2e2e2e] rounded-xl">
              <FileSpreadsheet className="w-8 h-8 text-[#3ecf8e]" />
              <div className="flex-1">
                <p className="text-sm font-bold text-white">{file?.name || resumeMeta?.name}</p>
                {/* Row count is deliberately absent: the old wizard got it
                    by streaming the entire file through Papa.parse on the
                    main thread before mapping, which froze the tab on big
                    files. Postgres reports the exact count during ingest
                    instead. */}
                <p className="text-[10px] text-gray-500 uppercase tracking-wider mt-0.5">
                  {(((file?.size ?? resumeMeta?.size) || 0) / 1024 / 1024).toFixed(2)} MB • {csvHeaders.length} columns • uploaded
                </p>
              </div>
              <button
                onClick={() => resetWizard()}
                className="text-xs text-gray-500 hover:text-white px-3 py-1.5 border border-[#2e2e2e] rounded-lg hover:bg-[#2e2e2e] transition-colors"
              >
                Change File
              </button>
            </div>

            {/* Import Settings */}
            <div className="bg-[#0e0e0e] border border-[#2e2e2e] rounded-xl p-5 space-y-4">
              <div className="flex items-center gap-2 mb-1">
                <ListFilter className="w-4 h-4 text-[#3ecf8e]" />
                <span className="text-xs font-bold text-gray-300 uppercase tracking-widest">Import Settings</span>
              </div>

              {/* List Name */}
              <div>
                <label className="text-xs text-gray-400 font-medium mb-1.5 block">List Name</label>
                <input
                  type="text"
                  value={listNameOverride}
                  onChange={(e) => setListNameOverride(e.target.value)}
                  placeholder="e.g. Q2 Prospects"
                  list="existing-list-names"
                  className={`w-full bg-[#1c1c1c] border rounded-lg px-3 py-2 text-sm text-gray-300 placeholder-gray-600 focus:outline-none transition-colors ${
                    (() => {
                      const t = listNameOverride.trim().toLowerCase();
                      if (!t) return 'border-[#2e2e2e] focus:border-[#3ecf8e]';
                      if (importLists.some(l => l.name.toLowerCase() === t)) return 'border-[#3ecf8e]/60 focus:border-[#3ecf8e]';
                      return 'border-[#2e2e2e] focus:border-[#3ecf8e]';
                    })()
                  }`}
                />
                {/* Native autocomplete from existing names — encourages
                    re-using a name instead of typing "v2"/"(1)" suffix. */}
                <datalist id="existing-list-names">
                  {importLists.map(l => <option key={l.id} value={l.name} />)}
                </datalist>
                {(() => {
                  const trimmed = listNameOverride.trim();
                  if (!trimmed) {
                    // A CSV column mapped to lead_list_name silently decides
                    // the list name, and the old copy ("leave blank to use
                    // mapped CSV column value") never said WHICH value. A
                    // 59,539-row Apollo file carried "Apollo Good industries
                    // 100k" in a `Lead List Name` column that auto-maps: the
                    // 42,114 contacts imported correctly but under that name,
                    // so the list the user had named showed 0 and re-importing
                    // reported everything as duplicates. Show the actual value.
                    const mappedHeader = csvListNameHeader;
                    const sampleValue = csvListNameValue;
                    if (mappedHeader && sampleValue) {
                      return (
                        <p className="text-[10px] text-amber-400 mt-1 flex items-start gap-1.5">
                          <AlertCircle className="w-3 h-3 mt-0.5 shrink-0" />
                          <span>
                            You haven't typed a list name, so your CSV decides it: every row will be filed
                            under <span className="font-bold">"{sampleValue}"</span>, the value in its{' '}
                            <span className="font-bold">"{mappedHeader}"</span> column.{' '}
                            {csvListNameExisting ? (
                              <span className="text-amber-300">
                                That list already exists ({csvListNameExisting.contact_count?.toLocaleString?.() ?? '—'} contacts) —
                                these will be added to it.
                              </span>
                            ) : (
                              <span className="text-gray-400">
                                That list doesn't exist yet, so it will be created. (This is about naming only —
                                it says nothing about duplicates.)
                              </span>
                            )}{' '}
                            Type a name above to override it.
                          </span>
                        </p>
                      );
                    }
                    if (mappedHeader) {
                      return (
                        <p className="text-[10px] text-amber-400 mt-1 flex items-start gap-1.5">
                          <AlertCircle className="w-3 h-3 mt-0.5 shrink-0" />
                          <span>
                            Your <span className="font-bold">"{mappedHeader}"</span> column is mapped to the list name but looks
                            empty. Type a name above, or these contacts land with no list.
                          </span>
                        </p>
                      );
                    }
                    return <p className="text-[10px] text-gray-600 mt-1">Applied to all contacts. Required unless a CSV column is mapped to the list name.</p>;
                  }
                  const match = importLists.find(l => l.name.toLowerCase() === trimmed.toLowerCase());
                  if (match) {
                    return (
                      <p className="text-[10px] text-[#3ecf8e] mt-1 flex items-start gap-1.5">
                        <CheckCircle2 className="w-3 h-3 mt-0.5 shrink-0" />
                        <span>
                          Adding to existing list <span className="font-bold">"{match.name}"</span> ({match.contact_count.toLocaleString()} contacts).
                          Duplicates skip; new emails join this same list.
                        </span>
                      </p>
                    );
                  }
                  // Detect "name + v2/v3/(1)" patterns where the user is
                  // re-uploading the same list under a slightly modified
                  // name. The original case the user hit was three lists
                  // tagged "...US", "...US v2", "...US v3" — all the
                  // same CSV. Stripping the suffix and matching catches
                  // it before they fragment again.
                  const stripped = trimmed.replace(/\s+v\d+\s*$|\s*\(\d+\)\s*$/i, '').trim().toLowerCase();
                  const nearMatch = stripped !== trimmed.toLowerCase()
                    ? importLists.find(l => l.name.toLowerCase() === stripped)
                    : importLists.find(l => {
                        const a = l.name.toLowerCase();
                        const b = trimmed.toLowerCase();
                        return (a.length > 6 && b.startsWith(a + ' ')) || (b.length > 6 && a.startsWith(b + ' '));
                      });
                  if (nearMatch) {
                    return (
                      <p className="text-[10px] text-amber-400 mt-1 flex items-start gap-1.5">
                        <AlertCircle className="w-3 h-3 mt-0.5 shrink-0" />
                        <span>
                          Did you mean <span className="font-bold">"{nearMatch.name}"</span>?
                          Re-uploading under a different name fragments the same data across separate lists.
                          Use the exact existing name to add to it.
                        </span>
                      </p>
                    );
                  }
                  return (
                    <p className="text-[10px] text-gray-600 mt-1">
                      Will create a new list. Tip: type the exact name of an existing list to add to it (duplicates skip).
                    </p>
                  );
                })()}
              </div>

              {/* Duplicate Handling */}
              <div>
                <label className="text-xs text-gray-400 font-medium mb-1.5 block">If contact already exists (matched by email)</label>
                <div className="flex gap-2">
                  <button
                    onClick={() => setOverwriteDuplicates(false)}
                    className={`flex-1 px-3 py-2 rounded-lg text-xs font-bold transition-all border ${!overwriteDuplicates
                      ? 'bg-[#3ecf8e]/10 text-[#3ecf8e] border-[#3ecf8e]/30'
                      : 'bg-[#1c1c1c] text-gray-500 border-[#2e2e2e] hover:border-gray-500'
                    }`}
                  >
                    Skip (ignore)
                  </button>
                  <button
                    onClick={() => setOverwriteDuplicates(true)}
                    className={`flex-1 px-3 py-2 rounded-lg text-xs font-bold transition-all border ${overwriteDuplicates
                      ? 'bg-[#3ecf8e]/10 text-[#3ecf8e] border-[#3ecf8e]/30'
                      : 'bg-[#1c1c1c] text-gray-500 border-[#2e2e2e] hover:border-gray-500'
                    }`}
                  >
                    Overwrite (update)
                  </button>
                </div>
              </div>
            </div>

            {/* Mapping Table */}
            <div className="bg-[#0e0e0e] border border-[#2e2e2e] rounded-xl overflow-hidden">
              <div className="px-5 py-3 border-b border-[#2e2e2e] flex items-center gap-2">
                <Columns3 className="w-4 h-4 text-[#3ecf8e]" />
                <span className="text-xs font-bold text-gray-300 uppercase tracking-widest">Column Mapping</span>
                <span className="text-[10px] text-gray-600 ml-auto">{mappedFields.length} of {csvHeaders.length} mapped</span>
              </div>

              <div className="divide-y divide-[#2e2e2e] max-h-[400px] overflow-y-auto custom-scrollbar">
                {csvHeaders.map(header => (
                  <div key={header} className="flex items-center gap-4 px-5 py-3 hover:bg-white/[0.02] transition-colors">
                    <div className="flex-1">
                      <span className="text-sm font-medium text-gray-300">{header}</span>
                      {previewRows[0] && (
                        <span className="text-[10px] text-gray-600 ml-3 truncate inline-block max-w-[150px] align-middle" title={previewRows[0][header]}>
                          e.g. "{previewRows[0][header]}"
                        </span>
                      )}
                    </div>
                    <ArrowRight className="w-4 h-4 text-gray-700 shrink-0" />
                    <select
                      value={mapping[header] || '__skip__'}
                      onChange={(e) => updateMapping(header, e.target.value)}
                      className={`w-48 bg-[#1c1c1c] border rounded-lg px-3 py-1.5 text-[11px] outline-none transition-all ${mapping[header] && mapping[header] !== '__skip__'
                        ? 'border-[#3ecf8e]/40 text-[#3ecf8e]'
                        : 'border-[#2e2e2e] text-gray-500'
                        } focus:border-[#3ecf8e]`}
                    >
                      <option value="__skip__">— Skip —</option>
                      {CONTACTS_FIELDS.map(f => {
                        const takenBy = mapping[header] !== f.key ? mappedBy[f.key] : undefined;
                        return (
                          <option
                            key={f.key}
                            value={f.key}
                            disabled={!!takenBy}
                            // Native options ignore most CSS, but colour is
                            // honoured widely enough to be worth setting so
                            // the row reads as unavailable at a glance.
                            style={takenBy ? { color: '#6b7280' } : undefined}
                          >
                            {takenBy ? `${f.label} — already mapped to "${takenBy}"` : f.label}
                          </option>
                        );
                      })}
                    </select>
                  </div>
                ))}
              </div>
            </div>

            {/* Validation message */}
            {!hasRequiredField && (
              <div className="flex items-center gap-3 px-4 py-3 bg-amber-500/10 border border-amber-500/20 rounded-xl text-amber-400 text-xs font-medium">
                <AlertCircle className="w-4 h-4 shrink-0" />
                You must map the <strong>email</strong> column to proceed — contacts without an email are skipped and never imported.
              </div>
            )}

            {/* Preview Table */}
            {previewRows.length > 0 && mappedFields.length > 0 && (
              <div className="bg-[#0e0e0e] border border-[#2e2e2e] rounded-xl overflow-hidden">
                <div className="px-5 py-3 border-b border-[#2e2e2e]">
                  <span className="text-xs font-bold text-gray-300 uppercase tracking-widest">Preview (first {previewRows.length} rows)</span>
                </div>
                <div className="overflow-x-auto">
                  <table className="w-full text-[11px]">
                    <thead>
                      <tr className="border-b border-[#2e2e2e]">
                        {Object.entries(mapping).filter(([_, v]) => v !== '__skip__').map(([csvH, target]) => (
                          <th key={csvH} className="px-4 py-2 text-left text-[9px] font-bold text-[#3ecf8e] uppercase tracking-wider">{target}</th>
                        ))}
                      </tr>
                    </thead>
                    <tbody className="divide-y divide-[#2e2e2e]">
                      {previewRows.map((row, i) => (
                        <tr key={i} className="hover:bg-white/[0.02]">
                          {Object.entries(mapping).filter(([_, v]) => v !== '__skip__').map(([csvH]) => (
                            <td key={csvH} className="px-4 py-2 text-gray-400 truncate max-w-[200px]">{row[csvH] || <span className="text-gray-700 italic">empty</span>}</td>
                          ))}
                        </tr>
                      ))}
                    </tbody>
                  </table>
                </div>
              </div>
            )}

            {/* Actions */}
            <div className="flex items-center justify-between pt-2">
              <button
                onClick={() => resetWizard()}
                className="flex items-center gap-2 px-4 py-2.5 text-gray-400 hover:text-white border border-[#2e2e2e] rounded-lg text-xs font-bold hover:bg-[#2e2e2e] transition-colors"
              >
                <ArrowLeft className="w-3.5 h-3.5" /> Back
              </button>
              <button
                onClick={handleStartClick}
                disabled={!hasRequiredField}
                className={`flex items-center gap-2 px-6 py-2.5 rounded-lg text-xs font-bold transition-all ${hasRequiredField
                  ? 'bg-[#3ecf8e] text-black hover:bg-[#2fb37a] shadow-lg shadow-[#3ecf8e]/20'
                  : 'bg-[#2e2e2e] text-gray-600 cursor-not-allowed'
                  }`}
              >
                Start Import <ArrowRight className="w-3.5 h-3.5" />
              </button>
            </div>
          </div>
        )}

        {/* Step 3: Import Progress */}
        {step === 3 && (
          <div className="space-y-6">
            <div className="bg-[#0e0e0e] border border-[#2e2e2e] rounded-2xl p-8">
              {importStatus === 'importing' && (() => {
                // The server runs two distinct phases and only one of them
                // has a knowable row total, so the bar is driven by
                // different numbers in each:
                //   'copy'  — streaming bytes into Postgres. The row count
                //             isn't known until COPY finishes, so progress
                //             is byte-based.
                //   'merge' — deduping and writing rows. Row-based.
                const stage = job?.stage as string | undefined;
                const queued = job?.status === 'queued';
                const startedMs = job?.started_at ? new Date(job.started_at).getTime() : 0;
                const elapsedSec = startedMs ? Math.max(0, Math.floor((nowTick - startedMs) / 1000)) : 0;
                const elapsedLabel = startedMs
                  ? (elapsedSec < 60 ? `${elapsedSec}s` : `${Math.floor(elapsedSec / 60)}m ${elapsedSec % 60}s`)
                  : '';
                const bytesDone = Number(job?.progress_bytes || 0);
                const bytesTotal = Number(job?.file_size_bytes || 0);
                const pct = queued ? 0
                  : stage === 'copy'
                    ? (bytesTotal > 0 ? Math.min((bytesDone / bytesTotal) * 100, 100) : 0)
                    : (totalRows > 0 ? Math.min((importProgress / totalRows) * 100, 100) : 0);
                const label = queued
                  ? 'Queued — waiting for the current job to finish…'
                  : stage === 'copy' ? 'Reading the file into the database…'
                    : stage === 'normalise' ? 'Cleaning up the rows…'
                      : stage === 'dedupe' ? 'Finding duplicates within the file…'
                        : stage === 'analyse' ? 'Checking against contacts you already have…'
                          : stage === 'merge' ? 'Writing contacts…'
                            : 'Starting…';
                // normalise/dedupe/analyse are single SQL statements over the
                // whole file — there is no row counter to report, and showing
                // a stalled "0 of N" was read as a hung import. Say what is
                // happening and how long it has been going instead.
                const stepOnly = stage === 'normalise' || stage === 'dedupe' || stage === 'analyse';
                const detail = queued ? 'Your place is saved; this starts automatically.'
                  : stage === 'copy'
                    ? `${(bytesDone / 1024 / 1024).toFixed(1)} MB of ${(bytesTotal / 1024 / 1024).toFixed(1)} MB`
                    : stepOnly
                      ? `${totalRows.toLocaleString()} rows — this step has no row-by-row progress`
                      : totalRows > 0
                        ? `${importProgress.toLocaleString()} of ${totalRows.toLocaleString()} rows`
                        : '';
                return (
                  <div className="text-center">
                    <Loader2 className="w-12 h-12 text-[#3ecf8e] animate-spin mx-auto mb-4" />
                    <p className="text-lg font-bold text-white mb-2">{label}</p>
                    <p className="text-sm text-gray-500 mb-6">{detail}</p>
                    <div className="w-full bg-[#2e2e2e] rounded-full h-3 overflow-hidden mb-2">
                      {stepOnly ? (
                        <div className="h-full w-1/3 bg-gradient-to-r from-[#3ecf8e] to-[#2fb37a] rounded-full animate-pulse shadow-[0_0_12px_rgba(62,207,142,0.4)]" />
                      ) : (
                        <div
                          className="h-full bg-gradient-to-r from-[#3ecf8e] to-[#2fb37a] rounded-full transition-all duration-300 shadow-[0_0_12px_rgba(62,207,142,0.4)]"
                          style={{ width: `${pct}%` }}
                        />
                      )}
                    </div>
                    <p className="text-[10px] text-gray-600 font-mono">
                      {stepOnly ? 'working…' : `${Math.round(pct)}% complete`}
                      {elapsedLabel && <span className="text-gray-700"> · {elapsedLabel} elapsed</span>}
                    </p>
                    <p className="text-[10px] text-gray-600 mt-4">
                      Running on the server — safe to close this tab or refresh.
                    </p>
                  </div>
                );
              })()}

              {importStatus === 'done' && (
                <div className="text-center">
                  <CheckCircle2 className="w-14 h-14 text-[#3ecf8e] mx-auto mb-4" />
                  <p className="text-xl font-bold text-white mb-2">Import Complete!</p>

                  {/* Stats grid */}
                  <div className={`grid ${importResult.updated > 0 ? 'grid-cols-4' : 'grid-cols-3'} gap-4 mb-6 max-w-lg mx-auto`}>
                    <div className="bg-[#1c1c1c] border border-[#2e2e2e] rounded-xl p-4">
                      <p className="text-2xl font-bold text-[#3ecf8e]">{importResult.inserted.toLocaleString()}</p>
                      <p className="text-[10px] text-gray-500 uppercase tracking-wider font-bold mt-1">Imported</p>
                    </div>
                    {importResult.updated > 0 && (
                      <div className="bg-[#1c1c1c] border border-[#2e2e2e] rounded-xl p-4">
                        <p className="text-2xl font-bold text-blue-400">{importResult.updated.toLocaleString()}</p>
                        <p className="text-[10px] text-gray-500 uppercase tracking-wider font-bold mt-1">Updated</p>
                      </div>
                    )}
                    <div className="bg-[#1c1c1c] border border-[#2e2e2e] rounded-xl p-4">
                      <p className="text-2xl font-bold text-amber-400">{importResult.duplicates.toLocaleString()}</p>
                      <p className="text-[10px] text-gray-500 uppercase tracking-wider font-bold mt-1">Duplicates</p>
                    </div>
                    <div className="bg-[#1c1c1c] border border-[#2e2e2e] rounded-xl p-4">
                      <p className="text-2xl font-bold text-gray-600">{importResult.failed.toLocaleString()}</p>
                      <p className="text-[10px] text-gray-500 uppercase tracking-wider font-bold mt-1">Failed</p>
                      {importResult.failed > 0 && (
                        <button
                          onClick={() => setShowFailedModal(true)}
                          className="text-[9px] text-[#3ecf8e] hover:underline mt-1 cursor-pointer"
                        >
                          View details
                        </button>
                      )}
                    </div>
                  </div>

                  <div className="flex items-center justify-center gap-4">
                    <button
                      onClick={() => resetWizard()}
                      className="flex items-center gap-2 px-4 py-2.5 text-gray-400 hover:text-white border border-[#2e2e2e] rounded-lg text-xs font-bold hover:bg-[#2e2e2e] transition-colors"
                    >
                      <Upload className="w-3.5 h-3.5" /> Import Another
                    </button>
                    <button
                      onClick={onComplete}
                      className="flex items-center gap-2 px-6 py-2.5 bg-[#3ecf8e] text-black rounded-lg text-xs font-bold hover:bg-[#2fb37a] shadow-lg shadow-[#3ecf8e]/20 transition-all"
                    >
                      Go to Contacts <ArrowRight className="w-3.5 h-3.5" />
                    </button>
                  </div>
                </div>
              )}

              {importStatus === 'error' && (
                <div className="text-center">
                  <AlertCircle className="w-14 h-14 text-amber-400 mx-auto mb-4" />
                  <p className="text-xl font-bold text-white mb-2">Import Completed with Errors</p>

                  {/* Stats grid */}
                  <div className={`grid ${importResult.updated > 0 ? 'grid-cols-4' : 'grid-cols-3'} gap-4 mb-4 max-w-lg mx-auto`}>
                    <div className="bg-[#1c1c1c] border border-[#2e2e2e] rounded-xl p-4">
                      <p className="text-2xl font-bold text-[#3ecf8e]">{importResult.inserted.toLocaleString()}</p>
                      <p className="text-[10px] text-gray-500 uppercase tracking-wider font-bold mt-1">Imported</p>
                    </div>
                    {importResult.updated > 0 && (
                      <div className="bg-[#1c1c1c] border border-[#2e2e2e] rounded-xl p-4">
                        <p className="text-2xl font-bold text-blue-400">{importResult.updated.toLocaleString()}</p>
                        <p className="text-[10px] text-gray-500 uppercase tracking-wider font-bold mt-1">Updated</p>
                      </div>
                    )}
                    <div className="bg-[#1c1c1c] border border-[#2e2e2e] rounded-xl p-4">
                      <p className="text-2xl font-bold text-amber-400">{importResult.duplicates.toLocaleString()}</p>
                      <p className="text-[10px] text-gray-500 uppercase tracking-wider font-bold mt-1">Duplicates</p>
                    </div>
                    <div className="bg-[#1c1c1c] border border-[#2e2e2e] rounded-xl p-4">
                      <p className="text-2xl font-bold text-rose-400">{importResult.failed.toLocaleString()}</p>
                      <p className="text-[10px] text-gray-500 uppercase tracking-wider font-bold mt-1">Failed</p>
                      {importResult.failedContacts.length > 0 && (
                        <button
                          onClick={() => setShowFailedModal(true)}
                          className="text-[9px] text-[#3ecf8e] hover:underline mt-1 cursor-pointer"
                        >
                          View details
                        </button>
                      )}
                    </div>
                  </div>

                  <div className="bg-rose-500/10 border border-rose-500/20 rounded-xl p-4 text-left max-h-[200px] overflow-y-auto custom-scrollbar mb-6">
                    {importResult.errors.map((err, i) => (
                      <p key={i} className="text-[11px] text-rose-300 py-1 border-b border-rose-500/10 last:border-0">{err}</p>
                    ))}
                  </div>
                  <div className="flex items-center justify-center gap-4">
                    <button
                      onClick={() => resetWizard()}
                      className="flex items-center gap-2 px-4 py-2.5 text-gray-400 hover:text-white border border-[#2e2e2e] rounded-lg text-xs font-bold hover:bg-[#2e2e2e] transition-colors"
                    >
                      <Upload className="w-3.5 h-3.5" /> Try Again
                    </button>
                    <button
                      onClick={onComplete}
                      className="flex items-center gap-2 px-6 py-2.5 bg-[#3ecf8e] text-black rounded-lg text-xs font-bold hover:bg-[#2fb37a] shadow-lg shadow-[#3ecf8e]/20 transition-all"
                    >
                      Go to Contacts <ArrowRight className="w-3.5 h-3.5" />
                    </button>
                  </div>
                </div>
              )}
            </div>
          </div>
        )}
      </div>

      {/* Import History — same list view as the Contacts page.
          Wider than the upload card above so list names don't wrap to
          three lines on the longer "Ampleleads, Apr 1 2026, Professional
          Training, 100 - 250 employees, US"-style entries. */}
      <div className="max-w-7xl mx-auto mt-8">
        <div className="bg-[#0e0e0e] border border-[#2e2e2e] rounded-xl overflow-hidden">
          <div className="px-5 py-3 border-b border-[#2e2e2e] flex items-center gap-2">
            <Clock className="w-4 h-4 text-[#3ecf8e]" />
            <span className="text-xs font-bold text-gray-300 uppercase tracking-widest">Import History</span>
            {importLists.length > 0 && (
              <span className="text-[10px] text-gray-600 ml-auto">{importLists.length} {importLists.length === 1 ? 'list' : 'lists'}</span>
            )}
          </div>
          <ImportedListsTable
            lists={importLists}
            loading={importListsLoading}
            statsLoading={importListsStatsLoading}
            statsSource={listStatsSource}
            activeListFilter={activeListFilter}
            exportJobs={exportJobs}
            deleteJobs={deleteJobs}
            onOpenList={onOpenList}
            onEnrichList={onEnrichList}
            onControlList={onControlList}
            onStartExport={onStartExport}
            onClearExport={onClearExport}
            onRenameList={onRenameList}
            onDeleteList={onDeleteList}
            onClearDeleteJob={onClearDeleteJob}
            onSetListBucketed={onSetListBucketed}
            showAllListsRow={false}
          />
        </div>
      </div>

      {/* Failed Contacts Modal */}
      {showAllDuplicatesModal && (() => {
        // Where the duplicates already live. Comes from the server job's
        // cross_list_breakdown, so it names real lists rather than just
        // asserting "these exist somewhere".
        const breakdown: [string, number][] = Object.entries(job?.cross_list_breakdown || {})
          .map(([k, v]) => [k, Number(v) || 0] as [string, number])
          .sort((a, b) => b[1] - a[1]);
        const withinFile = Number(job?.within_file_dupes || 0);
        return (
          <div className="fixed inset-0 z-50 flex items-center justify-center bg-black/60 backdrop-blur-sm" onClick={() => setShowAllDuplicatesModal(false)}>
            <div className="bg-[#0e0e0e] border border-[#2e2e2e] rounded-2xl w-full max-w-lg flex flex-col shadow-2xl" onClick={e => e.stopPropagation()}>
              <div className="flex items-start gap-3 px-6 py-4 border-b border-[#2e2e2e]">
                <CheckCircle2 className="w-5 h-5 text-amber-400 shrink-0 mt-0.5" />
                <div>
                  <h3 className="text-sm font-bold text-white">Nothing new was added</h3>
                  <p className="text-[11px] text-gray-500 mt-0.5">
                    The import ran fine — every contact in this file is already in your database.
                  </p>
                </div>
              </div>

              <div className="px-6 py-4 space-y-3 max-h-[55vh] overflow-y-auto custom-scrollbar">
                <div className="grid grid-cols-3 gap-3">
                  <div className="bg-[#1c1c1c] border border-[#2e2e2e] rounded-xl p-3 text-center">
                    <p className="text-xl font-bold text-gray-500">0</p>
                    <p className="text-[9px] text-gray-500 uppercase tracking-wider font-bold mt-1">New</p>
                  </div>
                  <div className="bg-[#1c1c1c] border border-[#2e2e2e] rounded-xl p-3 text-center">
                    <p className="text-xl font-bold text-amber-400">{importResult.duplicates.toLocaleString()}</p>
                    <p className="text-[9px] text-gray-500 uppercase tracking-wider font-bold mt-1">Duplicates</p>
                  </div>
                  <div className="bg-[#1c1c1c] border border-[#2e2e2e] rounded-xl p-3 text-center">
                    <p className="text-xl font-bold text-gray-600">{totalRows.toLocaleString()}</p>
                    <p className="text-[9px] text-gray-500 uppercase tracking-wider font-bold mt-1">Rows read</p>
                  </div>
                </div>

                {/* No list is created when nothing is added, so say so rather
                    than letting the user hunt for it in Import History. */}
                <p className="text-[11px] text-gray-500">
                  Because no contacts were added, <span className="text-gray-300 font-bold">no new list was created</span> —
                  that is why this import will not appear in Import History. Nothing was lost.
                </p>

                {withinFile > 0 && (
                  <p className="text-[11px] text-gray-500">
                    {withinFile.toLocaleString()} of them were repeated inside this file itself.
                  </p>
                )}

                {breakdown.length > 0 && (
                  <div>
                    <p className="text-[10px] text-gray-500 uppercase tracking-wider font-bold mb-2">Already filed under</p>
                    <div className="space-y-1">
                      {breakdown.slice(0, 8).map(([name, n]) => (
                        <div key={name} className="flex items-center justify-between gap-3 bg-[#1c1c1c] border border-[#2e2e2e] rounded-lg px-3 py-2">
                          <span className="text-[11px] text-gray-300 truncate">{name}</span>
                          <span className="text-[11px] font-mono text-amber-300 shrink-0">{n.toLocaleString()}</span>
                        </div>
                      ))}
                      {breakdown.length > 8 && (
                        <p className="text-[10px] text-gray-600 pt-1">+{breakdown.length - 8} more list(s)</p>
                      )}
                    </div>
                  </div>
                )}
              </div>

              <div className="flex items-center justify-end px-6 py-4 border-t border-[#2e2e2e]">
                <button
                  onClick={() => setShowAllDuplicatesModal(false)}
                  className="px-4 py-2 rounded-lg text-xs font-bold bg-[#3ecf8e] text-black hover:bg-[#35b87d] transition-colors"
                >
                  Got it
                </button>
              </div>
            </div>
          </div>
        );
      })()}

      {showListNameWarning && (
        <div className="fixed inset-0 z-50 flex items-center justify-center bg-black/60 backdrop-blur-sm" onClick={() => setShowListNameWarning(false)}>
          <div className="bg-[#0e0e0e] border border-[#2e2e2e] rounded-2xl w-full max-w-md flex flex-col shadow-2xl" onClick={e => e.stopPropagation()}>
            <div className="flex items-start gap-3 px-6 py-4 border-b border-[#2e2e2e]">
              <AlertCircle className="w-5 h-5 text-amber-400 shrink-0 mt-0.5" />
              <div>
                <h3 className="text-sm font-bold text-white">Where should these contacts be filed?</h3>
                <p className="text-[11px] text-gray-500 mt-0.5">
                  You left the list name blank, so the name will come from your CSV — not from you.
                </p>
              </div>
            </div>

            <div className="px-6 py-4 space-y-3">
              <div className="bg-[#1c1c1c] border border-[#2e2e2e] rounded-xl px-4 py-3">
                <p className="text-[10px] text-gray-500 uppercase tracking-wider font-bold">Will be filed under</p>
                <p className="text-sm font-bold text-amber-300 mt-1 break-all">{csvListNameValue}</p>
                <p className="text-[10px] text-gray-600 mt-1">
                  from the <span className="font-mono text-gray-400">{csvListNameHeader}</span> column
                </p>
              </div>
              <p className="text-[11px] text-gray-500">
                {csvListNameExisting
                  ? `That list already exists with ${(csvListNameExisting.contact_count ?? 0).toLocaleString()} contacts — these rows will be added to it.`
                  : `No list with that name exists yet, so it will be created.`}
              </p>
              <p className="text-[11px] text-gray-500">
                This is only about which list the contacts are filed under — it is not a duplicate check.
                If it isn't what you expected, go back and type a name; it overrides the column for every row.
              </p>
            </div>

            <div className="flex items-center justify-end gap-2 px-6 py-4 border-t border-[#2e2e2e]">
              <button
                onClick={() => setShowListNameWarning(false)}
                className="px-4 py-2 rounded-lg text-xs font-bold bg-[#1c1c1c] border border-[#2e2e2e] text-gray-300 hover:border-gray-500 transition-colors"
              >
                Go back &amp; name it
              </button>
              <button
                onClick={() => { setShowListNameWarning(false); runGatesFrom(1); }}
                className="px-4 py-2 rounded-lg text-xs font-bold bg-[#3ecf8e] text-black hover:bg-[#35b87d] transition-colors"
              >
                Use "{csvListNameValue.length > 24 ? csvListNameValue.slice(0, 24) + '…' : csvListNameValue}"
              </button>
            </div>
          </div>
        </div>
      )}

      {showDateWarning && (
        <div className="fixed inset-0 z-50 flex items-center justify-center bg-black/60 backdrop-blur-sm" onClick={() => setShowDateWarning(false)}>
          <div className="bg-[#0e0e0e] border border-[#2e2e2e] rounded-2xl w-full max-w-md flex flex-col shadow-2xl" onClick={e => e.stopPropagation()}>
            <div className="flex items-start gap-3 px-6 py-4 border-b border-[#2e2e2e]">
              <AlertCircle className="w-5 h-5 text-red-400 shrink-0 mt-0.5" />
              <div>
                <h3 className="text-sm font-bold text-white">Your spreadsheet turned these into dates</h3>
                <p className="text-[11px] text-gray-500 mt-0.5">
                  Excel and Google Sheets read an employee range like <span className="font-mono text-gray-400">10-19</span> as a date and rewrite it. The damage is already in the file — importing stores it as-is.
                </p>
              </div>
            </div>

            <div className="px-6 py-4 space-y-3 max-h-[40vh] overflow-y-auto custom-scrollbar">
              {dateMangledColumns.map(({ header, target, stat }) => (
                <div key={header} className="bg-[#1c1c1c] border border-[#2e2e2e] rounded-xl px-4 py-3">
                  <p className="text-[10px] text-gray-500 uppercase tracking-wider font-bold">
                    <span className="font-mono text-gray-400">{header}</span> → {target}
                  </p>
                  <p className="text-sm font-bold text-red-300 mt-1 break-all">
                    {stat!.examples.join('  ·  ')}
                  </p>
                  <p className="text-[10px] text-gray-600 mt-1">
                    {stat!.dateLike.toLocaleString()} of {stat!.sampled.toLocaleString()} sampled rows
                    {stat!.dateLike === stat!.sampled ? ' — the whole column' : ''}
                  </p>
                </div>
              ))}
              <p className="text-[11px] text-gray-500">
                Fix it at the source: re-export from ZoomInfo/Apollo and open the CSV with the affected column set to <span className="text-gray-300">Text</span> (Sheets: File → Import → "Convert text to numbers and dates" off), or don't open it in a spreadsheet at all.
              </p>
            </div>

            <div className="flex items-center justify-end gap-2 px-6 py-4 border-t border-[#2e2e2e]">
              <button
                onClick={() => { setShowDateWarning(false); runGatesFrom(2); }}
                className="px-4 py-2 rounded-lg text-xs font-bold bg-[#1c1c1c] border border-[#2e2e2e] text-gray-400 hover:border-gray-500 transition-colors"
              >
                Import anyway
              </button>
              <button
                onClick={() => setShowDateWarning(false)}
                className="px-4 py-2 rounded-lg text-xs font-bold bg-[#3ecf8e] text-black hover:bg-[#35b87d] transition-colors"
              >
                Go back &amp; fix the CSV
              </button>
            </div>
          </div>
        </div>
      )}

      {showMappingWarning && (
        <div className="fixed inset-0 z-50 flex items-center justify-center bg-black/60 backdrop-blur-sm" onClick={() => setShowMappingWarning(false)}>
          <div className="bg-[#0e0e0e] border border-[#2e2e2e] rounded-2xl w-full max-w-md flex flex-col shadow-2xl" onClick={e => e.stopPropagation()}>
            {/* Modal Header */}
            <div className="flex items-start gap-3 px-6 py-4 border-b border-[#2e2e2e]">
              <AlertCircle className="w-5 h-5 text-amber-400 shrink-0 mt-0.5" />
              <div>
                <h3 className="text-sm font-bold text-white">Some fields aren't mapped</h3>
                <p className="text-[11px] text-gray-500 mt-0.5">
                  You didn't map these columns. Import will still run — the fields just stay empty. Want to go back and map them?
                </p>
              </div>
            </div>

            {/* Modal Body — the unmapped field list */}
            <div className="px-6 py-4 max-h-[40vh] overflow-y-auto custom-scrollbar">
              <div className="flex flex-wrap gap-2">
                {unmappedFields.map(f => (
                  <span
                    key={f.key}
                    title={f.description}
                    className="px-2.5 py-1 bg-[#1c1c1c] border border-[#2e2e2e] rounded-lg text-[11px] font-mono text-amber-300"
                  >
                    {f.label}
                  </span>
                ))}
              </div>
            </div>

            {/* Modal Footer */}
            <div className="px-6 py-3 border-t border-[#2e2e2e] flex justify-end gap-2">
              <button
                onClick={() => setShowMappingWarning(false)}
                className="px-4 py-2 bg-[#2e2e2e] text-gray-300 rounded-lg text-xs font-bold hover:bg-[#3e3e3e] transition-colors"
              >
                Go back &amp; map
              </button>
              <button
                onClick={() => { setShowMappingWarning(false); startImport(); }}
                className="px-4 py-2 bg-[#3ecf8e] text-black rounded-lg text-xs font-bold hover:bg-[#2fb37a] transition-colors"
              >
                Import anyway
              </button>
            </div>
          </div>
        </div>
      )}

      {showFailedModal && (
        <div className="fixed inset-0 z-50 flex items-center justify-center bg-black/60 backdrop-blur-sm" onClick={() => setShowFailedModal(false)}>
          <div className="bg-[#0e0e0e] border border-[#2e2e2e] rounded-2xl w-full max-w-2xl max-h-[80vh] flex flex-col shadow-2xl" onClick={e => e.stopPropagation()}>
            {/* Modal Header */}
            <div className="flex items-center justify-between px-6 py-4 border-b border-[#2e2e2e]">
              <div>
                <h3 className="text-sm font-bold text-white">Failed Contacts</h3>
                <p className="text-[10px] text-gray-500 mt-0.5">
                  {importResult.failed.toLocaleString()} contacts skipped
                  {importResult.failed > importResult.failedContacts.length && ` — showing first ${importResult.failedContacts.length.toLocaleString()}`}
                </p>
              </div>
              <button
                onClick={() => setShowFailedModal(false)}
                className="text-gray-500 hover:text-white text-lg font-bold w-8 h-8 flex items-center justify-center rounded-lg hover:bg-[#2e2e2e] transition-colors"
              >
                ×
              </button>
            </div>

            {/* Modal Body */}
            <div className="flex-1 overflow-y-auto custom-scrollbar">
              <table className="w-full text-[11px]">
                <thead className="sticky top-0 bg-[#0e0e0e]">
                  <tr className="border-b border-[#2e2e2e]">
                    <th className="px-6 py-2.5 text-left text-[9px] font-bold text-gray-500 uppercase tracking-wider w-12">#</th>
                    <th className="px-4 py-2.5 text-left text-[9px] font-bold text-gray-500 uppercase tracking-wider">Email</th>
                    <th className="px-4 py-2.5 text-left text-[9px] font-bold text-gray-500 uppercase tracking-wider">Reason</th>
                  </tr>
                </thead>
                <tbody className="divide-y divide-[#2e2e2e]">
                  {importResult.failedContacts.map((fc, i) => (
                    <tr key={i} className="hover:bg-white/[0.02]">
                      <td className="px-6 py-2.5 text-gray-600 font-mono">{fc.row}</td>
                      <td className="px-4 py-2.5 text-gray-300 font-mono">{fc.email}</td>
                      <td className="px-4 py-2.5 text-rose-400">{fc.reason}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>

            {/* Modal Footer */}
            <div className="px-6 py-3 border-t border-[#2e2e2e] flex justify-end">
              <button
                onClick={() => setShowFailedModal(false)}
                className="px-4 py-2 bg-[#2e2e2e] text-gray-300 rounded-lg text-xs font-bold hover:bg-[#3e3e3e] transition-colors"
              >
                Close
              </button>
            </div>
          </div>
        </div>
      )}
    </div>
  );
}

