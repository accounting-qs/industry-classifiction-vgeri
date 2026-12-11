/**
 * Connectors — runtime-configurable secrets and integrations.
 *
 * Today: Anthropic API key (used by Phase 1a discovery in the Bucketing
 * feature). Stored server-side in app_settings; the server never echoes the
 * full value back, only a masked preview ("sk-ant-…wxyz") so the UI can
 * confirm a key is configured without exposing it.
 */

import React, { useEffect, useState } from 'react';
import { Loader2, AlertCircle, CheckCircle2, X, KeyRound, Trash2, Save, ExternalLink, Copy, Bot, Pencil, Plus } from 'lucide-react';

interface AnthropicStatus {
  configured: boolean;
  source: 'app_settings' | 'env' | 'none';
  masked: string | null;
}

export function ConnectorsTab() {
  const [status, setStatus] = useState<AnthropicStatus | null>(null);
  const [keyInput, setKeyInput] = useState('');
  const [saving, setSaving] = useState(false);
  const [removing, setRemoving] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [success, setSuccess] = useState<string | null>(null);

  const refresh = async () => {
    try {
      const res = await fetch('/api/settings/anthropic-key');
      const data = await res.json();
      setStatus(data);
    } catch (e: any) {
      setError(e.message);
    }
  };

  useEffect(() => { refresh(); }, []);

  const save = async () => {
    setError(null); setSuccess(null);
    if (!keyInput.trim()) { setError('Paste a key first'); return; }
    setSaving(true);
    try {
      const res = await fetch('/api/settings/anthropic-key', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ key: keyInput.trim() })
      });
      const data = await res.json();
      if (!res.ok) throw new Error(data.error || `Failed (${res.status})`);
      setKeyInput('');
      setSuccess('Anthropic key saved. Phase 1a will now use Claude Sonnet.');
      await refresh();
    } catch (e: any) {
      setError(e.message);
    } finally {
      setSaving(false);
    }
  };

  const remove = async () => {
    if (!confirm('Remove the Anthropic API key? Phase 1a will fall back to gpt-4.1.')) return;
    setError(null); setSuccess(null);
    setRemoving(true);
    try {
      const res = await fetch('/api/settings/anthropic-key', { method: 'DELETE' });
      if (!res.ok) {
        const data = await res.json().catch(() => ({}));
        throw new Error(data.error || `Failed (${res.status})`);
      }
      setSuccess('Anthropic key removed.');
      await refresh();
    } catch (e: any) {
      setError(e.message);
    } finally {
      setRemoving(false);
    }
  };

  return (
    <div className="flex-1 overflow-y-auto custom-scrollbar p-6 bg-[#1c1c1c] text-[#ededed]">
      <div className="max-w-3xl mx-auto">
        <div className="mb-6">
          <h2 className="text-lg font-bold text-white flex items-center gap-2">
            <KeyRound className="w-5 h-5 text-[#3ecf8e]" /> Connectors
          </h2>
          <p className="text-xs text-gray-500 mt-1">
            Runtime-configurable secrets and integrations. Stored server-side, never echoed back in full.
          </p>
        </div>

        {error && (
          <div className="mb-4 px-4 py-2.5 bg-red-500/10 border border-red-500/30 rounded text-red-400 text-xs flex items-start gap-2">
            <AlertCircle className="w-3.5 h-3.5 shrink-0 mt-0.5" />
            <span className="flex-1">{error}</span>
            <button onClick={() => setError(null)} className="text-red-400 hover:text-white"><X className="w-3 h-3" /></button>
          </div>
        )}
        {success && (
          <div className="mb-4 px-4 py-2.5 bg-[#3ecf8e]/10 border border-[#3ecf8e]/30 rounded text-[#3ecf8e] text-xs flex items-start gap-2">
            <CheckCircle2 className="w-3.5 h-3.5 shrink-0 mt-0.5" />
            <span className="flex-1">{success}</span>
            <button onClick={() => setSuccess(null)} className="text-[#3ecf8e] hover:text-white"><X className="w-3 h-3" /></button>
          </div>
        )}

        <AgentApiKeyCard />

        <div className="border border-[#2e2e2e] rounded-xl bg-[#0e0e0e] overflow-hidden">
          <div className="px-5 py-4 border-b border-[#2e2e2e]">
            <div className="flex items-center justify-between">
              <div>
                <h3 className="text-sm font-bold text-white flex items-center gap-2">
                  Anthropic Claude
                  {status?.configured && (
                    <span className="text-[10px] font-bold text-[#3ecf8e] bg-[#3ecf8e]/10 border border-[#3ecf8e]/30 px-2 py-0.5 rounded">CONFIGURED</span>
                  )}
                </h3>
                <p className="text-[11px] text-gray-500 mt-0.5">
                  Powers Phase 1a bucket discovery (Claude Sonnet 4.6). If unset, Phase 1a falls back to gpt-4.1 transparently.
                </p>
              </div>
              <a
                href="https://console.anthropic.com/settings/keys"
                target="_blank"
                rel="noopener noreferrer"
                className="text-[11px] text-gray-400 hover:text-[#3ecf8e] flex items-center gap-1"
              >
                Get a key <ExternalLink className="w-3 h-3" />
              </a>
            </div>
          </div>

          <div className="px-5 py-4 space-y-3">
            {status === null ? (
              <div className="text-xs text-gray-500 flex items-center gap-2">
                <Loader2 className="w-3 h-3 animate-spin" /> Checking status…
              </div>
            ) : status.configured ? (
              <div className="space-y-3">
                <div className="flex items-center justify-between bg-[#1c1c1c] border border-[#2e2e2e] rounded px-3 py-2">
                  <div>
                    <div className="text-[10px] font-bold text-gray-500 uppercase tracking-widest mb-0.5">Current key</div>
                    <div className="font-mono text-sm text-gray-200">{status.masked}</div>
                  </div>
                  <span className="text-[10px] font-bold text-gray-500 uppercase">
                    Source: {status.source === 'app_settings' ? 'Connectors' : 'Environment'}
                  </span>
                </div>
                <div>
                  <div className="text-[10px] font-bold text-gray-500 uppercase tracking-widest mb-1">Replace key</div>
                  <div className="flex gap-2">
                    <input
                      type="password"
                      value={keyInput}
                      onChange={e => setKeyInput(e.target.value)}
                      placeholder="sk-ant-…"
                      className="flex-1 px-3 py-2 bg-[#1c1c1c] border border-[#2e2e2e] rounded text-xs font-mono text-white placeholder-gray-600 focus:outline-none focus:border-[#3ecf8e]"
                    />
                    <button
                      onClick={save}
                      disabled={saving || !keyInput.trim()}
                      className="px-3 py-2 rounded text-xs font-bold bg-[#3ecf8e] text-black hover:bg-[#2fb37a] disabled:opacity-50 flex items-center gap-1"
                    >
                      {saving ? <Loader2 className="w-3 h-3 animate-spin" /> : <Save className="w-3 h-3" />}
                      Replace
                    </button>
                    <button
                      onClick={remove}
                      disabled={removing || status.source !== 'app_settings'}
                      title={status.source !== 'app_settings' ? 'Env-sourced keys are managed in your hosting environment, not here.' : 'Remove the saved key'}
                      className="px-3 py-2 rounded text-xs font-bold bg-[#1c1c1c] border border-[#2e2e2e] text-gray-400 hover:text-red-400 hover:border-red-500/40 disabled:opacity-50 flex items-center gap-1"
                    >
                      {removing ? <Loader2 className="w-3 h-3 animate-spin" /> : <Trash2 className="w-3 h-3" />}
                      Remove
                    </button>
                  </div>
                </div>
              </div>
            ) : (
              <div>
                <div className="text-[10px] font-bold text-gray-500 uppercase tracking-widest mb-1">Anthropic API Key</div>
                <div className="flex gap-2">
                  <input
                    type="password"
                    value={keyInput}
                    onChange={e => setKeyInput(e.target.value)}
                    placeholder="sk-ant-…"
                    className="flex-1 px-3 py-2 bg-[#1c1c1c] border border-[#2e2e2e] rounded text-xs font-mono text-white placeholder-gray-600 focus:outline-none focus:border-[#3ecf8e]"
                  />
                  <button
                    onClick={save}
                    disabled={saving || !keyInput.trim()}
                    className="px-3 py-2 rounded text-xs font-bold bg-[#3ecf8e] text-black hover:bg-[#2fb37a] disabled:opacity-50 flex items-center gap-1"
                  >
                    {saving ? <Loader2 className="w-3 h-3 animate-spin" /> : <Save className="w-3 h-3" />}
                    Save
                  </button>
                </div>
                <p className="text-[10px] text-gray-600 mt-2 italic">
                  Without a key, Phase 1a uses gpt-4.1 — still functional, marginally lower quality than Sonnet on this kind of multi-section structured analysis.
                </p>
              </div>
            )}
          </div>
        </div>

        <div className="mt-6 border border-[#2e2e2e] rounded-xl bg-[#0e0e0e] overflow-hidden opacity-60">
          <div className="px-5 py-4 border-b border-[#2e2e2e]">
            <h3 className="text-sm font-bold text-white">OpenAI</h3>
            <p className="text-[11px] text-gray-500 mt-0.5">
              Powers enrichment, Phase 1b matching, embeddings. Set via environment variable; not editable here.
            </p>
          </div>
          <div className="px-5 py-3 text-[11px] text-gray-500">
            Configured via <code className="bg-[#1c1c1c] px-1 rounded text-[10px]">OPENAI_API_KEY</code> env var.
          </div>
        </div>

        <div className="mt-6 border border-[#2e2e2e] rounded-xl bg-[#0e0e0e] overflow-hidden opacity-60">
          <div className="px-5 py-4 border-b border-[#2e2e2e]">
            <h3 className="text-sm font-bold text-white">Supabase</h3>
            <p className="text-[11px] text-gray-500 mt-0.5">
              Database + persistence. Set via environment variable.
            </p>
          </div>
          <div className="px-5 py-3 text-[11px] text-gray-500">
            Configured via <code className="bg-[#1c1c1c] px-1 rounded text-[10px]">SUPABASE_URL</code> and <code className="bg-[#1c1c1c] px-1 rounded text-[10px]">SUPABASE_SERVICE_ROLE_KEY</code>.
          </div>
        </div>
      </div>
    </div>
  );
}

interface AgentKeyInfo {
  id: string;
  name: string;
  hint: string;
  created_at: string | null;
  source: 'app_settings' | 'env';
}

const KEY_PLACEHOLDER = '<paste the API key here>';

const fillGuide = (template: string, baseUrl: string, key: string) =>
  template.split('{{BASE_URL}}').join(baseUrl).split('{{API_KEY}}').join(key);

const formatMade = (iso: string | null) =>
  iso ? `made ${new Date(iso).toLocaleDateString(undefined, { day: 'numeric', month: 'short', year: 'numeric' })}` : 'made before keys had names';

// API keys for outside agents (bots, other apps) to read the /api/v1
// numbers and the MCP endpoint. One key per bot, so each can be removed on
// its own. The server keeps only hashes, so a key is shown once.
function AgentApiKeyCard() {
  const [keys, setKeys] = useState<AgentKeyInfo[] | null>(null);
  const [guideTemplate, setGuideTemplate] = useState('');
  const [newKey, setNewKey] = useState<{ key: string; name: string } | null>(null);
  const [nameInput, setNameInput] = useState('');
  const [editing, setEditing] = useState<{ id: string; name: string } | null>(null);
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [copied, setCopied] = useState<string | null>(null);
  const origin = typeof window !== 'undefined' ? window.location.origin : '';
  const baseUrl = `${origin}/api/v1`;

  const call = async (url: string, init?: RequestInit) => {
    const res = await fetch(url, init);
    const data = await res.json().catch(() => ({}));
    if (!res.ok) throw new Error(data.error || `Failed (${res.status})`);
    return data;
  };

  const refresh = async () => {
    try {
      const data = await call('/api/settings/agent-api-keys');
      setKeys(data.keys);
      setGuideTemplate(data.setup_guide_template || '');
    } catch (e: any) {
      setError(e.message);
    }
  };
  useEffect(() => { refresh(); }, []);

  const run = async (fn: () => Promise<void>) => {
    setError(null); setBusy(true);
    try { await fn(); } catch (e: any) { setError(e.message); } finally { setBusy(false); }
  };

  const create = () => run(async () => {
    const name = nameInput.trim();
    if (!name) throw new Error('Give the key a name first, e.g. the bot or app it is for.');
    const data = await call('/api/settings/agent-api-keys', {
      method: 'POST', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ name }),
    });
    setNewKey({ key: data.key, name: data.info.name });
    setNameInput('');
    await refresh();
  });

  const saveName = () => run(async () => {
    if (!editing) return;
    const data = await call(`/api/settings/agent-api-keys/${encodeURIComponent(editing.id)}`, {
      method: 'PATCH', headers: { 'Content-Type': 'application/json' }, body: JSON.stringify({ name: editing.name }),
    });
    setKeys(data.keys);
    setEditing(null);
  });

  const remove = (k: AgentKeyInfo) => {
    if (!confirm(`Remove the key "${k.name}"? Whatever uses it loses access right away. Other keys keep working.`)) return;
    run(async () => {
      const data = await call(`/api/settings/agent-api-keys/${encodeURIComponent(k.id)}`, { method: 'DELETE' });
      setKeys(data.keys);
    });
  };

  const copy = async (label: string, text: string) => {
    try {
      await navigator.clipboard.writeText(text);
      setCopied(label);
      setTimeout(() => setCopied(c => (c === label ? null : c)), 1500);
    } catch { /* clipboard blocked: the text is still selectable */ }
  };

  const CopyButton = ({ label, text, children, primary }: { label: string; text: string; children: React.ReactNode; primary?: boolean }) => (
    <button
      onClick={() => copy(label, text)}
      className={primary
        ? 'shrink-0 px-3 py-2 rounded text-xs font-bold bg-[#3ecf8e] text-black hover:bg-[#2fb37a] flex items-center gap-1'
        : 'shrink-0 px-2 py-1 rounded text-[11px] font-bold bg-[#0e0e0e] border border-[#2e2e2e] text-gray-300 hover:text-[#3ecf8e] flex items-center gap-1'}
    >
      {copied === label ? <CheckCircle2 className="w-3 h-3" /> : <Copy className="w-3 h-3" />}
      {copied === label ? 'Copied' : children}
    </button>
  );

  const CopyRow = ({ label, value, note }: { label: string; value: string; note?: string }) => (
    <div className="flex items-center justify-between gap-2 bg-[#1c1c1c] border border-[#2e2e2e] rounded px-3 py-2">
      <div className="min-w-0">
        <div className="text-[10px] font-bold text-gray-500 uppercase tracking-widest mb-0.5">
          {label}{note && <span className="normal-case tracking-normal font-normal text-gray-600"> · {note}</span>}
        </div>
        <div className="font-mono text-xs text-gray-200 break-all select-all">{value}</div>
      </div>
      <CopyButton label={label} text={value}>Copy</CopyButton>
    </div>
  );

  const hasKeys = !!keys && keys.length > 0;

  return (
    <div className="mb-6 border border-[#2e2e2e] rounded-xl bg-[#0e0e0e] overflow-hidden">
      <div className="px-5 py-4 border-b border-[#2e2e2e]">
        <h3 className="text-sm font-bold text-white flex items-center gap-2">
          <Bot className="w-4 h-4 text-[#3ecf8e]" /> Agent API
          {hasKeys && (
            <span className="text-[10px] font-bold text-[#3ecf8e] bg-[#3ecf8e]/10 border border-[#3ecf8e]/30 px-2 py-0.5 rounded">ON</span>
          )}
        </h3>
        <p className="text-[11px] text-gray-500 mt-0.5">
          Lets a bot read the numbers (enriched, waiting, bucketed, good vs General) and contacts. Read-only. Each bot or app gets its own key, never the team password.
        </p>
      </div>

      <div className="px-5 py-4 space-y-3">
        {error && (
          <div className="px-3 py-2 bg-red-500/10 border border-red-500/30 rounded text-red-400 text-xs flex items-start gap-2">
            <AlertCircle className="w-3.5 h-3.5 shrink-0 mt-0.5" />
            <span className="flex-1">{error}</span>
            <button onClick={() => setError(null)} className="text-red-400/70 hover:text-red-300"><X className="w-3 h-3" /></button>
          </div>
        )}

        <CopyRow label="MCP server URL" note="for AI apps that connect to MCP servers" value={`${baseUrl}/mcp`} />
        <CopyRow label="REST base URL" note="for scripts and plain HTTP calls" value={baseUrl} />

        {newKey && (
          <div className="border border-[#3ecf8e]/40 bg-[#3ecf8e]/5 rounded-lg p-3 space-y-2">
            <div className="text-xs font-bold text-white">New key for “{newKey.name}”</div>
            <div className="font-mono text-xs text-gray-200 break-all select-all bg-[#1c1c1c] border border-[#2e2e2e] rounded px-3 py-2">{newKey.key}</div>
            <div className="flex flex-wrap gap-2">
              <CopyButton label="new-key" text={newKey.key} primary>Copy key</CopyButton>
              <CopyButton label="new-guide" text={fillGuide(guideTemplate, baseUrl, newKey.key)} primary>Copy setup guide (with key)</CopyButton>
              <button
                onClick={() => setNewKey(null)}
                className="px-3 py-2 rounded text-xs font-bold bg-[#1c1c1c] border border-[#2e2e2e] text-gray-400 hover:text-white"
              >
                Done
              </button>
            </div>
            <p className="text-[11px] text-yellow-400/90">
              Shown once: copy it now. The setup guide has the key, both URLs and how to use them; paste it into the other AI agent. If the key gets lost, make a new one and remove this one.
            </p>
          </div>
        )}

        {keys === null ? (
          <div className="text-xs text-gray-500 flex items-center gap-2">
            <Loader2 className="w-3 h-3 animate-spin" /> Loading keys…
          </div>
        ) : (
          <div className="border border-[#2e2e2e] rounded-lg divide-y divide-[#2e2e2e]">
            {keys.length === 0 && (
              <div className="px-3 py-3 text-[11px] text-gray-400">No keys yet. The agent API is off until you make one.</div>
            )}
            {keys.map(k => (
              <div key={k.id} className="px-3 py-2.5 flex items-center justify-between gap-3">
                <div className="min-w-0 flex-1">
                  {editing?.id === k.id ? (
                    <input
                      autoFocus
                      value={editing.name}
                      maxLength={60}
                      onChange={e => setEditing({ id: k.id, name: e.target.value })}
                      onKeyDown={e => { if (e.key === 'Enter') saveName(); if (e.key === 'Escape') setEditing(null); }}
                      className="w-full max-w-xs bg-[#1c1c1c] border border-[#3ecf8e]/50 rounded px-2 py-1 text-xs text-white outline-none"
                    />
                  ) : (
                    <div className="text-xs font-bold text-white truncate">{k.name}</div>
                  )}
                  <div className="text-[11px] text-gray-500 mt-0.5">
                    <span className="font-mono text-gray-300">{k.hint}</span>
                    {' · '}
                    {k.source === 'env' ? 'set on the server, remove it there' : formatMade(k.created_at)}
                  </div>
                </div>
                <div className="flex gap-1.5 shrink-0">
                  {editing?.id === k.id ? (
                    <>
                      <button onClick={saveName} disabled={busy} className="px-2 py-1 rounded text-[11px] font-bold bg-[#3ecf8e] text-black hover:bg-[#2fb37a] disabled:opacity-50 flex items-center gap-1">
                        <Save className="w-3 h-3" /> Save
                      </button>
                      <button onClick={() => setEditing(null)} className="px-2 py-1 rounded text-[11px] font-bold bg-[#0e0e0e] border border-[#2e2e2e] text-gray-400 hover:text-white">
                        Cancel
                      </button>
                    </>
                  ) : (
                    <>
                      <span title="The key itself isn't stored, so the guide has a spot to paste it in">
                        <CopyButton label={`guide-${k.id}`} text={fillGuide(guideTemplate, baseUrl, KEY_PLACEHOLDER)}>Copy setup guide</CopyButton>
                      </span>
                      {k.source === 'app_settings' && (
                        <>
                          <button
                            onClick={() => setEditing({ id: k.id, name: k.name })}
                            disabled={busy}
                            className="px-2 py-1 rounded text-[11px] font-bold bg-[#0e0e0e] border border-[#2e2e2e] text-gray-300 hover:text-white disabled:opacity-50 flex items-center gap-1"
                          >
                            <Pencil className="w-3 h-3" /> Rename
                          </button>
                          <button
                            onClick={() => remove(k)}
                            disabled={busy}
                            className="px-2 py-1 rounded text-[11px] font-bold bg-[#0e0e0e] border border-[#2e2e2e] text-gray-400 hover:text-red-400 hover:border-red-500/40 disabled:opacity-50 flex items-center gap-1"
                          >
                            <Trash2 className="w-3 h-3" /> Remove
                          </button>
                        </>
                      )}
                    </>
                  )}
                </div>
              </div>
            ))}
          </div>
        )}

        <div className="flex items-center gap-2">
          <input
            value={nameInput}
            maxLength={60}
            onChange={e => setNameInput(e.target.value)}
            onKeyDown={e => { if (e.key === 'Enter' && !busy) create(); }}
            placeholder="Name for a new key, e.g. Claude desktop"
            className="flex-1 bg-[#1c1c1c] border border-[#2e2e2e] rounded px-3 py-2 text-xs text-white placeholder-gray-600 outline-none focus:border-[#3ecf8e]/50"
          />
          <button
            onClick={create}
            disabled={busy || !nameInput.trim()}
            className="px-3 py-2 rounded text-xs font-bold bg-[#3ecf8e] text-black hover:bg-[#2fb37a] disabled:opacity-50 flex items-center gap-1 shrink-0"
          >
            {busy ? <Loader2 className="w-3 h-3 animate-spin" /> : <Plus className="w-3 h-3" />}
            Make key
          </button>
        </div>

        <p className="text-[10px] text-gray-600">
          The bot sends its key as <code className="bg-[#1c1c1c] px-1 rounded">Authorization: Bearer &lt;key&gt;</code>. GET <code className="bg-[#1c1c1c] px-1 rounded">/api/v1</code> lists the endpoints.
        </p>
      </div>
    </div>
  );
}
