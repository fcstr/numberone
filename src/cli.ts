#!/usr/bin/env node
import { execFileSync } from 'node:child_process';
import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import {
  checkRemoteBridgeWhoami,
  listSavedBridgeCredentials,
  loginToRemoteBridge,
  logoutFromRemoteBridge,
  resolveStoredBridgeAuth
} from './bridge/credentials.js';
import {
  BridgeFleetFlowReport,
  RemoteBridgeDeduplicateReport,
  deduplicateRemoteBridge,
  verifyMultiProjectBridgeFlow
} from './bridge/remote-bridge-sync.js';
import { BRIDGE_TOPICS, BridgeEnvelope, BridgeTopic } from './bridge/types.js';
import { readLessonConsumerStatusFile } from './core/lesson-consumer.js';
import {
  addProfileCategory,
  listProfileTenants,
  removeProfileCategory,
  setProfileDefaultTenant,
  slugifyBridgeSlug,
  upsertProfileTenant
} from './core/tenant.js';
import { runInteractiveTenantWizard } from './core/tenant-wizard.js';
import {
  AgentKind,
  EVENT_TYPES,
  EventType,
  LESSON_SOURCE_KINDS,
  LESSON_TRIGGER_OUTCOMES,
  LESSON_TRIGGER_SURFACES,
  LessonSourceKind,
  LessonTriggerOutcome,
  LessonTriggerSurface,
  OfficerRole,
  TaskStreamKind,
  TaskStreamStatus
} from './core/types.js';
import { KnowledgeUpdateProposal } from './crew/types.js';
import { NumberOneMcpServer } from './harness/mcp-server.js';
import { NumberOneAgent } from './harness/number-one.js';
import { installHarnessShims } from './harness/shims.js';
import { HarnessHookEventName } from './harness/subprocess-bridge.js';
import {
  DEFAULT_GIT_STREAM_REF,
  DEFAULT_GIT_STREAM_REMOTE,
  validateGitRefName,
  validateGitRemoteName
} from './persistence/git-adapter.js';
import { GitHubIssueSyncMode } from './persistence/github-adapter.js';
import { atomicWriteFileSync, atomicWriteJsonSync, readTextFileSafe } from './utils/fs-helpers.js';
import { resolveScopedEnvVar } from './utils/http.js';
import { redactObjectDeep, redactSecrets } from './utils/redactor.js';
import { generateShellHook } from './watchers/command-runner.js';
import { isGitRepository, recordGitHookEvent, SupportedGitHook } from './watchers/git-hooks.js';

interface ParsedArgs {
  command: string;
  positionals: string[];
  flags: Record<string, string | boolean | string[]>;
  passthrough: string[];
}

const FORBIDDEN_FLAG_KEYS = new Set([
  '__proto__',
  'prototype',
  'constructor',
  'toString',
  'valueOf',
  'hasOwnProperty'
]);

const BOOLEAN_FLAGS = new Set([
  'json',
  'foreground',
  'no-hooks',
  'no-shims',
  'local-only',
  'dry-run',
  'allow-exec',
  'help',
  'version',
  'force',
  'overwrite',
  'record',
  'no-record',
  'no-bridge',
  'watch-releases',
  'no-release-watch',
  'no-live-feed',
  'allow-remote-bind',
  'allow-private-hosts',
  'direct',
  'once',
  'exclude-self',
  'include-prereleases',
  'interactive',
  'save-profile',
  'default-tenant',
  'default',
  'primary',
  'replace-categories',
  'no-push',
  'live-probe',
  'no-enrich',
  'stream-output',
  'no-stream-output',
  'intercept',
  'push-bridge',
  'inject-stdin',
  'with-hooks',
  'write',
  'git-stream',
  'no-git-push',
  'no-git-stream',
  'propagate-all',
  'save-global',
  'refresh-shims',
  'ingest',
  'no-auto-report',
  'no-lesson-consumer',
  'report',
  'verified-only'
]);

const VALID_EVENT_TYPE_SET = new Set<string>(EVENT_TYPES);
const VALID_GIT_HOOKS = new Set<string>(['post-commit', 'post-checkout', 'post-merge', 'pre-push']);
const VALID_GITHUB_ISSUE_MODES = new Set<string>(['issues-only', 'governance', 'all-legacy']);
const VALID_SEVERITIES = new Set<string>(['low', 'medium', 'high', 'critical']);
const VALID_DIRECTIVE_SEVERITIES = new Set<string>(['advisory', 'mandatory', 'blocking']);
const VALID_ISSUE_KINDS = new Set<string>([
  'bug',
  'crash',
  'story',
  'epic',
  'task',
  'debt',
  'security',
  'infra',
  'release'
]);
const VALID_PARTY_MODES = new Set<string>(['roundtable', 'specialist', 'auto-triage']);
const VALID_OFFICERS = new Set<string>(['engineering', 'security', 'bridge']);
const VALID_BRIDGE_TOPICS = new Set<string>(BRIDGE_TOPICS);
const VALID_RELEASE_CHANNELS = new Set<string>(['latest', 'next', 'beta', 'rc']);
const VALID_AGENT_KINDS = new Set<string>(['harness', 'subagent', 'chat', 'subprocess', 'worker', 'officer']);
const VALID_TASK_KINDS = new Set<string>(['subprocess', 'subagent', 'chat', 'command', 'workflow']);
const VALID_LESSON_SOURCES = new Set<string>(LESSON_SOURCE_KINDS);
const VALID_LESSON_SURFACES = new Set<string>(LESSON_TRIGGER_SURFACES);
const VALID_LESSON_OUTCOMES = new Set<string>(LESSON_TRIGGER_OUTCOMES);
const VALID_HOOK_EVENTS = new Set<string>([
  'session-start',
  'chat-start',
  'subagent-start',
  'subprocess-start',
  'task-progress',
  'subagent-stop',
  'subprocess-end',
  'task-completed',
  'session-end'
]);

async function readOptionalStdinJson(maxBytes = 256_000): Promise<Record<string, unknown> | undefined> {
  if (process.stdin.isTTY) return undefined;
  return await new Promise<Record<string, unknown> | undefined>((resolve) => {
    const chunks: Buffer[] = [];
    let total = 0;
    let settled = false;
    const finish = (val: Record<string, unknown> | undefined) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      process.stdin.removeListener('data', onData);
      process.stdin.removeListener('end', onEnd);
      process.stdin.removeListener('error', onErr);
      resolve(val);
    };
    const timer = setTimeout(() => finish(undefined), 150);
    timer.unref();
    const onData = (chunk: Buffer | string) => {
      const buf = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk, 'utf8');
      total += buf.length;
      if (total > maxBytes) {
        finish(undefined);
        return;
      }
      chunks.push(buf);
    };
    const onEnd = () => {
      const text = Buffer.concat(chunks, total).toString('utf8').trim();
      if (!text) {
        finish(undefined);
        return;
      }
      try {
        const parsed = JSON.parse(text) as unknown;
        if (parsed && typeof parsed === 'object' && !Array.isArray(parsed)) {
          finish(parsed as Record<string, unknown>);
          return;
        }
      } catch {
        // ignore non-JSON stdin
      }
      finish(undefined);
    };
    const onErr = () => finish(undefined);
    process.stdin.on('data', onData);
    process.stdin.once('end', onEnd);
    process.stdin.once('error', onErr);
    process.stdin.resume();
  });
}

class CliInputError extends Error {
  constructor(message: string) {
    super(message);
    this.name = 'CliInputError';
  }
}

function getPackageVersion(): string {
  try {
    const raw = fs.readFileSync(new URL('../package.json', import.meta.url), 'utf8');
    const parsed = JSON.parse(raw) as { version?: unknown };
    if (typeof parsed.version === 'string' && parsed.version.trim()) {
      return parsed.version.trim();
    }
  } catch {
    // ignore
  }
  return '1.2.0';
}

function assertSafeFlagKey(key: string): void {
  if (!key || FORBIDDEN_FLAG_KEYS.has(key) || key.length > 64) {
    throw new CliInputError(`Rejected invalid or unsafe CLI flag name: "--${key}"`);
  }
}

function assertEnumFlag<T extends string>(
  raw: string | undefined,
  allowed: Set<string>,
  flagName: string,
  fallback: T
): T {
  if (raw === undefined) return fallback;
  if (!allowed.has(raw)) {
    throw new CliInputError(
      `Invalid value "${raw}" for --${flagName}. Allowed: ${Array.from(allowed).join(', ')}`
    );
  }
  return raw as T;
}

export function parseCliArgs(argv: string[]): ParsedArgs {
  const dashDashIdx = argv.indexOf('--');
  const mainArgs = dashDashIdx === -1 ? argv : argv.slice(0, dashDashIdx);
  const passthrough = dashDashIdx === -1 ? [] : argv.slice(dashDashIdx + 1);

  let command = '';
  const positionals: string[] = [];
  const flags = Object.create(null) as Record<string, string | boolean | string[]>;

  for (let i = 0; i < mainArgs.length; i++) {
    const tok = mainArgs[i]!;
    if (tok === '-h') {
      flags.help = true;
      continue;
    }
    if (tok === '-v' || tok === '-V') {
      flags.version = true;
      continue;
    }
    if (tok === '-i') {
      flags.interactive = true;
      continue;
    }
    if (tok.startsWith('--')) {
      const eqIdx = tok.indexOf('=');
      if (eqIdx !== -1) {
        const k = tok.slice(2, eqIdx);
        assertSafeFlagKey(k);
        const v = tok.slice(eqIdx + 1);
        const isBoolFlag = BOOLEAN_FLAGS.has(k) && !(k === 'version' && command === 'bridge');
        if (isBoolFlag) {
          flags[k] = v !== 'false' && v !== '0';
        } else {
          pushFlag(flags, k, v);
        }
      } else {
        const k = tok.slice(2);
        assertSafeFlagKey(k);
        const isBoolFlag = BOOLEAN_FLAGS.has(k) && !(k === 'version' && command === 'bridge');
        if (isBoolFlag) {
          flags[k] = true;
        } else {
          const next = mainArgs[i + 1];
          if (next !== undefined && !next.startsWith('--')) {
            pushFlag(flags, k, next);
            i++;
          } else {
            flags[k] = true;
          }
        }
      }
    } else if (!command) {
      command = tok;
    } else {
      positionals.push(tok);
    }
  }

  if (!command) {
    command = flags.version ? 'version' : 'help';
  }

  return { command, positionals, flags, passthrough };
}

function pushFlag(
  flags: Record<string, string | boolean | string[]>,
  key: string,
  val: string
): void {
  const existing = flags[key];
  if (existing === undefined) {
    flags[key] = val;
  } else if (Array.isArray(existing)) {
    existing.push(val);
  } else if (typeof existing === 'string') {
    flags[key] = [existing, val];
  } else {
    flags[key] = val;
  }
}

function flagStr(flags: ParsedArgs['flags'], key: string): string | undefined {
  const v = flags[key];
  if (typeof v === 'string') return v;
  if (Array.isArray(v)) return v[v.length - 1];
  return undefined;
}

function flagList(flags: ParsedArgs['flags'], key: string): string[] {
  const v = flags[key];
  if (Array.isArray(v)) return v.flatMap((x) => x.split(',').map((s) => s.trim()).filter(Boolean));
  if (typeof v === 'string') return v.split(',').map((s) => s.trim()).filter(Boolean);
  return [];
}

/**
 * Collects category specifications from `--categories a,b` and repeatable `--category spec`.
 * Preserves commas inside `slug:Name:Description` entries passed via `--category`.
 */
function collectCategorySpecs(flags: ParsedArgs['flags']): string[] {
  const out: string[] = [];
  const rawRepeated = flags.category;
  const repeatedItems = Array.isArray(rawRepeated)
    ? rawRepeated
    : typeof rawRepeated === 'string'
      ? [rawRepeated]
      : [];
  for (const item of repeatedItems) {
    const trimmed = item.trim();
    if (!trimmed) continue;
    if (trimmed.includes(':')) {
      out.push(trimmed);
    } else {
      for (const part of trimmed.split(',').map((s) => s.trim()).filter(Boolean)) {
        out.push(part);
      }
    }
  }
  for (const item of flagList(flags, 'categories')) {
    out.push(item);
  }
  return out;
}

function flagBool(flags: ParsedArgs['flags'], key: string): boolean {
  return flags[key] === true || flags[key] === 'true';
}

function parsePositiveIntFlag(raw: string | undefined, name: string): number | undefined {
  if (raw === undefined) return undefined;
  if (!/^\d+$/.test(raw)) {
    throw new CliInputError(`--${name} must be a positive integer (received: "${raw}")`);
  }
  const parsed = Number.parseInt(raw, 10);
  if (!Number.isSafeInteger(parsed) || parsed <= 0) {
    throw new CliInputError(`--${name} must be a positive integer (received: "${raw}")`);
  }
  return parsed;
}

function parseNonNegativeIntFlag(raw: string | undefined, name: string, fallback: number): number {
  if (raw === undefined) return fallback;
  if (!/^\d+$/.test(raw)) {
    throw new CliInputError(`--${name} must be a non-negative integer (received: "${raw}")`);
  }
  const parsed = Number.parseInt(raw, 10);
  if (!Number.isSafeInteger(parsed) || parsed < 0) {
    throw new CliInputError(`--${name} must be a non-negative integer (received: "${raw}")`);
  }
  return parsed;
}

function parsePlainJsonObject(
  raw: string,
  label: string,
  redact = true
): Record<string, unknown> {
  let parsed: unknown;
  try {
    parsed = JSON.parse(raw);
  } catch (err) {
    throw new CliInputError(
      `Invalid JSON for ${label}: ${err instanceof Error ? err.message : String(err)}`
    );
  }
  if (!parsed || typeof parsed !== 'object' || Array.isArray(parsed)) {
    throw new CliInputError(`${label} must be a JSON object.`);
  }
  return (redact ? redactObjectDeep(parsed) : parsed) as Record<string, unknown>;
}

function printOutput(data: unknown, asJson: boolean): void {
  if (asJson) {
    process.stdout.write(JSON.stringify(data, null, 2) + '\n');
  } else if (typeof data === 'string') {
    process.stdout.write(data + '\n');
  } else {
    process.stdout.write(JSON.stringify(data, null, 2) + '\n');
  }
}

function printError(message: string, asJson: boolean): void {
  const safe = redactSecrets(message).replace(/[\r\n\u2028\u2029]/g, ' ');
  if (asJson) {
    process.stderr.write(JSON.stringify({ error: safe }) + '\n');
  } else {
    process.stderr.write(safe + '\n');
  }
}

function requireInitialized(agent: NumberOneAgent, workspace: string, asJson: boolean): boolean {
  if (!agent.store.isInitialized()) {
    printError(`Number One is not attached to ${workspace}. Run: n1 attach`, asJson);
    return false;
  }
  return true;
}

function printHelp(): void {
  process.stdout.write(`
Number One (n1) v${getPackageVersion()} — Harness-Agnostic Event-Sourced Workspace Curator & Bridge Crew

USAGE:
  n1 <command> [options]

CORE WORKSPACE & STREAM COMMANDS:
  attach [path]          Attach Number One to a workspace (.numberone/, Git hooks, shims, Bridge manifest)
                         [--tenant <slug>] [--tenant-name "..."] [--categories a,b] [--category <spec>]
                         [--primary-category <slug>] [--owner <id>] [--bridge-url <url>]
                         [--save-profile] [--default-tenant] [--interactive|-i]
  init [path]            Alias for 'attach' (initialize workspace with Tenant & Categories for Bridge)
  status                 Show stream position, tenant/categories, watcher daemon, KPIs, and sync summary
  doctor                 Diagnose toolchain, stream integrity, Bridge manifest, daemon, and persistence
  watch [--foreground]   Watch workspace filesystem changes in real time (or 'watch stop')
  reconcile              Detect & record offline manual file edits since last projection
  exec [--timeout-ms N] -- <command> [args...]
                         Run a command with Number One enrichment, agent/task tracking & crash->fix lessons
  spawn [--agent ID] [--role R] [--task "..."] [--intercept] [--push-bridge] -- <cmd> [args...]
                         Spawn any subprocess enriched with Number One data, streaming task output to Bridge
  enrich [--intent "..."] [--paths a,b] [--format markdown|json|env] [--write]
                         Compile/materialize Number One context bundle to enrich any starting chat or subprocess
  agents [--status active|all] [--harness H] [--parent ID]
                         List tracked agents & subagents with parent-child lineage
  tasks [--status active|all] [--agent ID] [--parent ID]
                         List correlated subprocess & subagent task streams
  hook <env|dispatch|install> [options]
                         Export enrichment/interception env (eval "$(n1 hook env --intercept)"), dispatch
                         harness lifecycle hooks (Claude Code SessionStart/SubagentStart/SubagentStop), or install hooks
  replay [--until-seq N] Deterministically rebuild workspace state from atomic stream events
  documentary [--out F]  Generate chronological Workspace Documentary markdown
  whitepaper <init|sync|verify> [--config F] [--doc F] [--ledger F] [--dry-run]
                         Synchronize & cryptographically verify living whitepaper blocks & proof ledger
  verify [--local-only]  Verify cryptographic hash chain, fallback blobs, and remote mirrors

TENANT, CATEGORIES & BRIDGE AUTO-PROVISIONING:
  tenant show            Show workspace Tenant, Categories (Bridge Groups), and Bridge manifest status
  tenant set             Update workspace Tenant/Categories (--tenant, --categories, --primary-category, --owner)
  tenant create <slug>   Create/update reusable Tenant & Categories in ~/.numberone/profile.json [--default]
  tenant list            List saved profile Tenants and their Categories
  tenant use <slug>      Bind current workspace (or --default global profile) to a saved profile Tenant
  tenant manifest [--out F]
                         Print or export the canonical .numberone/bridge/manifest.json for NumberOne Bridge
  category list          List Categories (Bridge Groups) for the workspace (or --tenant <slug> in profile)
  category add <spec>    Add a Category (slug or slug:Name[:Description]) [--primary] [--save-profile]
  category remove <slug> Remove a Category from the workspace (and optionally --save-profile)
  category set-primary <slug>
                         Set the primary Category (Bridge Group) for this workspace stream

INSTITUTIONAL MEMORY & AUTHORITY COMMANDS:
  brief                  Print Number One's authoritative System of Record (SoR) brief
  consult --intent "..." Query lessons learned, failed attempts, and active directives [--report]
  arbitrate --action ... Submit a proposed plan/action for authoritative Number One verdict
  think "<thought>"      Record intermediate AI/human thinking into the stream
  prompt --input ...     Store prompt input, inference (thinking), and output for Bridge consumption
  prompts [--limit N]    List stored prompt traces (input, inference, output) from the stream
  dead-end --approach .. Record a failed approach so it is never retried across sessions
  lesson --title ...     Capture a durable Lesson Learned [--propagate-all] [--propagate-to ...] [--save-global]
  lesson used --id <ID>  Report that a lesson was used/triggered [--outcome applied|prevented_dead_end|...] [--context "..."]
  lesson report          Show Lesson Usage & Trigger Report [--id ID] [--surface S] [--outcome O] [--source S]
  lesson list            List all continuously consumed lessons (workspace, global, core, bridge) [--source S]
  lesson watch           Continuously consume lessons & auto-report live triggers [--once] [--peer DIR] [--bridge-url URL]
  lesson status          Show continuous lesson consumer status & trigger telemetry
  decision --title ...   Record an Architecture/Process Decision (ADR)
  directive --title ...  Issue an authoritative Number One directive superseding local context
  issue open|resolve     Track Scrum issues synced with .numberone / GitHub / Jira
  record --type ...      Append any atomic event directly to the stream
  ingest <file>          Ingest JSONL/Markdown transcripts from any AI harness

BRIDGE CREW (BMAD PARTY MODE) & CONTINUOUS EVOLUTION:
  party --topic "..."    Convene Bridge Crew roundtable (Round 1 Audit, Round 2 Challenge Verification,
                         SoR Precedent Correlation, Decision Matrix & Ranked Remediation Plan)
  officer <role>         Invoke single specialist officer (engineering | security | bridge)
  evolve --file <json> [--allow-exec]
                         Submit a factually-proven KPI-gated expertise update proposal
  evolve audit <role> [--threshold N] [--force]
                         Audit officer KPI history for broken-practice regressions
  evolve revert <role> <practiceId> [--reason "..."]
                         Revert an evolved officer practice

REAL-TIME BRIDGE & NUMBER ONE UPDATES:
  bridge start [--foreground] [--http-port N] [--release-feed URL] [--no-release-watch]
                         Start real-time Bridge propagating lessons & Number One releases to all harnesses
  bridge stop            Stop detached background Bridge daemon
  bridge status          Show live Bridge endpoints, connected harnesses, and available updates
  bridge subscribe [--topics lessons,updates] [--since-seq N] [--once]
                         Stream newly produced lessons & Number One updates in real time
  bridge check-updates [--channel latest|next|beta|rc] [--feed URL]
                         Check upstream registries/feeds and propagate newly released Number One versions
  bridge announce-update --version <semver> [--notes "..."] [--tag latest]
                         Publish a Number One release update immediately to all connected harnesses
  bridge apply-update [--version <semver>] [--dry-run]
                         Safely apply a Number One release update (--ignore-scripts) and record release.applied
  bridge login [--bridge-url URL] [--allow-private-hosts] [--key-file FILE | --email E | --token T] [--no-browser]
                         Sign in once via browser (Google / Device Key / Local) or key file and save to ~/.numberone/credentials.json
  bridge whoami [--bridge-url URL] [--allow-private-hosts] [--offline]
                         Show saved Bridge login credentials and verify live authentication
  bridge logout [--bridge-url URL] [--all] [--no-revoke]
                         Remove saved Bridge credentials and revoke CLI token on Bridge
  bridge push [--bridge-url URL] [--token T | --principal P] [--projects-dir DIR] [--project PATH]
                         Auto-provision Tenants/Groups/Repos from manifests & push streams to a LAN/remote Bridge
  bridge verify-flow [--bridge-url URL] [--projects-dir DIR] [--allow-private-hosts] [--live-probe]
                         Verify all discovered project streams are flowing to Bridge (REST + SSE + hash chain)
  bridge deduplicate [--bridge-url URL] [--token T | --principal P] [--allow-private-hosts] [--dry-run]
                         Detect and merge duplicate active Tenants, Streams, and Categories on a remote Bridge

DISTRIBUTED PERSISTENCE & HARNESS INTEGRATION:
  sync [push|pull|both]  Sync stream natively to Git (refs/numberone/stream) & Scrum items (issue.*) to GitHub/Jira
  shims                  Install/refresh AGENTS.md, CLAUDE.md, Cursor, Copilot, and .mcp.json
  shell-hook [bash|zsh]  Print shell hook for capturing terminal crashes automatically
  mcp                    Start JSON-RPC 2.0 MCP Server on stdio (with real-time Bridge push)

GLOBAL OPTIONS:
  --workspace <path>     Target workspace directory (defaults to current working directory)
  --json                 Emit machine-readable JSON output
  --version, -v          Print Number One version
  --help, -h             Show this help message
`);
}

export async function runCli(argv: string[]): Promise<number> {
  const wantsJson = argv.includes('--json') || argv.includes('--json=true');
  let parsed: ParsedArgs;
  try {
    parsed = parseCliArgs(argv);
  } catch (err) {
    printError(err instanceof Error ? err.message : String(err), wantsJson);
    return 1;
  }

  try {
    return await executeCliCommand(parsed);
  } catch (err) {
    if (err instanceof CliInputError) {
      printError(err.message, flagBool(parsed.flags, 'json'));
      return 1;
    }
    throw err;
  }
}

async function executeCliCommand(parsed: ParsedArgs): Promise<number> {
  const { command, positionals, flags, passthrough } = parsed;
  const asJson = flagBool(flags, 'json');

  if ((flagBool(flags, 'version') && command !== 'bridge') || command === 'version') {
    const version = getPackageVersion();
    printOutput(asJson ? { name: 'numberone', version } : version, asJson);
    return 0;
  }

  if (flagBool(flags, 'help') || command === 'help') {
    printHelp();
    return 0;
  }

  const workspace = path.resolve(
    flagStr(flags, 'workspace') ??
      ((command === 'attach' || command === 'init') && positionals[0] ? positionals[0] : process.cwd())
  );
  const agent = new NumberOneAgent(workspace);

  switch (command) {
    case 'init':
    case 'attach': {
      const backfill = parseNonNegativeIntFlag(flagStr(flags, 'backfill'), 'backfill', 25);
      const profileDir = flagStr(flags, 'profile-dir');
      let workspaceName = flagStr(flags, 'name');
      let tenant = flagStr(flags, 'tenant');
      let tenantName = flagStr(flags, 'tenant-name');
      let tenantDescription = flagStr(flags, 'tenant-desc') ?? flagStr(flags, 'tenant-description');
      let ownerId = flagStr(flags, 'owner');
      let categories = collectCategorySpecs(flags);
      let primaryCategory = flagStr(flags, 'primary-category');
      let bridgeUrl = flagStr(flags, 'bridge-url');
      let saveToProfile = flagBool(flags, 'save-profile');
      let setAsDefaultProfileTenant = flagBool(flags, 'default-tenant') || flagBool(flags, 'default');

      const existingConfigForPersistence = agent.store.isInitialized() ? agent.store.readConfig() : null;
      const persistenceOverride: NonNullable<Parameters<NumberOneAgent['attach']>[0]>['config'] = {};
      const persistenceCfg: NonNullable<NonNullable<Parameters<NumberOneAgent['attach']>[0]>['config']>['persistence'] = {
        ...(existingConfigForPersistence?.persistence ?? {})
      };
      let hasPersistenceOverride = false;

      const dirScrum = flagStr(flags, 'directory-scrum');
      if (dirScrum) {
        persistenceCfg.directory = {
          enabled: true,
          targetDir: path.resolve(workspace, dirScrum),
          projectKey: flagStr(flags, 'project-key') ?? persistenceCfg.directory?.projectKey
        };
        hasPersistenceOverride = true;
      }

      const gitStreamFlag = flagBool(flags, 'git-stream');
      const noGitStreamFlag = flagBool(flags, 'no-git-stream');
      const gitRefFlag = flagStr(flags, 'git-ref');
      const gitRemoteFlag = flagStr(flags, 'git-remote');
      const noGitPushFlag = flagBool(flags, 'no-git-push');
      if (gitStreamFlag || gitRefFlag || gitRemoteFlag || noGitPushFlag || noGitStreamFlag) {
        try {
          const validatedRef = gitRefFlag ? validateGitRefName(gitRefFlag) : persistenceCfg.git?.ref ?? DEFAULT_GIT_STREAM_REF;
          const validatedRemote =
            gitRemoteFlag !== undefined
              ? validateGitRemoteName(gitRemoteFlag)
              : persistenceCfg.git?.remote ?? DEFAULT_GIT_STREAM_REMOTE;
          persistenceCfg.git = {
            ...(persistenceCfg.git ?? {}),
            enabled: noGitStreamFlag ? false : true,
            ref: validatedRef,
            remote: validatedRemote,
            pushRemote: noGitPushFlag ? false : persistenceCfg.git?.pushRemote ?? true
          };
          hasPersistenceOverride = true;
        } catch (err) {
          throw new CliInputError(err instanceof Error ? err.message : String(err));
        }
      }

      const ghRepoSpec = flagStr(flags, 'github');
      const ghProjectNum = parsePositiveIntFlag(flagStr(flags, 'github-project'), 'github-project');
      const ghIssuesModeRaw = flagStr(flags, 'github-issues-mode');
      const ghIssuesMode = ghIssuesModeRaw
        ? assertEnumFlag<GitHubIssueSyncMode>(
            ghIssuesModeRaw,
            VALID_GITHUB_ISSUE_MODES,
            'github-issues-mode',
            'issues-only'
          )
        : undefined;
      if (ghRepoSpec || ghProjectNum !== undefined || ghIssuesMode !== undefined) {
        let owner = persistenceCfg.github?.owner ?? '';
        let repo = persistenceCfg.github?.repo ?? '';
        if (ghRepoSpec) {
          const parts = ghRepoSpec.split('/');
          if (parts.length !== 2 || !parts[0] || !parts[1]) {
            throw new CliInputError(`Invalid --github value "${ghRepoSpec}". Expected "owner/repo".`);
          }
          owner = parts[0];
          repo = parts[1];
        }
        if (!owner || !repo) {
          throw new CliInputError('Configuring GitHub persistence requires --github <owner/repo>.');
        }
        persistenceCfg.github = {
          ...(persistenceCfg.github ?? {}),
          enabled: true,
          owner,
          repo,
          ...(ghProjectNum !== undefined ? { projectNumber: ghProjectNum } : {}),
          ...(ghIssuesMode !== undefined ? { issueSyncMode: ghIssuesMode } : {}),
          ...(noGitStreamFlag ? { persistStreamInGit: false } : {})
        };
        hasPersistenceOverride = true;
      }

      if (hasPersistenceOverride) {
        persistenceOverride.persistence = persistenceCfg;
      }

      if (flagBool(flags, 'interactive')) {
        const existingConfig = existingConfigForPersistence;
        const wizard = await runInteractiveTenantWizard({
          workspaceRoot: workspace,
          defaultWorkspaceName: workspaceName ?? existingConfig?.workspaceName ?? path.basename(workspace),
          existingConfig,
          profileDir
        });
        workspaceName = wizard.workspaceName;
        tenant = wizard.tenant;
        tenantName = wizard.tenantName;
        tenantDescription = wizard.tenantDescription;
        ownerId = wizard.ownerId;
        categories = wizard.categories;
        primaryCategory = wizard.primaryCategory;
        bridgeUrl = wizard.bridgeUrl ?? bridgeUrl;
        saveToProfile = saveToProfile || wizard.saveToProfile;
        setAsDefaultProfileTenant = setAsDefaultProfileTenant || wizard.setAsDefaultProfileTenant;
      }

      let res;
      try {
        res = agent.attach({
          workspaceName,
          installHooks: !flagBool(flags, 'no-hooks'),
          installShims: !flagBool(flags, 'no-shims'),
          backfillGitCommits: backfill,
          harness: flagStr(flags, 'harness') ?? 'cli',
          ...(hasPersistenceOverride ? { config: persistenceOverride } : {}),
          tenant,
          tenantName,
          tenantDescription,
          ownerId,
          categories: categories.length > 0 ? categories : undefined,
          primaryCategory,
          repoSlug: flagStr(flags, 'repo-slug'),
          repoDescription: flagStr(flags, 'repo-desc') ?? flagStr(flags, 'description'),
          streamTags: flagList(flags, 'stream-tags'),
          bridgeUrl,
          saveToProfile,
          setAsDefaultProfileTenant,
          profileDir
        });
      } catch (err) {
        throw new CliInputError(err instanceof Error ? err.message : String(err));
      }

      if (asJson) {
        printOutput(res, true);
      } else {
        console.log(`Attached Number One to ${workspace}`);
        console.log(
          `  Tenant: ${res.tenant.slug} (${res.tenant.name}, owner: ${res.tenant.ownerId}, source: ${res.tenantSource})`
        );
        console.log(
          `  Categories (Bridge Groups): ${res.categories
            .map((c) => (c.slug === res.stream.primaryCategory ? `${c.slug} [primary]` : c.slug))
            .join(', ')}`
        );
        console.log(`  Bridge Manifest: .numberone/bridge/manifest.json`);
        if (res.savedToProfile) {
          console.log(`  Saved Tenant & Categories to user profile (~/.numberone/profile.json)`);
        }
        console.log(`  Stream: .numberone/stream/events/ (seq #${res.attachedEvent.seq})`);
        console.log(`  Indexed files: ${res.initialFilesIndexed}`);
        console.log(`  Git hooks installed: ${res.gitHooksInstalled.join(', ') || 'none'}`);
        console.log(`  Git commits backfilled: ${res.gitCommitsBackfilled}`);
        console.log(`  Harness shims updated: ${res.shimsInstalled.join(', ') || 'none'}`);
      }
      return 0;
    }

    case 'tenant': {
      const sub = positionals[0] ?? 'show';
      const profileDir = flagStr(flags, 'profile-dir');

      if (sub === 'show') {
        if (!requireInitialized(agent, workspace, asJson)) return 1;
        const info = agent.getTenantConfig();
        if (asJson) {
          printOutput(info, true);
        } else {
          if (!info.tenant) {
            console.log(`No tenant configured for ${workspace}. Run \`n1 tenant set --tenant <slug>\`.`);
          } else {
            console.log(`Tenant: ${info.tenant.slug} (${info.tenant.name})`);
            if (info.tenant.description) console.log(`  Description: ${info.tenant.description}`);
            console.log(`  Owner: ${info.tenant.ownerId}`);
            console.log(
              `  Categories (Bridge Groups): ${info.categories
                .map((c) =>
                  c.slug === info.stream?.primaryCategory
                    ? `${c.slug} (${c.name}) [primary]`
                    : `${c.slug} (${c.name})`
                )
                .join(', ')}`
            );
            if (info.stream) {
              console.log(
                `  Stream: ${info.stream.slug} (branch: ${info.stream.defaultBranch}${info.stream.remoteUrl ? `, remote: ${info.stream.remoteUrl}` : ''})`
              );
            }
            if (info.bridgeUrl) console.log(`  Bridge URL: ${info.bridgeUrl}`);
            console.log(
              `  Bridge Manifest: ${info.manifestPath} (${info.manifestValid ? 'verified' : 'missing/stale'})`
            );
          }
        }
        return 0;
      }

      if (sub === 'set') {
        const categories = collectCategorySpecs(flags);
        const tenantArg = flagStr(flags, 'tenant') ?? positionals[1];
        try {
          const res = agent.configureTenant({
            tenant: tenantArg,
            tenantName: flagStr(flags, 'tenant-name') ?? flagStr(flags, 'name'),
            tenantDescription:
              flagStr(flags, 'tenant-desc') ?? flagStr(flags, 'tenant-description') ?? flagStr(flags, 'desc'),
            ownerId: flagStr(flags, 'owner'),
            categories: categories.length > 0 ? categories : undefined,
            primaryCategory: flagStr(flags, 'primary-category'),
            repoSlug: flagStr(flags, 'repo-slug'),
            repoDescription: flagStr(flags, 'repo-desc'),
            streamTags: flagList(flags, 'stream-tags'),
            bridgeUrl: flagStr(flags, 'bridge-url'),
            replaceCategories: flagBool(flags, 'replace-categories'),
            saveToProfile: flagBool(flags, 'save-profile'),
            setAsDefaultProfileTenant: flagBool(flags, 'default-tenant') || flagBool(flags, 'default'),
            profileDir,
            harness: flagStr(flags, 'harness') ?? 'cli'
          });
          if (asJson) {
            printOutput(res, true);
          } else {
            console.log(
              `Configured Tenant "${res.tenant.slug}" (${res.tenant.name}) for ${workspace}`
            );
            console.log(
              `  Categories: ${res.categories
                .map((c) => (c.slug === res.stream.primaryCategory ? `${c.slug} [primary]` : c.slug))
                .join(', ')}`
            );
            console.log(`  Bridge Manifest updated: .numberone/bridge/manifest.json`);
          }
          return 0;
        } catch (err) {
          throw new CliInputError(err instanceof Error ? err.message : String(err));
        }
      }

      if (sub === 'create') {
        const rawSlug = positionals[1] ?? flagStr(flags, 'tenant') ?? flagStr(flags, 'slug');
        if (!rawSlug) {
          printError(
            'Usage: n1 tenant create <slug> [--name "..."] [--desc "..."] [--owner <id>] [--categories a,b] [--default-category <a>] [--bridge-url URL] [--default]',
            asJson
          );
          return 1;
        }
        const categories = collectCategorySpecs(flags);
        try {
          const { profile, entry } = upsertProfileTenant(
            {
              slug: rawSlug,
              name: flagStr(flags, 'name') ?? flagStr(flags, 'tenant-name'),
              description: flagStr(flags, 'desc') ?? flagStr(flags, 'description') ?? flagStr(flags, 'tenant-desc'),
              ownerId: flagStr(flags, 'owner'),
              categories: categories.length > 0 ? categories : undefined,
              defaultCategory: flagStr(flags, 'default-category') ?? flagStr(flags, 'primary-category'),
              bridgeUrl: flagStr(flags, 'bridge-url'),
              setAsDefault: flagBool(flags, 'default') || flagBool(flags, 'default-tenant')
            },
            { profileDir }
          );
          if (asJson) {
            printOutput({ entry, defaultTenant: profile.defaultTenant }, true);
          } else {
            console.log(
              `Saved profile tenant "${entry.tenant.slug}" (${entry.tenant.name})${profile.defaultTenant === entry.tenant.slug ? ' [default]' : ''}`
            );
            console.log(`  Owner: ${entry.tenant.ownerId}`);
            console.log(
              `  Categories: ${entry.categories
                .map((c) => (c.slug === entry.defaultCategory ? `${c.slug} [default]` : c.slug))
                .join(', ')}`
            );
          }
          return 0;
        } catch (err) {
          throw new CliInputError(err instanceof Error ? err.message : String(err));
        }
      }

      if (sub === 'list') {
        const listing = listProfileTenants(profileDir);
        const workspaceTenant = agent.store.isInitialized()
          ? agent.store.readConfig()?.tenant ?? null
          : null;
        if (asJson) {
          printOutput({ ...listing, workspaceTenant }, true);
        } else {
          console.log(`User Profile Tenants (${listing.profilePath}):`);
          if (listing.tenants.length === 0) {
            console.log('  (none saved yet — run `n1 tenant create <slug> --categories a,b --default`)');
          } else {
            for (const entry of listing.tenants) {
              const defMark = listing.defaultTenant === entry.tenant.slug ? ' [default]' : '';
              console.log(
                `  - ${entry.tenant.slug} (${entry.tenant.name})${defMark} | owner: ${entry.tenant.ownerId} | categories: ${entry.categories.map((c) => c.slug).join(', ')}`
              );
            }
          }
          if (workspaceTenant) {
            console.log(`\nActive Workspace Tenant: ${workspaceTenant.slug} (${workspaceTenant.name})`);
          }
        }
        return 0;
      }

      if (sub === 'use') {
        const rawSlug = positionals[1] ?? flagStr(flags, 'tenant');
        if (!rawSlug) {
          printError('Usage: n1 tenant use <slug> [--category <cat>] [--default]', asJson);
          return 1;
        }
        const slug = slugifyBridgeSlug(rawSlug);
        const asDefault = flagBool(flags, 'default') || flagBool(flags, 'default-tenant');
        try {
          let updatedProfile = null;
          if (asDefault || !agent.store.isInitialized()) {
            updatedProfile = setProfileDefaultTenant(slug, { profileDir });
          }
          let workspaceResult = null;
          if (agent.store.isInitialized()) {
            const profileListing = listProfileTenants(profileDir);
            const found = profileListing.tenants.find((t) => t.tenant.slug === slug);
            if (!found) {
              throw new Error(
                `Tenant "${slug}" not found in profile. Create it first with \`n1 tenant create ${slug}\`.`
              );
            }
            workspaceResult = agent.configureTenant({
              tenant: found.tenant.slug,
              tenantName: found.tenant.name,
              tenantDescription: found.tenant.description,
              ownerId: found.tenant.ownerId,
              categories: found.categories,
              primaryCategory:
                flagStr(flags, 'category') ??
                flagStr(flags, 'primary-category') ??
                found.defaultCategory,
              bridgeUrl: found.bridgeUrl,
              replaceCategories: true,
              profileDir,
              harness: flagStr(flags, 'harness') ?? 'cli'
            });
          }
          printOutput(
            {
              tenant: slug,
              defaultTenant: updatedProfile?.defaultTenant ?? null,
              workspaceUpdated: Boolean(workspaceResult),
              ...(workspaceResult ? { bridgeManifestPath: workspaceResult.bridgeManifestPath } : {})
            },
            asJson
          );
          return 0;
        } catch (err) {
          throw new CliInputError(err instanceof Error ? err.message : String(err));
        }
      }

      if (sub === 'manifest' || sub === 'export-manifest') {
        if (!requireInitialized(agent, workspace, asJson)) return 1;
        const manifest = agent.getBridgeManifest();
        const outPath = flagStr(flags, 'out');
        if (outPath) {
          const resolvedOut = path.resolve(outPath);
          atomicWriteJsonSync(resolvedOut, manifest, 0o600);
          printOutput(
            { writtenTo: resolvedOut, contract: manifest.contract, manifestDigest: manifest.manifestDigest },
            asJson
          );
        } else {
          printOutput(manifest, true);
        }
        return 0;
      }

      printError(
        'Usage: n1 tenant <show|set|create|list|use|manifest> [options]',
        asJson
      );
      return 1;
    }

    case 'category': {
      const sub = positionals[0] ?? 'list';
      const profileDir = flagStr(flags, 'profile-dir');
      const profileTenantFlag = flagStr(flags, 'tenant');

      if (sub === 'list') {
        if (profileTenantFlag || !agent.store.isInitialized()) {
          const listing = listProfileTenants(profileDir);
          const targetSlug = profileTenantFlag
            ? slugifyBridgeSlug(profileTenantFlag)
            : listing.defaultTenant;
          const entry = targetSlug
            ? listing.tenants.find((t) => t.tenant.slug === targetSlug)
            : undefined;
          if (!entry) {
            printError(
              targetSlug
                ? `Tenant "${targetSlug}" not found in profile.`
                : `Workspace is not initialized and no default profile tenant is set. Run \`n1 attach\` or \`n1 tenant create\`.`,
              asJson
            );
            return 1;
          }
          printOutput(
            {
              scope: 'profile',
              tenant: entry.tenant.slug,
              defaultCategory: entry.defaultCategory ?? null,
              categories: entry.categories
            },
            asJson
          );
          return 0;
        }

        const info = agent.getTenantConfig();
        if (asJson) {
          printOutput(
            {
              scope: 'workspace',
              tenant: info.tenant?.slug ?? null,
              primaryCategory: info.stream?.primaryCategory ?? null,
              assignedCategories: info.stream?.categories ?? [],
              categories: info.categories
            },
            true
          );
        } else {
          console.log(
            `Categories for workspace (${info.tenant ? `tenant: ${info.tenant.slug}` : 'unconfigured'}):`
          );
          for (const cat of info.categories) {
            const prim = cat.slug === info.stream?.primaryCategory ? ' [primary]' : '';
            const desc = cat.description ? ` — ${cat.description}` : '';
            console.log(`  - ${cat.slug} (${cat.name})${prim}${desc}`);
          }
        }
        return 0;
      }

      if (sub === 'add') {
        const rawSpec = positionals[1] ?? flagStr(flags, 'slug') ?? flagStr(flags, 'name');
        if (!rawSpec) {
          printError(
            'Usage: n1 category add <slug|slug:Name[:Description]> [--name "..."] [--desc "..."] [--owner <id>] [--tags a,b] [--primary] [--save-profile]',
            asJson
          );
          return 1;
        }
        const explicitName = flagStr(flags, 'name');
        const explicitDesc = flagStr(flags, 'desc') ?? flagStr(flags, 'description');
        const explicitOwner = flagStr(flags, 'owner');
        const explicitTags = flagList(flags, 'tags');
        const catInput =
          explicitName || explicitDesc || explicitOwner || explicitTags.length > 0
            ? {
                slug: rawSpec.includes(':') ? rawSpec.split(':')[0]!.trim() : rawSpec,
                name: explicitName,
                description: explicitDesc,
                ownerId: explicitOwner,
                tags: explicitTags
              }
            : rawSpec;

        try {
          if (profileTenantFlag && !agent.store.isInitialized()) {
            const { entry, category } = addProfileCategory(profileTenantFlag, catInput, {
              profileDir,
              setAsDefault: flagBool(flags, 'primary') || flagBool(flags, 'default')
            });
            printOutput({ scope: 'profile', tenant: entry.tenant.slug, category, categories: entry.categories }, asJson);
            return 0;
          }
          if (!requireInitialized(agent, workspace, asJson)) return 1;
          const res = agent.addCategory(catInput, {
            setPrimary: flagBool(flags, 'primary'),
            saveToProfile: flagBool(flags, 'save-profile'),
            profileDir,
            harness: flagStr(flags, 'harness') ?? 'cli'
          });
          if (asJson) {
            printOutput(res, true);
          } else {
            console.log(
              `Added category to tenant "${res.tenant.slug}" (primary: ${res.stream.primaryCategory})`
            );
            console.log(
              `  Categories: ${res.categories.map((c) => c.slug).join(', ')}`
            );
          }
          return 0;
        } catch (err) {
          throw new CliInputError(err instanceof Error ? err.message : String(err));
        }
      }

      if (sub === 'remove' || sub === 'rm') {
        const rawSlug = positionals[1] ?? flagStr(flags, 'slug');
        if (!rawSlug) {
          printError('Usage: n1 category remove <slug> [--save-profile]', asJson);
          return 1;
        }
        try {
          if (profileTenantFlag && !agent.store.isInitialized()) {
            const { entry } = removeProfileCategory(profileTenantFlag, rawSlug, { profileDir });
            printOutput({ scope: 'profile', tenant: entry.tenant.slug, categories: entry.categories }, asJson);
            return 0;
          }
          if (!requireInitialized(agent, workspace, asJson)) return 1;
          const res = agent.removeCategory(rawSlug, {
            saveToProfile: flagBool(flags, 'save-profile'),
            profileDir,
            harness: flagStr(flags, 'harness') ?? 'cli'
          });
          printOutput(
            asJson
              ? res
              : `Removed category "${slugifyBridgeSlug(rawSlug)}". Remaining: ${res.categories.map((c) => c.slug).join(', ')} (primary: ${res.stream.primaryCategory})`,
            asJson
          );
          return 0;
        } catch (err) {
          throw new CliInputError(err instanceof Error ? err.message : String(err));
        }
      }

      if (sub === 'set-primary') {
        const rawSlug = positionals[1] ?? flagStr(flags, 'slug');
        if (!rawSlug) {
          printError('Usage: n1 category set-primary <slug>', asJson);
          return 1;
        }
        if (!requireInitialized(agent, workspace, asJson)) return 1;
        try {
          const res = agent.setPrimaryCategory(rawSlug, {
            harness: flagStr(flags, 'harness') ?? 'cli'
          });
          printOutput(
            asJson
              ? res
              : `Primary category set to "${res.stream.primaryCategory}" for tenant "${res.tenant.slug}".`,
            asJson
          );
          return 0;
        } catch (err) {
          throw new CliInputError(err instanceof Error ? err.message : String(err));
        }
      }

      printError('Usage: n1 category <list|add|remove|set-primary> [options]', asJson);
      return 1;
    }

    case 'status': {
      if (!requireInitialized(agent, workspace, asJson)) return 1;
      const state = agent.getState();
      const head = agent.store.getHead();
      const daemonStatus = agent.daemon.getStatus();
      const bridgeStatus = agent.getBridgeStatus();
      const tenantInfo = agent.getTenantConfig();
      const summary = {
        workspaceRoot: workspace,
        tenant: tenantInfo.tenant
          ? {
              slug: tenantInfo.tenant.slug,
              name: tenantInfo.tenant.name,
              ownerId: tenantInfo.tenant.ownerId
            }
          : null,
        categories: tenantInfo.categories.map((c) => c.slug),
        primaryCategory: tenantInfo.stream?.primaryCategory ?? null,
        bridgeManifestPath: tenantInfo.manifestPath,
        bridgeManifestValid: tenantInfo.manifestValid,
        head,
        daemon: daemonStatus,
        bridge: {
          running: bridgeStatus.running,
          pid: bridgeStatus.pid,
          connectedHarnessesCount: bridgeStatus.connectedHarnesses.length,
          socketPath: bridgeStatus.socketPath,
          httpUrl: bridgeStatus.httpUrl,
          currentVersion: bridgeStatus.currentVersion,
          latestReleaseVersion: bridgeStatus.latestRelease?.version ?? null,
          updateAvailable: Boolean(bridgeStatus.latestRelease?.updateAvailable)
        },
        harnessesSeen: state.harnessesSeen,
        counts: {
          filesTracked: Object.keys(state.files).length,
          lessons: Object.keys(state.lessons).length,
          decisions: Object.keys(state.decisions).length,
          activeDirectives: Object.values(state.directives).filter((d) => d.active).length,
          openIssues: Object.values(state.issues).filter((i) => i.status !== 'resolved').length,
          unresolvedCrashes: state.crashes.filter((c) => !c.resolvedByEventId).length,
          agents: Object.keys(state.agents ?? {}).length,
          activeAgents: Object.values(state.agents ?? {}).filter(
            (a) => a.status === 'starting' || a.status === 'running' || a.status === 'idle'
          ).length,
          taskStreams: Object.keys(state.taskStreams ?? {}).length,
          activeTaskStreams: Object.values(state.taskStreams ?? {}).filter(
            (t) => t.status === 'queued' || t.status === 'running' || t.status === 'blocked'
          ).length,
          partySessions: Object.keys(state.partySessions).length,
          releasesTracked: Object.keys(state.releases ?? {}).length
        },
        officerKpis: {
          engineering: state.officers.engineering.currentKpiScore,
          security: state.officers.security.currentKpiScore,
          bridge: state.officers.bridge.currentKpiScore
        },
        syncState: state.syncState
      };
      printOutput(summary, asJson);
      return 0;
    }

    case 'doctor': {
      const initialized = agent.store.isInitialized();
      let gitVersion: string | null = null;
      try {
        gitVersion = execFileSync('git', ['--version'], {
          encoding: 'utf8',
          stdio: ['ignore', 'pipe', 'ignore']
        }).trim();
      } catch {
        gitVersion = null;
      }
      const inGitRepo = isGitRepository(workspace);
      const localIntegrity = initialized ? agent.store.verifyIntegrity() : null;
      const daemon = initialized ? agent.daemon.getStatus() : null;
      const bridge = initialized ? agent.getBridgeStatus() : null;
      const tenantInfo = initialized ? agent.getTenantConfig() : null;
      const config = initialized ? agent.store.readConfig() : null;
      const gitAutoPaired = Boolean(
        config?.persistence.git === undefined &&
          config?.persistence.github?.enabled &&
          config?.persistence.github.persistStreamInGit !== false &&
          inGitRepo
      );
      const backends = {
        directory: Boolean(config?.persistence.directory?.enabled),
        git: {
          enabled: Boolean(config?.persistence.git?.enabled || gitAutoPaired),
          autoPairedWithGitHub: gitAutoPaired,
          ref:
            config?.persistence.git?.ref ??
            config?.persistence.github?.gitStreamRef ??
            DEFAULT_GIT_STREAM_REF,
          remote:
            config?.persistence.git?.remote ??
            config?.persistence.github?.gitRemote ??
            DEFAULT_GIT_STREAM_REMOTE
        },
        github: {
          enabled: Boolean(config?.persistence.github?.enabled),
          issueSyncMode: config?.persistence.github?.issueSyncMode ?? 'issues-only',
          tokenPresent: Boolean(
            resolveScopedEnvVar(
              config?.persistence.github?.tokenEnvVar,
              ['GITHUB_', 'GH_'],
              ['GITHUB_TOKEN', 'GH_TOKEN']
            )
          )
        },
        jira: {
          enabled: Boolean(config?.persistence.jira?.enabled),
          credentialsPresent: Boolean(
            resolveScopedEnvVar(config?.persistence.jira?.emailEnvVar, ['JIRA_'], ['JIRA_EMAIL']) &&
              resolveScopedEnvVar(
                config?.persistence.jira?.apiTokenEnvVar,
                ['JIRA_'],
                ['JIRA_API_TOKEN']
              )
          )
        }
      };

      const savedCreds = listSavedBridgeCredentials({ profileDir: flagStr(flags, 'profile-dir') });
      const healthy = !initialized || Boolean(localIntegrity?.valid);
      const report = {
        version: getPackageVersion(),
        nodeVersion: process.versions.node,
        platform: process.platform,
        workspaceRoot: workspace,
        initialized,
        tenant: tenantInfo?.tenant ?? null,
        categories: tenantInfo?.categories.map((c) => c.slug) ?? [],
        primaryCategory: tenantInfo?.stream?.primaryCategory ?? null,
        bridgeManifestValid: tenantInfo?.manifestValid ?? false,
        savedBridgeCredentials: {
          credentialsFile: savedCreds.filePath,
          defaultBridgeUrl: savedCreds.defaultBridgeUrl,
          savedCount: savedCreds.entries.length
        },
        gitAvailable: Boolean(gitVersion),
        gitVersion,
        isGitRepository: inGitRepo,
        streamIntegrity: localIntegrity,
        daemon,
        bridge,
        backends,
        healthy
      };
      printOutput(report, asJson);
      return healthy ? 0 : 2;
    }

    case 'watch': {
      if (positionals[0] === 'stop') {
        const res = agent.daemon.stop();
        printOutput(res, asJson);
        return 0;
      }
      if (!agent.store.isInitialized()) agent.attach({ installShims: false });

      if (flagBool(flags, 'foreground')) {
        const watcher = agent.createWatcher({
          persistent: true,
          onEvent: (ev) => {
            if (asJson) {
              process.stdout.write(JSON.stringify(ev) + '\n');
            } else {
              console.log(`[#${ev.seq}] ${ev.type}: ${ev.summary}`);
            }
          }
        });
        const offline = watcher.reconcileOfflineChanges(agent.getState());
        if (!asJson && offline.length > 0) {
          console.log(`Reconciled ${offline.length} offline file change(s).`);
        }
        watcher.start();

        // Start embedded real-time Bridge unless --no-bridge or another live Bridge already owns this stream
        let bridge: ReturnType<NumberOneAgent['createBridge']> | null = null;
        const cfgBridgeEnabled = agent.store.readConfig()?.bridge?.enabled !== false;
        if (!flagBool(flags, 'no-bridge') && cfgBridgeEnabled && !agent.getBridgeStatus().running) {
          const watchReleases =
            flagBool(flags, 'watch-releases') && process.env.N1_OFFLINE !== '1';
          const candidate = agent.createBridge({
            persistent: true,
            enableSocket: true,
            syncLiveFeed: !flagBool(flags, 'no-live-feed'),
            releaseWatch: {
              enabled: watchReleases
            }
          });
          try {
            await candidate.start();
            bridge = candidate;
          } catch {
            // Non-fatal: continue filesystem watching even if another bridge started concurrently
            await candidate.stop().catch(() => {});
          }
        }

        // Start continuous lesson consumer unless --no-lesson-consumer
        const cfgLessons = agent.store.readConfig()?.lessons;
        let lessonConsumerStarted = false;
        if (!flagBool(flags, 'no-lesson-consumer') && cfgLessons?.continuousConsume !== false) {
          try {
            await agent.startLessonConsumer({
              persistent: true,
              profileDir: flagStr(flags, 'profile-dir'),
              autoReportTriggers: !flagBool(flags, 'no-auto-report'),
              ingestExternalLessons: flagBool(flags, 'ingest'),
              onLessonConsumed: (ev) => {
                if (asJson) {
                  process.stdout.write(JSON.stringify({ kind: 'lesson.consumed', ...ev }) + '\n');
                } else {
                  console.log(
                    `[Number One Lesson Consumed/${ev.source}] ${ev.lesson.title} (${ev.lesson.id})`
                  );
                }
              },
              onLessonTriggered: (notif) => {
                if (asJson) {
                  process.stdout.write(
                    JSON.stringify({
                      kind: 'lesson.triggered',
                      persisted: notif.persisted,
                      appliedCount: notif.appliedCount,
                      usage: notif.usage
                    }) + '\n'
                  );
                } else {
                  console.log(
                    `[Number One Lesson Triggered #${notif.appliedCount} | ${notif.usage.surface}/${notif.usage.outcome}] ${notif.lesson.title} (${notif.lesson.id}) — ${notif.usage.context}`
                  );
                }
              }
            });
            lessonConsumerStarted = true;
          } catch {
            // Non-fatal: continue filesystem watching even if lesson consumer startup fails
          }
        }

        if (!asJson) {
          const extras: string[] = [];
          if (bridge) extras.push('real-time Bridge');
          if (lessonConsumerStarted) {
            extras.push(`continuous lesson consumer (${agent.getConsumedLessons().length} lessons)`);
          }
          console.log(
            `Number One watching ${workspace}${extras.length > 0 ? ` (with ${extras.join(' + ')} active)` : ''}... (Ctrl+C to stop)`
          );
        }

        await new Promise<void>((resolve) => {
          const keepAlive = setInterval(() => {
            // Keeps event loop alive even if all subdir watchers temporarily close
          }, 60_000);
          let shuttingDown = false;
          const shutdown = () => {
            if (shuttingDown) return;
            shuttingDown = true;
            clearInterval(keepAlive);
            process.removeListener('SIGINT', shutdown);
            process.removeListener('SIGTERM', shutdown);
            watcher.stop(true);
            if (lessonConsumerStarted) {
              agent.stopLessonConsumer();
            }
            if (bridge) {
              void bridge.stop().finally(() => resolve());
            } else {
              resolve();
            }
          };
          process.on('SIGINT', shutdown);
          process.on('SIGTERM', shutdown);
        });
        return 0;
      }

      const thisFile = fileURLToPath(import.meta.url);
      const status = agent.daemon.startDetached(thisFile);
      printOutput(status, asJson);
      return 0;
    }

    case 'reconcile': {
      if (!requireInitialized(agent, workspace, asJson)) return 1;
      const events = agent.reconcileOfflineChanges();
      printOutput({ reconciledCount: events.length, events }, asJson);
      return 0;
    }

    case 'exec': {
      const useDirectArgv = passthrough.length > 0;
      const cmdParts = useDirectArgv ? passthrough : positionals;
      const cmd = cmdParts.join(' ').trim();
      if (!cmd) {
        printError('Usage: n1 exec [--timeout-ms N] [--no-enrich] [--stream-output] [--intercept] [--push-bridge] -- <command> [args...]', asJson);
        return 1;
      }
      const timeoutMs = parsePositiveIntFlag(flagStr(flags, 'timeout-ms'), 'timeout-ms');
      const rawAgentKind = flagStr(flags, 'kind');
      const agentKind = rawAgentKind
        ? assertEnumFlag<AgentKind>(rawAgentKind, VALID_AGENT_KINDS, 'kind', 'subprocess')
        : undefined;
      const res = await agent.runCommand({
        command: cmd,
        argv: useDirectArgv ? passthrough : undefined,
        harness: flagStr(flags, 'harness') ?? 'cli',
        sessionId: flagStr(flags, 'session'),
        tags: flagList(flags, 'tags'),
        silent: asJson,
        timeoutMs,
        agentId: flagStr(flags, 'agent'),
        agentName: flagStr(flags, 'agent-name'),
        agentRole: flagStr(flags, 'role'),
        agentKind,
        parentAgentId: flagStr(flags, 'parent-agent'),
        taskStreamId: flagStr(flags, 'task-id'),
        taskTitle: flagStr(flags, 'task'),
        parentTaskStreamId: flagStr(flags, 'parent-task'),
        intent: flagStr(flags, 'intent'),
        focusPaths: flagList(flags, 'paths'),
        enrich: !flagBool(flags, 'no-enrich'),
        streamOutput: flagBool(flags, 'stream-output'),
        propagateInterception: flagBool(flags, 'intercept') || undefined,
        pushToBridge: flagBool(flags, 'push-bridge') || undefined,
        bridgeUrl: flagStr(flags, 'bridge-url'),
        allowPrivateHosts:
          flagBool(flags, 'allow-private-hosts') || process.env.N1_ALLOW_PRIVATE_HOSTS === '1'
      });
      const triggeredSummary = (res.triggeredLessons ?? []).map((t) => ({
        eventId: t.event.id,
        lessonId: t.lesson.id,
        lessonTitle: t.lesson.title,
        lessonSource: t.lessonSource,
        surface: t.usage.surface,
        outcome: t.usage.outcome,
        appliedCount: t.appliedCount,
        preventionRule: t.lesson.preventionRule
      }));
      if (asJson) {
        printOutput(
          {
            exitCode: res.exitCode,
            signal: res.signal,
            timedOut: res.timedOut,
            durationMs: res.durationMs,
            endEventId: res.endEvent.id,
            agentId: res.agent?.id ?? null,
            taskStreamId: res.taskStream?.id ?? null,
            enrichmentDigest: res.enrichment?.enrichmentDigest ?? null,
            contextFilePath: res.materialized?.jsonPath ?? null,
            autoCapturedLessonId: res.autoCapturedLesson?.id ?? null,
            triggeredLessons: triggeredSummary,
            bridgePush: res.bridgePush ?? null
          },
          true
        );
      } else {
        if (triggeredSummary.length > 0) {
          for (const t of triggeredSummary) {
            console.log(
              `\n[Number One] Triggered Lesson (${t.lessonId} | ${t.outcome}, used ${t.appliedCount}x): ${t.lessonTitle}\n  Prevention: ${t.preventionRule}`
            );
          }
        }
        if (res.autoCapturedLesson) {
          console.log(`\n[Number One] Auto-captured verified Lesson Learned: ${res.autoCapturedLesson.summary}`);
        }
      }
      return res.exitCode ?? 1;
    }

    case 'spawn': {
      const useDirectArgv = passthrough.length > 0;
      const cmdParts = useDirectArgv ? passthrough : positionals;
      const cmd = cmdParts.join(' ').trim();
      if (!cmd) {
        printError(
          'Usage: n1 spawn [--agent ID] [--agent-name "..."] [--role R] [--kind subprocess|subagent|chat|worker] [--task "..."] [--task-id ID] [--parent-agent ID] [--parent-task ID] [--intent "..."] [--paths a,b] [--intercept] [--inject-stdin] [--push-bridge] [--timeout-ms N] -- <command> [args...]',
          asJson
        );
        return 1;
      }
      const timeoutMs = parsePositiveIntFlag(flagStr(flags, 'timeout-ms'), 'timeout-ms');
      const rawAgentKind = flagStr(flags, 'kind');
      const agentKind = rawAgentKind
        ? assertEnumFlag<AgentKind>(rawAgentKind, VALID_AGENT_KINDS, 'kind', 'subprocess')
        : undefined;
      const rawTaskKind = flagStr(flags, 'task-kind');
      const taskKind = rawTaskKind
        ? assertEnumFlag<TaskStreamKind>(rawTaskKind, VALID_TASK_KINDS, 'task-kind', 'subprocess')
        : undefined;
      const res = await agent.spawnSubprocess({
        command: cmd,
        argv: useDirectArgv ? passthrough : undefined,
        harness: flagStr(flags, 'harness') ?? 'cli',
        sessionId: flagStr(flags, 'session'),
        agentId: flagStr(flags, 'agent'),
        agentName: flagStr(flags, 'agent-name'),
        agentRole: flagStr(flags, 'role'),
        agentKind,
        parentAgentId: flagStr(flags, 'parent-agent'),
        taskStreamId: flagStr(flags, 'task-id'),
        taskTitle: flagStr(flags, 'task'),
        taskKind,
        parentTaskStreamId: flagStr(flags, 'parent-task'),
        intent: flagStr(flags, 'intent'),
        focusPaths: flagList(flags, 'paths'),
        tags: flagList(flags, 'tags'),
        silent: asJson,
        timeoutMs,
        enrich: !flagBool(flags, 'no-enrich'),
        streamOutput: !flagBool(flags, 'no-stream-output'),
        injectBriefToStdin: flagBool(flags, 'inject-stdin'),
        propagateInterception: flagBool(flags, 'intercept') || undefined,
        pushToBridge: flagBool(flags, 'push-bridge') || undefined,
        bridgeUrl: flagStr(flags, 'bridge-url'),
        allowPrivateHosts:
          flagBool(flags, 'allow-private-hosts') || process.env.N1_ALLOW_PRIVATE_HOSTS === '1'
      });
      const triggeredSummary = (res.triggeredLessons ?? []).map((t) => ({
        eventId: t.event.id,
        lessonId: t.lesson.id,
        lessonTitle: t.lesson.title,
        lessonSource: t.lessonSource,
        surface: t.usage.surface,
        outcome: t.usage.outcome,
        appliedCount: t.appliedCount,
        preventionRule: t.lesson.preventionRule
      }));
      if (asJson) {
        printOutput(
          {
            exitCode: res.exitCode,
            signal: res.signal,
            timedOut: res.timedOut,
            durationMs: res.durationMs,
            agent: res.agent,
            taskStream: res.taskStream,
            enrichmentDigest: res.enrichment?.enrichmentDigest ?? null,
            contextFilePath: res.materialized?.jsonPath ?? null,
            briefFilePath: res.materialized?.markdownPath ?? null,
            startEventId: res.startEvent.id,
            chunkEventsCount: res.chunkEvents.length,
            endEventId: res.endEvent.id,
            autoCapturedLessonId: res.autoCapturedLesson?.id ?? null,
            triggeredLessons: triggeredSummary,
            bridgePush: res.bridgePush ?? null
          },
          true
        );
      } else {
        if (triggeredSummary.length > 0) {
          for (const t of triggeredSummary) {
            console.log(
              `\n[Number One] Triggered Lesson (${t.lessonId} | ${t.outcome}, used ${t.appliedCount}x): ${t.lessonTitle}\n  Prevention: ${t.preventionRule}`
            );
          }
        }
        if (res.autoCapturedLesson) {
          console.log(`\n[Number One] Auto-captured verified Lesson Learned: ${res.autoCapturedLesson.summary}`);
        }
      }
      return res.exitCode ?? 1;
    }

    case 'enrich': {
      if (!requireInitialized(agent, workspace, asJson)) return 1;
      const format = (flagStr(flags, 'format') ?? (asJson ? 'json' : 'markdown')).toLowerCase();
      const rawAgentKind = flagStr(flags, 'kind');
      const agentKind = rawAgentKind
        ? assertEnumFlag<AgentKind>(rawAgentKind, VALID_AGENT_KINDS, 'kind', 'chat')
        : 'chat';
      const enrichOpts = {
        agentId: flagStr(flags, 'agent'),
        agentName: flagStr(flags, 'agent-name'),
        agentRole: flagStr(flags, 'role'),
        agentKind,
        parentAgentId: flagStr(flags, 'parent-agent'),
        taskStreamId: flagStr(flags, 'task-id'),
        taskTitle: flagStr(flags, 'task'),
        parentTaskStreamId: flagStr(flags, 'parent-task'),
        sessionId: flagStr(flags, 'session'),
        harness: flagStr(flags, 'harness') ?? 'cli',
        intent: flagStr(flags, 'intent'),
        focusPaths: flagList(flags, 'paths'),
        tags: flagList(flags, 'tags')
      };

      if (format === 'env') {
        const exp = agent.generateEnvExports({
          ...enrichOpts,
          intercept: flagBool(flags, 'intercept'),
          autoPushBridge: flagBool(flags, 'push-bridge'),
          bridgeUrl: flagStr(flags, 'bridge-url')
        });
        if (asJson) {
          printOutput(
            {
              env: exp.env,
              contextFilePath: exp.materialized.jsonPath,
              briefFilePath: exp.materialized.markdownPath,
              enrichmentDigest: exp.pack.enrichmentDigest
            },
            true
          );
        } else {
          process.stdout.write(exp.script);
        }
        return 0;
      }

      if (flagBool(flags, 'write')) {
        const { pack, materialized } = agent.materializeEnrichment(enrichOpts);
        if (asJson || format === 'json') {
          printOutput({ ...pack, contextFilePath: materialized.jsonPath, briefFilePath: materialized.markdownPath }, true);
        } else {
          process.stdout.write(`${pack.promptPreamble}\n\n(Materialized to ${materialized.jsonPath})\n`);
        }
        return 0;
      }

      const pack = agent.getEnrichmentContext(enrichOpts);
      if (asJson || format === 'json') {
        printOutput(pack, true);
      } else {
        process.stdout.write(`${pack.promptPreamble}\n\n${pack.authoritativeBrief}\n`);
      }
      return 0;
    }

    case 'agents': {
      if (!requireInitialized(agent, workspace, asJson)) return 1;
      const rawStatus = flagStr(flags, 'status');
      const limit = parsePositiveIntFlag(flagStr(flags, 'limit'), 'limit');
      const agents = agent.listAgents({
        status: rawStatus && rawStatus !== 'all' ? (rawStatus as 'active') : undefined,
        harness: flagStr(flags, 'harness'),
        parentAgentId: flagStr(flags, 'parent'),
        limit
      });
      if (asJson) {
        printOutput({ count: agents.length, agents }, true);
      } else if (agents.length === 0) {
        console.log('No tracked agents found in this workspace.');
      } else {
        console.log(`Tracked Agents (${agents.length}):`);
        for (const a of agents) {
          const parentInfo = a.parentAgentId ? ` parent=${a.parentAgentId}` : '';
          const taskInfo = a.taskStreamId ? ` task=${a.taskStreamId}` : '';
          console.log(
            `  - ${a.id} (${a.name}) [${a.kind}/${a.role}] status=${a.status} harness=${a.harness}${parentInfo}${taskInfo} events=${a.eventCount}`
          );
        }
      }
      return 0;
    }

    case 'tasks': {
      if (!requireInitialized(agent, workspace, asJson)) return 1;
      const rawStatus = flagStr(flags, 'status');
      const limit = parsePositiveIntFlag(flagStr(flags, 'limit'), 'limit');
      const tasks = agent.listTaskStreams({
        status: rawStatus && rawStatus !== 'all' ? (rawStatus as 'active') : undefined,
        agentId: flagStr(flags, 'agent'),
        parentTaskStreamId: flagStr(flags, 'parent'),
        harness: flagStr(flags, 'harness'),
        limit
      });
      if (asJson) {
        printOutput({ count: tasks.length, taskStreams: tasks }, true);
      } else if (tasks.length === 0) {
        console.log('No tracked task streams found in this workspace.');
      } else {
        console.log(`Tracked Task Streams (${tasks.length}):`);
        for (const t of tasks) {
          const pct = t.progressPct !== undefined ? ` ${t.progressPct}%` : '';
          const enriched = t.enrichment?.applied ? ' enriched' : '';
          const parentInfo = t.parentTaskStreamId ? ` parent=${t.parentTaskStreamId}` : '';
          console.log(
            `  - ${t.id} [${t.kind} | ${t.status}${pct}${enriched}] "${t.title}" agent=${t.agentId}${parentInfo} events=${t.eventCount}`
          );
        }
      }
      return 0;
    }

    case 'hook': {
      const sub = positionals[0] ?? 'env';

      if (sub === 'env') {
        if (!requireInitialized(agent, workspace, asJson)) return 1;
        const exp = agent.generateEnvExports({
          harness: flagStr(flags, 'harness') ?? 'shell',
          agentId: flagStr(flags, 'agent'),
          agentName: flagStr(flags, 'agent-name'),
          agentRole: flagStr(flags, 'role') ?? 'harness',
          agentKind: 'harness',
          taskTitle: flagStr(flags, 'task'),
          intent: flagStr(flags, 'intent'),
          focusPaths: flagList(flags, 'paths'),
          intercept: flagBool(flags, 'intercept'),
          autoPushBridge: flagBool(flags, 'push-bridge'),
          bridgeUrl: flagStr(flags, 'bridge-url')
        });
        if (asJson) {
          printOutput(
            {
              env: exp.env,
              contextFilePath: exp.materialized.jsonPath,
              briefFilePath: exp.materialized.markdownPath,
              enrichmentDigest: exp.pack.enrichmentDigest
            },
            true
          );
        } else {
          process.stdout.write(exp.script);
        }
        return 0;
      }

      if (sub === 'install') {
        const res = agent.installClaudeHooks();
        printOutput(res, asJson);
        return 0;
      }

      if (sub === 'dispatch') {
        const rawEvent = flagStr(flags, 'event') ?? positionals[1];
        if (!rawEvent) {
          printError(
            `Usage: n1 hook dispatch --event <${Array.from(VALID_HOOK_EVENTS).join('|')}> [--harness H] [--agent ID] [--task-id ID] [--json]`,
            asJson
          );
          return 1;
        }
        const eventName = assertEnumFlag<HarnessHookEventName>(
          rawEvent,
          VALID_HOOK_EVENTS,
          'event',
          'session-start'
        );
        const rawHookPayload = await readOptionalStdinJson();
        const rawProgress = flagStr(flags, 'progress');
        const progressPct =
          rawProgress !== undefined ? parseNonNegativeIntFlag(rawProgress, 'progress', 0) : undefined;
        const rawExit = flagStr(flags, 'exit-code');
        const exitCode =
          rawExit !== undefined && /^-?\d+$/.test(rawExit) ? Number.parseInt(rawExit, 10) : undefined;
        const rawAgentKind = flagStr(flags, 'kind');
        const agentKind = rawAgentKind
          ? assertEnumFlag<AgentKind>(rawAgentKind, VALID_AGENT_KINDS, 'kind', 'subagent')
          : undefined;
        const rawStatus = flagStr(flags, 'status') as TaskStreamStatus | undefined;

        const res = await agent.dispatchHook({
          eventName,
          harness: flagStr(flags, 'harness'),
          agentId: flagStr(flags, 'agent'),
          agentName: flagStr(flags, 'agent-name'),
          agentRole: flagStr(flags, 'role'),
          agentKind,
          parentAgentId: flagStr(flags, 'parent-agent'),
          taskStreamId: flagStr(flags, 'task-id'),
          taskTitle: flagStr(flags, 'task'),
          parentTaskStreamId: flagStr(flags, 'parent-task'),
          sessionId: flagStr(flags, 'session'),
          summary: flagStr(flags, 'summary'),
          command: flagStr(flags, 'command'),
          intent: flagStr(flags, 'intent'),
          focusPaths: flagList(flags, 'paths'),
          tags: flagList(flags, 'tags'),
          progressPct,
          status: rawStatus,
          exitCode,
          pushToBridge: flagBool(flags, 'push-bridge') || undefined,
          bridgeUrl: flagStr(flags, 'bridge-url'),
          allowPrivateHosts:
            flagBool(flags, 'allow-private-hosts') || process.env.N1_ALLOW_PRIVATE_HOSTS === '1',
          rawHookPayload
        });
        if (asJson) {
          printOutput(res, true);
        } else if (res.additionalContext) {
          process.stdout.write(`${res.additionalContext}\n`);
        } else {
          printOutput(res, false);
        }
        return 0;
      }

      printError('Usage: n1 hook <env|dispatch|install> [options]', asJson);
      return 1;
    }

    case 'think': {
      const thought = flagStr(flags, 'thought') ?? positionals.join(' ');
      if (!thought) {
        printError('Usage: n1 think "<thought>"', asJson);
        return 1;
      }
      const ev = agent.recordThinking({
        thought,
        harness: flagStr(flags, 'harness') ?? 'cli',
        sessionId: flagStr(flags, 'session'),
        affectedPaths: flagList(flags, 'paths'),
        tags: flagList(flags, 'tags')
      });
      printOutput(ev, asJson);
      return 0;
    }

    case 'prompt': {
      const promptInput = flagStr(flags, 'input') ?? positionals[0] ?? '';
      const promptInference = flagStr(flags, 'inference') ?? flagStr(flags, 'thinking') ?? '';
      const promptOutput = flagStr(flags, 'output') ?? positionals[1] ?? '';
      if (!promptInput && !promptInference && !promptOutput) {
        printError(
          'Usage: n1 prompt --input "<prompt>" [--inference "<thinking>"] --output "<response>" [--model "<model>"] [--harness "<harness>"]',
          asJson
        );
        return 1;
      }
      const latencyRaw = flagStr(flags, 'latency-ms');
      const latencyMs = latencyRaw !== undefined ? Number.parseInt(latencyRaw, 10) : undefined;
      const ev = agent.recordPrompt({
        input: promptInput,
        inference: promptInference || undefined,
        output: promptOutput,
        model: flagStr(flags, 'model'),
        latencyMs: latencyMs !== undefined && Number.isFinite(latencyMs) ? latencyMs : undefined,
        harness: flagStr(flags, 'harness') ?? 'cli',
        sessionId: flagStr(flags, 'session'),
        promptId: flagStr(flags, 'prompt-id'),
        affectedPaths: flagList(flags, 'paths'),
        tags: flagList(flags, 'tags')
      });
      printOutput(ev, asJson);
      return 0;
    }

    case 'prompts': {
      const limitRaw = flagStr(flags, 'limit');
      const limit = limitRaw !== undefined ? Number.parseInt(limitRaw, 10) : 20;
      const traces = agent.getPromptTraces({
        limit: Number.isFinite(limit) && limit > 0 ? limit : 20,
        harness: flagStr(flags, 'harness'),
        sessionId: flagStr(flags, 'session')
      });
      if (asJson) {
        printOutput({ count: traces.length, prompts: traces }, true);
      } else if (traces.length === 0) {
        console.log('No prompt traces recorded yet.');
      } else {
        for (const t of traces) {
          console.log(`[#${t.seq}] ${t.harness}${t.model ? ` (${t.model})` : ''} · ${t.timestamp}`);
          if (t.input) console.log(`  Input:     ${t.input.replace(/\s+/g, ' ').slice(0, 180)}`);
          if (t.inference) console.log(`  Inference: ${t.inference.replace(/\s+/g, ' ').slice(0, 180)}`);
          if (t.output) console.log(`  Output:    ${t.output.replace(/\s+/g, ' ').slice(0, 180)}`);
        }
      }
      return 0;
    }

    case 'dead-end': {
      const approach = flagStr(flags, 'approach') ?? positionals[0] ?? '';
      const reason = flagStr(flags, 'reason') ?? positionals.slice(1).join(' ') ?? 'Did not work';
      if (!approach) {
        printError('Usage: n1 dead-end --approach "..." --reason "..."', asJson);
        return 1;
      }
      const ev = agent.recordFailedAttempt({
        approach,
        reason,
        harness: flagStr(flags, 'harness') ?? 'cli',
        affectedPaths: flagList(flags, 'paths'),
        tags: flagList(flags, 'tags')
      });
      printOutput(ev, asJson);
      return 0;
    }

    case 'lessons':
    case 'lesson': {
      const sub = (positionals[0] ?? '').toLowerCase();

      if (sub === 'used' || sub === 'apply' || sub === 'trigger') {
        if (!requireInitialized(agent, workspace, asJson)) return 1;
        const lessonId = flagStr(flags, 'id') ?? positionals[1];
        const lessonTitle = flagStr(flags, 'title');
        if (!lessonId && !lessonTitle) {
          printError(
            'Usage: n1 lesson used (--id <lessonId> | --title "...") [--outcome applied|prevented_dead_end|blocked|overridden|matched_error|advised|enriched] [--surface manual|consult|arbitrate|exec|watcher|mcp|hook] [--context "..."] [--paths a,b] [--tags t1,t2]',
            asJson
          );
          return 1;
        }
        const outcome = assertEnumFlag<LessonTriggerOutcome>(
          flagStr(flags, 'outcome'),
          VALID_LESSON_OUTCOMES,
          'outcome',
          'applied'
        );
        const surface = assertEnumFlag<LessonTriggerSurface>(
          flagStr(flags, 'surface'),
          VALID_LESSON_SURFACES,
          'surface',
          'manual'
        );
        const reported = agent.reportLessonUsed({
          lessonId,
          lessonTitle,
          outcome,
          surface,
          context: flagStr(flags, 'context'),
          triggerEventId: flagStr(flags, 'trigger-event'),
          affectedPaths: flagList(flags, 'paths'),
          tags: flagList(flags, 'tags'),
          harness: flagStr(flags, 'harness') ?? 'cli',
          sessionId: flagStr(flags, 'session'),
          agentId: flagStr(flags, 'agent'),
          taskStreamId: flagStr(flags, 'task-id'),
          profileDir: flagStr(flags, 'profile-dir'),
          pushToBridge: flagBool(flags, 'push-bridge') || undefined,
          bridgeUrl: flagStr(flags, 'bridge-url'),
          allowPrivateHosts:
            flagBool(flags, 'allow-private-hosts') || process.env.N1_ALLOW_PRIVATE_HOSTS === '1'
        });
        if (asJson) {
          printOutput(reported, true);
        } else {
          console.log(
            `[Number One] Reported lesson triggered (#${reported.appliedCount}): ${reported.lesson.title} (${reported.lesson.id}) [${reported.usage.surface}/${reported.usage.outcome}]`
          );
          console.log(`  Event: ${reported.event.id} (seq #${reported.event.seq})`);
          console.log(`  Context: ${reported.usage.context}`);
        }
        return 0;
      }

      if (sub === 'report' || sub === 'usage' || sub === 'triggers') {
        if (!requireInitialized(agent, workspace, asJson)) return 1;
        const rawSurface = flagStr(flags, 'surface');
        const surface = rawSurface
          ? assertEnumFlag<LessonTriggerSurface>(rawSurface, VALID_LESSON_SURFACES, 'surface', 'manual')
          : undefined;
        const rawOutcome = flagStr(flags, 'outcome');
        const outcome = rawOutcome
          ? assertEnumFlag<LessonTriggerOutcome>(rawOutcome, VALID_LESSON_OUTCOMES, 'outcome', 'applied')
          : undefined;
        const rawSource = flagStr(flags, 'source');
        const source = rawSource
          ? assertEnumFlag<LessonSourceKind>(rawSource, VALID_LESSON_SOURCES, 'source', 'workspace')
          : undefined;
        const sinceSeqRaw = flagStr(flags, 'since-seq');
        const sinceSeq =
          sinceSeqRaw !== undefined ? parseNonNegativeIntFlag(sinceSeqRaw, 'since-seq', 0) : undefined;
        const limit = parsePositiveIntFlag(flagStr(flags, 'limit'), 'limit') ?? 50;
        const report = agent.getLessonUsageReport({
          lessonId: flagStr(flags, 'id'),
          surface,
          outcome,
          source,
          harness: flagStr(flags, 'harness'),
          sinceSeq,
          limit,
          profileDir: flagStr(flags, 'profile-dir')
        });
        if (asJson) {
          printOutput(report, true);
        } else {
          process.stdout.write(report.markdown + '\n');
        }
        return 0;
      }

      if (sub === 'list') {
        if (!requireInitialized(agent, workspace, asJson)) return 1;
        const profileDir = flagStr(flags, 'profile-dir');
        await agent.consumeLessonsNow({ profileDir });
        const rawSource = flagStr(flags, 'source');
        const source = rawSource
          ? assertEnumFlag<LessonSourceKind>(rawSource, VALID_LESSON_SOURCES, 'source', 'workspace')
          : undefined;
        const lessons = agent.getConsumedLessons({
          source,
          verifiedOnly: flagBool(flags, 'verified-only'),
          tag: flagStr(flags, 'tag'),
          profileDir
        });
        if (asJson) {
          printOutput(
            {
              totalCount: lessons.length,
              consumedBySource: agent.getLessonConsumerStatus().consumedBySource,
              lessons
            },
            true
          );
        } else if (lessons.length === 0) {
          console.log('No consumed lessons found matching filter.');
        } else {
          for (const l of lessons) {
            console.log(
              `- [${l.source.toUpperCase()} | ${l.severity}${l.verified ? ', verified' : ''} | used ${l.appliedCount}x] ${l.title} (${l.id})\n  Prevention: ${l.preventionRule}`
            );
          }
        }
        return 0;
      }

      if (sub === 'status') {
        if (!requireInitialized(agent, workspace, asJson)) return 1;
        const profileDir = flagStr(flags, 'profile-dir');
        await agent.consumeLessonsNow({ profileDir });
        const liveStatus = agent.getLessonConsumerStatus();
        const persistedStatus = readLessonConsumerStatusFile(agent.store);
        const usageReport = agent.getLessonUsageReport({ profileDir, limit: 10 });
        const payload = {
          consumer: liveStatus,
          persistedStatus,
          totals: {
            totalLessonsConsumed: usageReport.totalLessonsConsumed,
            totalTriggers: usageReport.totalTriggers,
            uniqueLessonsTriggered: usageReport.uniqueLessonsTriggered,
            bySource: usageReport.bySource,
            bySurface: usageReport.bySurface,
            byOutcome: usageReport.byOutcome
          }
        };
        if (asJson) {
          printOutput(payload, true);
        } else {
          console.log(`Number One Lesson Consumer Status (${workspace})`);
          console.log(
            `  Consumed Lessons: ${usageReport.totalLessonsConsumed} (workspace=${liveStatus.consumedBySource.workspace}, global=${liveStatus.consumedBySource.global}, core=${liveStatus.consumedBySource.core}, bridge=${liveStatus.consumedBySource.bridge})`
          );
          console.log(
            `  Lesson Triggers Recorded: ${usageReport.totalTriggers} across ${usageReport.uniqueLessonsTriggered} distinct lesson(s)`
          );
          console.log(`  Last Snapshot: ${persistedStatus?.lastConsumedAt ?? liveStatus.lastConsumedAt ?? 'none'}`);
          if (usageReport.recentUsages.length > 0) {
            const latest = usageReport.recentUsages[usageReport.recentUsages.length - 1]!;
            console.log(
              `  Latest Trigger: [seq #${latest.seq}] ${latest.lessonTitle} (${latest.lessonId}) [${latest.surface}/${latest.outcome}]`
            );
          }
        }
        return 0;
      }

      if (sub === 'watch' || sub === 'consume') {
        if (!requireInitialized(agent, workspace, asJson)) return 1;
        const pollIntervalMs = parsePositiveIntFlag(flagStr(flags, 'poll-ms'), 'poll-ms') ?? 250;
        const minAutoTriggerScore = parsePositiveIntFlag(flagStr(flags, 'min-score'), 'min-score');
        const cooldownRaw = flagStr(flags, 'cooldown-ms');
        const triggerCooldownMs =
          cooldownRaw !== undefined ? parseNonNegativeIntFlag(cooldownRaw, 'cooldown-ms', 30_000) : undefined;
        const profileDir = flagStr(flags, 'profile-dir');
        const peerWorkspaces = flagList(flags, 'peer');
        const bridgeHttpUrl = flagStr(flags, 'bridge-http-url');
        const remoteBridgeUrl = flagStr(flags, 'bridge-url');
        const allowPrivateHosts =
          flagBool(flags, 'allow-private-hosts') || process.env.N1_ALLOW_PRIVATE_HOSTS === '1';
        const ingestExternalLessons = flagBool(flags, 'ingest');
        const autoReportTriggers = !flagBool(flags, 'no-auto-report');
        const once = flagBool(flags, 'once');

        const remoteBridge = remoteBridgeUrl
          ? {
              bridgeUrl: remoteBridgeUrl,
              token: flagStr(flags, 'token'),
              principal: flagStr(flags, 'principal'),
              allowPrivateHosts
            }
          : undefined;

        const consumerOpts = {
          pollIntervalMs,
          persistent: !once,
          profileDir,
          peerWorkspaces: peerWorkspaces.length > 0 ? peerWorkspaces : undefined,
          bridgeHttpUrl,
          bridgeHttpToken: flagStr(flags, 'bridge-http-token') ?? flagStr(flags, 'token'),
          remoteBridge,
          allowPrivateHosts,
          ingestExternalLessons,
          autoReportTriggers,
          minAutoTriggerScore,
          triggerCooldownMs,
          pushToBridge: flagBool(flags, 'push-bridge') || undefined,
          onLessonConsumed: (ev: { action: string; source: string; lesson: { id: string; title: string }; timestamp: string }) => {
            if (once) return;
            if (asJson) {
              process.stdout.write(JSON.stringify({ kind: 'lesson.consumed', ...ev }) + '\n');
            } else {
              console.log(
                `[${ev.timestamp}] CONSUMED (${ev.source}/${ev.action}): ${ev.lesson.title} (${ev.lesson.id})`
              );
            }
          },
          onLessonTriggered: (notif: {
            persisted: boolean;
            appliedCount: number;
            lesson: { id: string; title: string; preventionRule: string };
            usage: { seq: number; surface: string; outcome: string; context: string; timestamp: string };
          }) => {
            if (once) return;
            if (asJson) {
              process.stdout.write(
                JSON.stringify({
                  kind: 'lesson.triggered',
                  persisted: notif.persisted,
                  appliedCount: notif.appliedCount,
                  usage: notif.usage
                }) + '\n'
              );
            } else {
              console.log(
                `[${notif.usage.timestamp}] TRIGGERED #${notif.appliedCount} (${notif.usage.surface}/${notif.usage.outcome}): ${notif.lesson.title} (${notif.lesson.id}) — ${notif.usage.context}`
              );
            }
          }
        };

        if (once) {
          const status = await agent.startLessonConsumer(consumerOpts);
          const syncRes = await agent.consumeLessonsNow({ profileDir, ingestExternalLessons });
          const finalStatus = agent.getLessonConsumerStatus();
          agent.stopLessonConsumer();
          const out = {
            status: finalStatus,
            initialStatus: status,
            sync: {
              totalConsumed: syncRes.totalConsumed,
              newlyConsumedCount: syncRes.newlyConsumed.length,
              updatedCount: syncRes.updated.length,
              ingestedCount: syncRes.ingestedEvents.length,
              sourcesChecked: syncRes.sourcesChecked,
              errors: syncRes.errors
            },
            lessons: agent.getConsumedLessons({ profileDir })
          };
          if (asJson) {
            printOutput(out, true);
          } else {
            console.log(
              `Consumed ${finalStatus.consumedLessonsCount} lesson(s) across [${syncRes.sourcesChecked.join(', ')}] (workspace=${finalStatus.consumedBySource.workspace}, global=${finalStatus.consumedBySource.global}, core=${finalStatus.consumedBySource.core}, bridge=${finalStatus.consumedBySource.bridge}).`
            );
            if (syncRes.errors.length > 0) {
              console.log(`  Warnings: ${syncRes.errors.join('; ')}`);
            }
          }
          return 0;
        }

        const status = await agent.startLessonConsumer(consumerOpts);
        if (!asJson) {
          console.log(
            `Number One continuous lesson consumer active on ${workspace} (${status.consumedLessonsCount} lessons loaded; auto-report=${autoReportTriggers ? 'on' : 'off'})... (Ctrl+C to stop)`
          );
        }

        await new Promise<void>((resolve) => {
          const keepAlive = setInterval(() => {
            // Keeps event loop alive while watching lesson sources
          }, 60_000);
          let shuttingDown = false;
          const shutdown = () => {
            if (shuttingDown) return;
            shuttingDown = true;
            clearInterval(keepAlive);
            process.removeListener('SIGINT', shutdown);
            process.removeListener('SIGTERM', shutdown);
            agent.stopLessonConsumer();
            resolve();
          };
          process.on('SIGINT', shutdown);
          process.on('SIGTERM', shutdown);
        });
        return 0;
      }

      const title = flagStr(flags, 'title');
      if (!title) {
        printError(
          'Usage:\n' +
            '  n1 lesson --title "..." --problem "..." --root-cause "..." --resolution "..." --prevention "..." [--propagate-all] [--propagate-to dir1,dir2] [--save-global] [--refresh-shims]\n' +
            '  n1 lesson used (--id <ID> | --title "...") [--outcome applied|...] [--context "..."]\n' +
            '  n1 lesson report [--id <ID>] [--surface S] [--outcome O] [--source S]\n' +
            '  n1 lesson list [--source workspace|global|core|bridge]\n' +
            '  n1 lesson watch [--once] [--peer DIR] [--bridge-url URL] [--ingest]\n' +
            '  n1 lesson status',
          asJson
        );
        return 1;
      }
      const severity = assertEnumFlag<'low' | 'medium' | 'high' | 'critical'>(
        flagStr(flags, 'severity'),
        VALID_SEVERITIES,
        'severity',
        'medium'
      );
      const lessonPayload = {
        title,
        problem: flagStr(flags, 'problem') ?? title,
        rootCause: flagStr(flags, 'root-cause') ?? 'Documented root cause',
        resolution: flagStr(flags, 'resolution') ?? '',
        preventionRule: flagStr(flags, 'prevention') ?? flagStr(flags, 'resolution') ?? title,
        failedApproaches: flagList(flags, 'failed'),
        errorSignatures: flagList(flags, 'error-sig'),
        affectedPaths: flagList(flags, 'paths'),
        tags: flagList(flags, 'tags'),
        severity,
        harness: flagStr(flags, 'harness') ?? 'cli'
      };
      const propagateAll = flagBool(flags, 'propagate-all');
      const propagateTo = flagList(flags, 'propagate-to');
      const saveGlobal = flagBool(flags, 'save-global');
      const refreshShims = flagBool(flags, 'refresh-shims');
      if (propagateAll || propagateTo.length > 0 || saveGlobal) {
        const report = agent.propagateLesson(lessonPayload, {
          workspaceRoots: propagateTo,
          includeKnownWorkspaces: propagateAll,
          saveToProfile: true,
          refreshExistingShims: refreshShims,
          profileDir: flagStr(flags, 'profile-dir')
        });
        printOutput(report, asJson);
        return report.errorCount > 0 ? 1 : 0;
      }
      const ev = agent.captureLesson(lessonPayload);
      printOutput(ev, asJson);
      return 0;
    }

    case 'decision': {
      const title = flagStr(flags, 'title');
      if (!title) {
        printError('Usage: n1 decision --title "..." --decision "..." --rationale "..."', asJson);
        return 1;
      }
      const ev = agent.recordDecision({
        title,
        decision: flagStr(flags, 'decision') ?? title,
        rationale: flagStr(flags, 'rationale') ?? '',
        alternativesRejected: flagList(flags, 'rejected'),
        consequences: flagList(flags, 'consequences'),
        affectedPaths: flagList(flags, 'paths'),
        tags: flagList(flags, 'tags'),
        harness: flagStr(flags, 'harness') ?? 'cli'
      });
      printOutput(ev, asJson);
      return 0;
    }

    case 'directive': {
      const title = flagStr(flags, 'title');
      const directive = flagStr(flags, 'directive');
      if (!title || !directive) {
        printError('Usage: n1 directive --title "..." --directive "..." --rationale "..."', asJson);
        return 1;
      }
      const severity = assertEnumFlag<'advisory' | 'mandatory' | 'blocking'>(
        flagStr(flags, 'severity'),
        VALID_DIRECTIVE_SEVERITIES,
        'severity',
        'mandatory'
      );
      const ev = agent.issueDirective({
        title,
        directive,
        rationale: flagStr(flags, 'rationale') ?? 'Authoritative Number One directive',
        scopePaths: flagList(flags, 'paths'),
        scopeTags: flagList(flags, 'tags'),
        forbiddenPatterns: flagList(flags, 'forbid'),
        requiredPatterns: flagList(flags, 'require'),
        severity,
        harness: flagStr(flags, 'harness') ?? 'cli'
      });
      printOutput(ev, asJson);
      return 0;
    }

    case 'issue': {
      const sub = positionals[0] ?? 'list';
      if (sub === 'open') {
        const title = flagStr(flags, 'title');
        if (!title) {
          printError('Usage: n1 issue open --title "..." [--kind bug|story|task|security|infra|release]', asJson);
          return 1;
        }
        const kind = assertEnumFlag<
          'bug' | 'crash' | 'story' | 'epic' | 'task' | 'debt' | 'security' | 'infra' | 'release'
        >(flagStr(flags, 'kind'), VALID_ISSUE_KINDS, 'kind', 'task');
        const priority = assertEnumFlag<'low' | 'medium' | 'high' | 'critical'>(
          flagStr(flags, 'priority'),
          VALID_SEVERITIES,
          'priority',
          'medium'
        );
        const officerRaw = flagStr(flags, 'officer');
        const ownerOfficer = officerRaw
          ? assertEnumFlag<OfficerRole>(officerRaw, VALID_OFFICERS, 'officer', 'engineering')
          : undefined;
        const ev = agent.openIssue({
          title,
          description: flagStr(flags, 'description') ?? title,
          kind,
          priority,
          ownerOfficer,
          affectedPaths: flagList(flags, 'paths'),
          tags: flagList(flags, 'tags')
        });
        printOutput(ev, asJson);
        return 0;
      }
      if (sub === 'resolve') {
        const issueId = positionals[1] ?? flagStr(flags, 'id');
        if (!issueId) {
          printError('Usage: n1 issue resolve <issueId> --resolution "..."', asJson);
          return 1;
        }
        const ev = agent.resolveIssue(issueId, flagStr(flags, 'resolution') ?? 'Resolved');
        printOutput(ev, asJson);
        return 0;
      }
      if (!requireInitialized(agent, workspace, asJson)) return 1;
      const state = agent.getState();
      printOutput(Object.values(state.issues), asJson);
      return 0;
    }

    case 'record': {
      const typeRaw = flagStr(flags, 'type');
      const summary = flagStr(flags, 'summary');
      if (!typeRaw || !summary) {
        printError('Usage: n1 record --type <EventType> --summary "..." [--payload \'{"k":"v"}\']', asJson);
        return 1;
      }
      if (!VALID_EVENT_TYPE_SET.has(typeRaw)) {
        throw new CliInputError(
          `Unknown event type "${typeRaw}". Valid types include: ${EVENT_TYPES.slice(0, 8).join(', ')}, ...`
        );
      }
      const type = typeRaw as EventType;
      const payloadRaw = flagStr(flags, 'payload');
      const payload = payloadRaw ? parsePlainJsonObject(payloadRaw, '--payload') : {};
      const ev = agent.recordEvent({
        type,
        actor: { kind: 'human', id: flagStr(flags, 'actor') ?? process.env.USER ?? 'operator' },
        harness: flagStr(flags, 'harness') ?? 'cli',
        sessionId: flagStr(flags, 'session'),
        summary,
        affectedPaths: flagList(flags, 'paths'),
        tags: flagList(flags, 'tags'),
        payload
      });
      printOutput(ev, asJson);
      return 0;
    }

    case 'brief': {
      if (!requireInitialized(agent, workspace, asJson)) return 1;
      const verbose = flagBool(flags, 'verbose') || flagBool(flags, 'full');
      const maxBytes = parsePositiveIntFlag(flagStr(flags, 'max-bytes'), 'max-bytes');
      const brief = agent.getAuthoritativeBrief(flagList(flags, 'paths'), {
        verbose,
        ...(maxBytes !== undefined ? { maxBytes } : {})
      });
      printOutput(asJson ? { brief } : brief, asJson);
      return 0;
    }

    case 'consult': {
      if (!requireInitialized(agent, workspace, asJson)) return 1;
      const minScore = parsePositiveIntFlag(flagStr(flags, 'min-score'), 'min-score');
      const res = agent.consult(
        {
          intent: flagStr(flags, 'intent') ?? positionals.join(' '),
          targetPaths: flagList(flags, 'paths'),
          errorText: flagStr(flags, 'error'),
          command: flagStr(flags, 'command'),
          tags: flagList(flags, 'tags')
        },
        {
          reportTriggers: flagBool(flags, 'report'),
          minScore,
          harness: flagStr(flags, 'harness') ?? 'cli',
          sessionId: flagStr(flags, 'session'),
          profileDir: flagStr(flags, 'profile-dir')
        }
      );
      printOutput(res, asJson);
      return 0;
    }

    case 'arbitrate': {
      const action = flagStr(flags, 'action') ?? positionals.join(' ');
      if (!action) {
        printError('Usage: n1 arbitrate --action "..." --intent "..." [--approach "..."] [--paths a,b]', asJson);
        return 1;
      }
      const res = agent.arbitrate(
        {
          action,
          intent: flagStr(flags, 'intent') ?? action,
          proposedApproach: flagStr(flags, 'approach'),
          command: flagStr(flags, 'command'),
          targetPaths: flagList(flags, 'paths'),
          tags: flagList(flags, 'tags'),
          harness: flagStr(flags, 'harness') ?? 'cli'
        },
        { recordAuditEvent: !flagBool(flags, 'dry-run') }
      );
      if (asJson) {
        printOutput(res, true);
      } else {
        console.log(res.authoritativeSummary);
      }
      return res.verdict === 'BLOCK' ? 2 : 0;
    }

    case 'replay': {
      if (!requireInitialized(agent, workspace, asJson)) return 1;
      const untilSeq = parsePositiveIntFlag(flagStr(flags, 'until-seq'), 'until-seq');
      const untilTimestamp = flagStr(flags, 'until-time');
      const state = agent.replay({
        untilSeq,
        untilTimestamp,
        persistSnapshot: untilSeq === undefined && !untilTimestamp
      });
      printOutput(state, asJson);
      return 0;
    }

    case 'documentary': {
      if (!requireInitialized(agent, workspace, asJson)) return 1;
      const doc = agent.buildDocumentary();
      const outPath = flagStr(flags, 'out');
      if (outPath) {
        const resolvedOut = path.resolve(outPath);
        atomicWriteFileSync(resolvedOut, doc.markdown);
        printOutput({ writtenTo: resolvedOut, chapters: doc.chapters.length }, asJson);
      } else {
        printOutput(asJson ? doc : doc.markdown, asJson);
      }
      return 0;
    }

    case 'whitepaper': {
      const sub = positionals[0] ?? 'verify';
      const configPath = flagStr(flags, 'config');
      if (sub === 'init') {
        const res = agent.initWhitepaper({
          configPath,
          whitepaperPath: flagStr(flags, 'doc'),
          ledgerManifestPath: flagStr(flags, 'ledger'),
          markerPrefix: flagStr(flags, 'prefix'),
          overwrite: flagBool(flags, 'overwrite')
        });
        if (asJson) {
          printOutput(res, true);
        } else {
          console.log(
            `${res.created ? 'Initialized' : 'Loaded existing'} living whitepaper config: ${res.configPath}`
          );
          console.log(`  Whitepaper: ${res.whitepaperPath}`);
          console.log(`  Discovered proof receipts: ${res.discoveredReceipts.length}`);
        }
        return 0;
      }
      if (sub === 'sync') {
        if (!requireInitialized(agent, workspace, asJson)) return 1;
        const res = agent.syncWhitepaper({
          configPath,
          dryRun: flagBool(flags, 'dry-run'),
          recordEvent: flagBool(flags, 'record'),
          harness: flagStr(flags, 'harness') ?? 'cli'
        });
        if (asJson) {
          printOutput(res, true);
        } else {
          const rootShort = res.ledgerRootSha256 ? res.ledgerRootSha256.slice(0, 16) : 'none';
          console.log(
            `Whitepaper synced (${res.whitepaperPath}): ${res.blocksEvaluated.length} block(s), ${res.blocksChanged.length} changed | ${res.sealedFileCount} sealed file(s) | root_sha256=${rootShort}`
          );
          if (res.failedClaims.length > 0) {
            for (const fc of res.failedClaims) {
              console.error(`  FAILED CLAIM [${fc.id}]: got "${fc.actual}", expected "${fc.expected}"`);
            }
          }
        }
        return res.synced ? 0 : 2;
      }
      if (sub === 'verify') {
        if (!requireInitialized(agent, workspace, asJson)) return 1;
        const res = agent.verifyWhitepaper({
          configPath,
          recordAuditEvent: flagBool(flags, 'record'),
          harness: flagStr(flags, 'harness') ?? 'cli'
        });
        if (asJson) {
          printOutput(res, true);
        } else if (res.valid) {
          const rootShort = res.expectedLedgerRootSha256 ? res.expectedLedgerRootSha256.slice(0, 16) : 'none';
          console.log(
            `VERIFIED OK: 0 whitepaper drift (${res.whitepaperPath}) | ${res.sealedFileCount} sealed file(s) match | root_sha256=${rootShort}`
          );
        } else {
          console.error(`DRIFT DETECTED in ${res.whitepaperPath}:`);
          for (const e of res.errors) {
            console.error(`  - ${e}`);
          }
        }
        return res.valid ? 0 : 2;
      }
      printError('Usage: n1 whitepaper <init|sync|verify> [--config F] [--doc F] [--ledger F] [--dry-run] [--json]', asJson);
      return 1;
    }

    case 'party': {
      const topic = flagStr(flags, 'topic') ?? (positionals.join(' ') || 'Full Workspace Review');
      const rawOfficers = flagList(flags, 'officers');
      for (const o of rawOfficers) {
        if (!VALID_OFFICERS.has(o)) {
          throw new CliInputError(`Invalid officer "${o}" in --officers. Allowed: engineering, security, bridge`);
        }
      }
      const officers = rawOfficers as OfficerRole[];
      const mode = assertEnumFlag<'roundtable' | 'specialist' | 'auto-triage'>(
        flagStr(flags, 'mode'),
        VALID_PARTY_MODES,
        'mode',
        'roundtable'
      );
      const res = await agent.assembleCrew({
        topic,
        mode,
        officers: officers.length > 0 ? officers : undefined,
        targetPaths: flagList(flags, 'paths'),
        harness: flagStr(flags, 'harness') ?? 'cli'
      });
      if (asJson) {
        printOutput(res, true);
      } else {
        console.log(`Crew Session: ${res.partySessionId} | Mode: ${res.mode} | Topic: ${res.topic}`);
        console.log(`Officers: ${res.assembledOfficers.join(', ')}\n`);
        console.log('Decision Matrix:');
        for (const row of res.decisionMatrix) {
          console.log(
            `  - [${row.domainGate}] ${row.officerTitle}: ${row.mainKpiName}=${row.kpiScore}/100 (${row.checksPassed}/${row.checksApplicable} checks, ${row.blockingCount} blocker(s))`
          );
        }
        if (res.remediationPlan.length > 0) {
          console.log('\nRanked Remediation Plan:');
          for (const item of res.remediationPlan.slice(0, 8)) {
            console.log(
              `  #${item.rank} [${item.ownerOfficer}/${item.severity}${item.blocksRelease ? '/BLOCKING' : ''}] ${item.title}`
            );
            console.log(`      Action: ${item.action}`);
          }
        }
        console.log('\nRoundtable Log:');
        for (const t of res.roundtableTranscript) {
          console.log(`[Round ${t.round} | ${t.speaker} | ${t.kind}] ${t.message}`);
        }
      }
      return res.consensusReached ? 0 : 2;
    }

    case 'officer': {
      const role = positionals[0] as OfficerRole | undefined;
      if (!role || !VALID_OFFICERS.has(role)) {
        printError('Usage: n1 officer <engineering|security|bridge> [--topic "..."]', asJson);
        return 1;
      }
      const res = agent.assessOfficer(role, flagStr(flags, 'topic'), flagList(flags, 'paths'));
      printOutput(res, asJson);
      return 0;
    }

    case 'evolve': {
      const sub = positionals[0];
      if (sub === 'audit') {
        if (!requireInitialized(agent, workspace, asJson)) return 1;
        const role = positionals[1] as OfficerRole | undefined;
        if (!role || !VALID_OFFICERS.has(role)) {
          printError('Usage: n1 evolve audit <engineering|security|bridge> [--threshold N] [--force]', asJson);
          return 1;
        }
        const threshold = parsePositiveIntFlag(flagStr(flags, 'threshold'), 'threshold') ?? 5;
        const revertedIds = agent.auditOfficerRegressions(role, threshold, {
          forceRevertOnStrictnessDrop: flagBool(flags, 'force')
        });
        printOutput({ officer: role, threshold, revertedPracticeIds: revertedIds }, asJson);
        return 0;
      }
      if (sub === 'revert') {
        if (!requireInitialized(agent, workspace, asJson)) return 1;
        const role = positionals[1] as OfficerRole | undefined;
        const practiceId = positionals[2] ?? flagStr(flags, 'practice');
        if (!role || !VALID_OFFICERS.has(role) || !practiceId) {
          printError('Usage: n1 evolve revert <engineering|security|bridge> <practiceId> [--reason "..."]', asJson);
          return 1;
        }
        const reason = flagStr(flags, 'reason') ?? 'Manually reverted via CLI';
        const eventId = agent.revertOfficerPractice(role, practiceId, reason);
        printOutput({ officer: role, practiceId, reverted: true, eventId }, asJson);
        return 0;
      }

      const file = flagStr(flags, 'file') ?? positionals[0];
      if (!file) {
        printError('Usage: n1 evolve --file <proposal.json> [--allow-exec]', asJson);
        return 1;
      }
      const resolvedFile = path.resolve(file);
      const rawJson = readTextFileSafe(resolvedFile, 5_000_000);
      if (rawJson === null) {
        throw new CliInputError(`Proposal file not found or unreadable regular file: ${resolvedFile}`);
      }
      // Do NOT redact proposal test fixtures before matcher verification
      const proposal = parsePlainJsonObject(
        rawJson,
        resolvedFile,
        false
      ) as unknown as KnowledgeUpdateProposal;
      const verdict = agent.proposeKnowledgeUpdate(proposal, {
        allowCommandExecution: flagBool(flags, 'allow-exec')
      });
      printOutput(verdict, asJson);
      return verdict.accepted ? 0 : 2;
    }

    case 'sync': {
      if (!requireInitialized(agent, workspace, asJson)) return 1;
      const dir = positionals[0] ?? 'both';
      if (dir !== 'push' && dir !== 'pull' && dir !== 'both') {
        throw new CliInputError(`Invalid sync direction "${dir}". Expected push, pull, or both.`);
      }
      const push = dir === 'push' || dir === 'both' ? await agent.syncPush() : [];
      const pull = dir === 'pull' || dir === 'both' ? await agent.syncPull() : [];
      printOutput({ push, pull }, asJson);
      const hasErrors =
        push.some((r) => r.errors.length > 0) || pull.some((r) => r.errors.length > 0);
      return hasErrors ? 2 : 0;
    }

    case 'verify': {
      if (!requireInitialized(agent, workspace, asJson)) return 1;
      const report = await agent.verifyIntegrity(!flagBool(flags, 'local-only'));
      printOutput(report, asJson);
      return report.valid ? 0 : 2;
    }

    case 'ingest': {
      const file = positionals[0] ?? flagStr(flags, 'file');
      if (!file) {
        printError('Usage: n1 ingest <transcript.jsonl|notes.md> [--harness claude-code]', asJson);
        return 1;
      }
      const res = agent.ingestTranscript({
        filePath: file,
        harness: flagStr(flags, 'harness'),
        sessionId: flagStr(flags, 'session')
      });
      printOutput(res, asJson);
      return 0;
    }

    case 'git-hook': {
      const hook = positionals[0];
      if (!hook || !VALID_GIT_HOOKS.has(hook)) return 1;
      const hookArgs = passthrough.length > 0 ? passthrough : positionals.slice(1);
      const ev = recordGitHookEvent(agent.store, hook as SupportedGitHook, hookArgs);
      if (asJson) printOutput(ev, true);
      return 0;
    }

    case 'record-shell-failure': {
      if (!agent.store.isInitialized()) return 0;
      const cmdRaw = process.env.N1_SHELL_CMD ?? flagStr(flags, 'command') ?? '';
      const exitCodeRaw = process.env.N1_SHELL_EXIT ?? flagStr(flags, 'exit-code') ?? '1';
      const shellName = process.env.N1_SHELL_NAME ?? 'shell';
      if (!cmdRaw) return 0;
      const cmd = redactSecrets(cmdRaw);
      const parsedExit = Number.parseInt(exitCodeRaw, 10);
      const exitCode = Number.isFinite(parsedExit) ? parsedExit : 1;
      const ev = agent.recordEvent({
        type: exitCode >= 128 ? 'exec.crashed' : 'exec.failed',
        actor: { kind: 'human', id: process.env.USER ?? 'operator' },
        harness: shellName,
        summary: `Command failed (exit ${exitCode}): ${cmd.slice(0, 140)}`,
        tags: ['exec', 'shell-hook', exitCode >= 128 ? 'crash' : 'failure'],
        payload: {
          command: cmd,
          exitCode
        }
      });
      if (asJson) printOutput(ev, true);
      return 0;
    }

    case 'shell-hook': {
      const requestedShell = positionals[0] ?? 'bash';
      if (requestedShell !== 'bash' && requestedShell !== 'zsh') {
        throw new CliInputError(
          `Unsupported shell "${requestedShell}" for shell-hook. Allowed: bash, zsh`
        );
      }
      process.stdout.write(generateShellHook(requestedShell) + '\n');
      return 0;
    }

    case 'shims': {
      const name = agent.store.readConfig()?.workspaceName ?? path.basename(workspace);
      const targets: Array<'agents' | 'claude' | 'cursor' | 'copilot' | 'mcp' | 'claude-hooks'> = [
        'agents',
        'claude',
        'cursor',
        'copilot',
        'mcp',
        ...(flagBool(flags, 'with-hooks') ? (['claude-hooks'] as const) : [])
      ];
      const res = installHarnessShims(workspace, name, targets);
      printOutput(res, asJson);
      return 0;
    }

    case 'bridge': {
      const sub = positionals[0] ?? 'status';
      const formatEnvelopeLine = (env: BridgeEnvelope): string => {
        if (env.topic === 'lessons' && env.lessonAction === 'applied' && env.lessonUsage) {
          const count = env.lesson?.appliedCount ?? 1;
          return `[#${env.seq} LESSON/triggered #${count} | ${env.lessonUsage.surface}/${env.lessonUsage.outcome}] ${env.lessonUsage.lessonTitle} (${env.lessonUsage.lessonId}) — ${env.lessonUsage.context}`;
        }
        if (env.topic === 'lessons' && env.lesson) {
          return `[#${env.seq} LESSON/${env.lessonAction ?? 'captured'}] ${env.lesson.title} (${env.lesson.severity}${env.lesson.verified ? ', verified' : ''}) — Prevention: ${env.lesson.preventionRule}`;
        }
        if (env.topic === 'updates' && env.release) {
          return `[#${env.seq} UPDATE/${env.releaseAction ?? 'available'}] Number One v${env.release.version} (installed: v${env.release.currentVersion}) — Upgrade: ${env.release.installCommand}`;
        }
        if (env.topic === 'directives' && env.directive) {
          return `[#${env.seq} DIRECTIVE/${env.directiveAction ?? 'issued'}] ${env.directive.title}: ${env.directive.directive}`;
        }
        if (env.topic === 'tasks' && env.taskStream) {
          const pct = env.taskStream.progressPct !== undefined ? ` ${env.taskStream.progressPct}%` : '';
          return `[#${env.seq} TASK/${env.taskAction ?? 'progress'}] ${env.taskStream.id} (${env.taskStream.status}${pct}, agent=${env.taskStream.agentId}): ${env.summary}`;
        }
        if (env.topic === 'agents' && env.agent) {
          return `[#${env.seq} AGENT/${env.agentAction ?? 'updated'}] ${env.agent.id} (${env.agent.name}, ${env.agent.role}, ${env.agent.status}): ${env.summary}`;
        }
        return `[#${env.seq} ${env.eventType}] ${env.summary}`;
      };

      if (sub === 'stop') {
        const res = agent.bridgeDaemon.stop();
        printOutput(res, asJson);
        return 0;
      }

      if (sub === 'status') {
        if (!requireInitialized(agent, workspace, asJson)) return 1;
        const status = agent.getBridgeStatus();
        if (asJson) {
          printOutput(status, true);
        } else {
          console.log(`Number One Real-Time Bridge (${workspace})`);
          if (status.tenant) {
            console.log(`  Tenant: ${status.tenant.slug} (${status.tenant.name}, owner: ${status.tenant.ownerId})`);
          }
          if (status.categories && status.categories.length > 0) {
            console.log(
              `  Categories (Bridge Groups): ${status.categories
                .map((c) => (c === status.primaryCategory ? `${c} [primary]` : c))
                .join(', ')}`
            );
          }
          if (status.manifestPath) {
            console.log(`  Bridge Manifest: ${status.manifestPath}`);
          }
          console.log(`  Running: ${status.running ? `yes (PID ${status.pid ?? 'in-process'})` : 'no (zero-daemon direct/MCP mode available)'}`);
          console.log(`  Stream Head: seq #${status.streamHeadSeq}`);
          console.log(
            `  Agents & Task Streams: ${status.activeAgentsCount ?? 0} active agent(s) (${status.agentsPropagated ?? 0} total) | ${status.activeTaskStreamsCount ?? 0} active task stream(s) (${status.tasksPropagated ?? 0} total)`
          );
          console.log(`  Installed Version: v${status.currentVersion} (${status.packageName})`);
          console.log(
            `  Latest Known Release: ${status.latestRelease ? `v${status.latestRelease.version} (${status.latestRelease.updateAvailable ? 'UPDATE AVAILABLE' : 'up to date'})` : 'none'}`
          );
          if (status.latestRelease?.updateAvailable) {
            console.log(`  Upgrade Command: ${status.latestRelease.installCommand}`);
          }
          console.log(`  Connected Harnesses: ${status.connectedHarnesses.length}`);
          for (const h of status.connectedHarnesses) {
            console.log(
              `    - ${h.harness} [${h.transport}] (${h.clientId}, seq #${h.lastDeliveredSeq}, topics: ${h.topics.join(',')})`
            );
          }
          if (status.socketPath) console.log(`  IPC Socket: ${status.socketPath}`);
          if (status.httpUrl) console.log(`  HTTP SSE URL: ${status.httpUrl}/events`);
          console.log(`  Live Feed: ${status.liveFeedPaths.feedMarkdown}`);
        }
        return 0;
      }

      if (sub === 'start') {
        if (!agent.store.isInitialized()) agent.attach({ installShims: false });
        const httpPortRaw = flagStr(flags, 'http-port');
        const httpPort =
          httpPortRaw !== undefined ? parseNonNegativeIntFlag(httpPortRaw, 'http-port', 0) : undefined;
        const httpHost = flagStr(flags, 'http-host');
        const allowRemoteBind = flagBool(flags, 'allow-remote-bind');
        const pollMs = parsePositiveIntFlag(flagStr(flags, 'poll-ms'), 'poll-ms');
        const releasePollMs = parsePositiveIntFlag(
          flagStr(flags, 'release-poll-ms'),
          'release-poll-ms'
        );
        const releaseFeedUrl = flagStr(flags, 'release-feed');
        const channelRaw = flagStr(flags, 'channel');
        const channel = channelRaw
          ? assertEnumFlag<'latest' | 'next' | 'beta' | 'rc'>(
              channelRaw,
              VALID_RELEASE_CHANNELS,
              'channel',
              'latest'
            )
          : undefined;
        const noReleaseWatch = flagBool(flags, 'no-release-watch');
        const noLiveFeed = flagBool(flags, 'no-live-feed');
        const allowPrivateHosts =
          flagBool(flags, 'allow-private-hosts') || process.env.N1_ALLOW_PRIVATE_HOSTS === '1';

        if (flagBool(flags, 'foreground')) {
          const cfg = agent.store.readConfig();
          const releaseWatchEnabled =
            !noReleaseWatch &&
            process.env.N1_OFFLINE !== '1' &&
            cfg?.bridge?.releaseWatch?.enabled !== false;

          const bridge = agent.createBridge({
            persistent: true,
            enableSocket: true,
            socketPath: flagStr(flags, 'socket'),
            http:
              httpPort !== undefined
                ? {
                    enabled: true,
                    host: httpHost ?? '127.0.0.1',
                    port: httpPort,
                    allowRemoteBind
                  }
                : undefined,
            pollIntervalMs: pollMs,
            syncLiveFeed: !noLiveFeed,
            releaseWatch: {
              enabled: releaseWatchEnabled,
              pollIntervalMs: releasePollMs,
              customFeedUrl: releaseFeedUrl,
              channel,
              includePrereleases: flagBool(flags, 'include-prereleases') || undefined,
              allowPrivateHosts
            }
          });

          const status = await bridge.start();
          if (asJson) {
            process.stdout.write(JSON.stringify({ event: 'bridge.started', status }) + '\n');
          } else {
            console.log(`Number One Bridge running for ${workspace} (Ctrl+C to stop)`);
            if (status.socketPath) console.log(`  IPC Socket: ${status.socketPath}`);
            if (status.httpUrl) console.log(`  HTTP SSE:   ${status.httpUrl}/events`);
            console.log(
              `  Release Watch: ${releaseWatchEnabled ? `enabled (channel: ${channel ?? 'latest'})` : 'disabled'}`
            );
          }

          bridge.subscribe(
            { harness: 'bridge-console', topics: ['lessons', 'updates', 'directives', 'agents', 'tasks'] },
            (env) => {
              if (asJson) {
                process.stdout.write(JSON.stringify(env) + '\n');
              } else {
                console.log(formatEnvelopeLine(env));
              }
            }
          );

          await new Promise<void>((resolve) => {
            const keepAlive = setInterval(() => {
              // Keep event loop alive until SIGINT/SIGTERM
            }, 60_000);
            let stopping = false;
            const shutdown = () => {
              if (stopping) return;
              stopping = true;
              clearInterval(keepAlive);
              process.removeListener('SIGINT', shutdown);
              process.removeListener('SIGTERM', shutdown);
              void bridge.stop().finally(() => resolve());
            };
            process.on('SIGINT', shutdown);
            process.on('SIGTERM', shutdown);
          });
          return 0;
        }

        const thisFile = fileURLToPath(import.meta.url);
        const daemonStatus = agent.bridgeDaemon.startDetached(thisFile, {
          httpPort,
          httpHost,
          allowRemoteBind,
          pollIntervalMs: pollMs,
          releasePollIntervalMs: releasePollMs,
          releaseFeedUrl,
          channel,
          noReleaseWatch,
          noLiveFeed
        });
        printOutput(daemonStatus, asJson);
        return 0;
      }

      if (sub === 'subscribe') {
        if (!requireInitialized(agent, workspace, asJson)) return 1;
        const rawTopics = flagList(flags, 'topics');
        for (const t of rawTopics) {
          if (!VALID_BRIDGE_TOPICS.has(t)) {
            throw new CliInputError(
              `Invalid topic "${t}" in --topics. Allowed: ${BRIDGE_TOPICS.join(', ')}`
            );
          }
        }
        const topics =
          rawTopics.length > 0 ? (rawTopics as BridgeTopic[]) : (['lessons', 'updates'] as BridgeTopic[]);
        const sinceSeqRaw = flagStr(flags, 'since-seq');
        const sinceSeq =
          sinceSeqRaw !== undefined ? parseNonNegativeIntFlag(sinceSeqRaw, 'since-seq', 0) : undefined;
        const harness = flagStr(flags, 'harness') ?? 'cli-subscriber';
        const tags = flagList(flags, 'tags');
        const pathPrefixes = flagList(flags, 'paths');
        const excludeSelfHarness = flagBool(flags, 'exclude-self');

        if (flagBool(flags, 'once')) {
          const envelopes = agent.getBridgeFeed({
            sinceSeq: sinceSeq ?? 0,
            topics,
            tags,
            pathPrefixes,
            harness,
            excludeSelfHarness
          });
          if (asJson) {
            printOutput(
              {
                streamHeadSeq: agent.store.getHead().lastSeq,
                count: envelopes.length,
                envelopes
              },
              true
            );
          } else if (envelopes.length === 0) {
            console.log('No propagated lessons or updates found after the requested sequence.');
          } else {
            for (const env of envelopes) {
              console.log(formatEnvelopeLine(env));
            }
          }
          return 0;
        }

        const socketPath = flagStr(flags, 'socket');
        const httpUrl = flagStr(flags, 'url');
        const mode = flagBool(flags, 'direct')
          ? 'direct'
          : httpUrl
            ? 'sse'
            : socketPath
              ? 'socket'
              : 'auto';

        const client = agent.createBridgeClient({
          harness,
          mode,
          topics,
          sinceSeq,
          tags,
          pathPrefixes,
          excludeSelfHarness,
          socketPath,
          httpUrl,
          allowPrivateHosts:
            flagBool(flags, 'allow-private-hosts') || process.env.N1_ALLOW_PRIVATE_HOSTS === '1',
          persistent: true,
          onWelcome: (info) => {
            if (!asJson) {
              console.log(
                `Subscribed to Number One Bridge via ${info.mode} (clientId=${info.clientId}, head=#${info.streamHeadSeq}, topics=${topics.join(',')})...`
              );
            }
          },
          onEnvelope: (env) => {
            if (asJson) {
              process.stdout.write(JSON.stringify(env) + '\n');
            } else {
              console.log(formatEnvelopeLine(env));
            }
          },
          onError: (err) => {
            printError(err.message, asJson);
          }
        });

        await client.connect();
        await new Promise<void>((resolve) => {
          const keepAlive = setInterval(() => {}, 60_000);
          const shutdown = () => {
            clearInterval(keepAlive);
            process.removeListener('SIGINT', shutdown);
            process.removeListener('SIGTERM', shutdown);
            client.disconnect();
            resolve();
          };
          process.on('SIGINT', shutdown);
          process.on('SIGTERM', shutdown);
        });
        return 0;
      }

      if (sub === 'check-updates') {
        const channelRaw = flagStr(flags, 'channel');
        const channel = channelRaw
          ? assertEnumFlag<'latest' | 'next' | 'beta' | 'rc'>(
              channelRaw,
              VALID_RELEASE_CHANNELS,
              'channel',
              'latest'
            )
          : undefined;
        const result = await agent.checkForUpdates({
          channel,
          customFeedUrl: flagStr(flags, 'feed'),
          customFeedFile: flagStr(flags, 'feed-file'),
          npmRegistryUrl: flagStr(flags, 'npm-registry'),
          githubApiBaseUrl: flagStr(flags, 'github-api'),
          includePrereleases: flagBool(flags, 'include-prereleases') || undefined,
          recordEvent: !flagBool(flags, 'no-record'),
          forceRecord: flagBool(flags, 'force'),
          allowPrivateHosts:
            flagBool(flags, 'allow-private-hosts') || process.env.N1_ALLOW_PRIVATE_HOSTS === '1',
          harness: flagStr(flags, 'harness') ?? 'cli'
        });
        if (asJson) {
          printOutput(result, true);
        } else if (result.updateAvailable && result.release) {
          console.log(
            `Update available: Number One v${result.release.version} (installed: v${result.currentVersion})`
          );
          console.log(`  Upgrade: ${result.release.installCommand}`);
          if (result.release.releaseUrl) console.log(`  Notes:   ${result.release.releaseUrl}`);
          if (result.recordedEvent) {
            console.log(`  Propagated via stream event #${result.recordedEvent.seq} (${result.recordedEvent.id})`);
          }
        } else {
          console.log(
            `Number One v${result.currentVersion} is up to date${result.latestVersion ? ` (latest: v${result.latestVersion})` : ''}.`
          );
          if (result.errors.length > 0) {
            for (const e of result.errors) console.error(`  Warning: ${e}`);
          }
        }
        return 0;
      }

      if (sub === 'announce-update') {
        const version = flagStr(flags, 'version') ?? positionals[1];
        if (!version) {
          printError(
            'Usage: n1 bridge announce-update --version <semver> [--notes "..."] [--tag latest] [--url "..."] [--sha256 "..."] [--force]',
            asJson
          );
          return 1;
        }
        const result = agent.announceRelease({
          version,
          packageName: flagStr(flags, 'package'),
          releaseTag: flagStr(flags, 'release-tag'),
          npmTag: flagStr(flags, 'tag'),
          isPrerelease: flagBool(flags, 'include-prereleases') || undefined,
          releaseUrl: flagStr(flags, 'url'),
          tarballUrl: flagStr(flags, 'tarball'),
          checksumSha256: flagStr(flags, 'sha256'),
          releaseNotes: flagStr(flags, 'notes'),
          harness: flagStr(flags, 'harness') ?? 'cli',
          force: flagBool(flags, 'force')
        });
        printOutput(result, asJson);
        return 0;
      }

      if (sub === 'apply-update') {
        const result = await agent.applyUpdate({
          version: flagStr(flags, 'version') ?? positionals[1],
          packageName: flagStr(flags, 'package'),
          registryUrl: flagStr(flags, 'registry'),
          allowPrivateHosts:
            flagBool(flags, 'allow-private-hosts') || process.env.N1_ALLOW_PRIVATE_HOSTS === '1',
          dryRun: flagBool(flags, 'dry-run'),
          harness: flagStr(flags, 'harness') ?? 'cli'
        });
        printOutput(result, asJson);
        return result.applied || result.dryRun ? 0 : 1;
      }

      if (sub === 'login') {
        const profileDir = flagStr(flags, 'profile-dir');
        const explicitUrl = flagStr(flags, 'bridge-url') ?? flagStr(flags, 'url') ?? positionals[1];
        const cfg = agent.store.isInitialized() ? agent.store.readConfig() : null;
        const storedAuth = resolveStoredBridgeAuth({ bridgeUrl: explicitUrl, profileDir });
        const bridgeUrl =
          explicitUrl?.trim() ||
          process.env.N1_BRIDGE_URL?.trim() ||
          cfg?.bridge?.remoteUrl?.trim() ||
          storedAuth.bridgeUrl ||
          undefined;
        if (!bridgeUrl) {
          throw new CliInputError(
            'Usage: n1 bridge login --bridge-url <http(s)://host:port> [--allow-private-hosts] [--key-file <file> | --email <email> | --token <token>] [--no-browser] [--default]'
          );
        }

        let password = flagStr(flags, 'password');
        if (!password && flagBool(flags, 'password-stdin')) {
          const chunks: Buffer[] = [];
          let totalBytes = 0;
          const maxPasswordBytes = 4096;
          for await (const chunk of process.stdin) {
            const buf = Buffer.isBuffer(chunk) ? chunk : Buffer.from(String(chunk), 'utf8');
            if (totalBytes + buf.length > maxPasswordBytes) {
              chunks.push(buf.subarray(0, maxPasswordBytes - totalBytes));
              break;
            }
            chunks.push(buf);
            totalBytes += buf.length;
          }
          password = Buffer.concat(chunks).toString('utf8');
          while (password.endsWith('\n') || password.endsWith('\r')) {
            password = password.slice(0, -1);
          }
        }
        const timeoutMs = parsePositiveIntFlag(flagStr(flags, 'timeout-ms'), 'timeout-ms');
        const allowPrivateHosts =
          flagBool(flags, 'allow-private-hosts') ||
          process.env.N1_ALLOW_PRIVATE_HOSTS === '1' ||
          storedAuth.allowPrivateHosts;

        let result;
        try {
          result = await loginToRemoteBridge({
            bridgeUrl,
            allowPrivateHosts,
            token: flagStr(flags, 'token'),
            keyFilePath: flagStr(flags, 'key-file'),
            deviceKey: flagStr(flags, 'device-key'),
            email: flagStr(flags, 'email'),
            password,
            label: flagStr(flags, 'label'),
            client: 'numberone-cli',
            setDefault: flagBool(flags, 'default') || undefined,
            noBrowser: flagBool(flags, 'no-browser'),
            profileDir,
            timeoutMs,
            onVerificationPrompt: ({ userCode, verificationUrl }) => {
              if (!asJson) {
                console.log(`\nOpen this URL in your browser to approve CLI login (code: ${userCode}):`);
                console.log(`  ${verificationUrl}\n`);
                console.log('Waiting for approval (sign in with Google, 1-Click Device Key, or Local Auth)...');
              }
            }
          });
        } catch (err) {
          throw new CliInputError(err instanceof Error ? err.message : String(err));
        }

        if (asJson) {
          printOutput(result, true);
        } else {
          console.log(
            `Signed in to NumberOne Bridge (${result.bridgeUrl}) as ${result.displayName} (${result.principalId}${result.isSystemAdmin ? ', system_admin' : ''}).`
          );
          console.log(
            `  Saved to ${result.credentialsFile} (mode 0600${result.isDefault ? ', default Bridge' : ''}) — survives all future n1 updates.`
          );
        }
        return 0;
      }

      if (sub === 'whoami') {
        const profileDir = flagStr(flags, 'profile-dir');
        const result = await checkRemoteBridgeWhoami({
          bridgeUrl: flagStr(flags, 'bridge-url') ?? flagStr(flags, 'url') ?? positionals[1],
          token: flagStr(flags, 'token'),
          principal: flagStr(flags, 'principal'),
          allowPrivateHosts:
            flagBool(flags, 'allow-private-hosts') || process.env.N1_ALLOW_PRIVATE_HOSTS === '1',
          profileDir,
          offline: flagBool(flags, 'offline')
        });

        if (asJson) {
          printOutput(result, true);
        } else {
          console.log(`Bridge Credentials File: ${result.credentialsFile}`);
          console.log(`Default Bridge URL:      ${result.defaultBridgeUrl ?? '(none)'}`);
          console.log(`Target Bridge URL:       ${result.targetBridgeUrl ?? '(none)'} (source: ${result.authSource})`);
          if (result.actor) {
            console.log(
              `Authenticated As:        ${result.actor.displayName} (${result.actor.principalId}${result.actor.isSystemAdmin ? ', system_admin' : ''})`
            );
          } else {
            console.log(`Authenticated:           no${result.error ? ` (${result.error})` : ''}`);
          }
          if (result.savedBridges.length > 0) {
            console.log(`Saved Bridges (${result.savedBridges.length}):`);
            for (const b of result.savedBridges) {
              console.log(
                `  ${b.isDefault ? '*' : ' '} ${b.bridgeUrl} — ${b.principalId ?? 'unknown'}${b.label ? ` [${b.label}]` : ''}`
              );
            }
          }
        }
        return result.authenticated || flagBool(flags, 'offline') || result.authSource === 'none' ? 0 : 1;
      }

      if (sub === 'logout') {
        const profileDir = flagStr(flags, 'profile-dir');
        const result = await logoutFromRemoteBridge({
          bridgeUrl: flagStr(flags, 'bridge-url') ?? flagStr(flags, 'url') ?? positionals[1],
          all: flagBool(flags, 'all'),
          revoke: !flagBool(flags, 'no-revoke'),
          allowPrivateHosts:
            flagBool(flags, 'allow-private-hosts') || process.env.N1_ALLOW_PRIVATE_HOSTS === '1',
          profileDir
        });
        if (asJson) {
          printOutput(result, true);
        } else if (result.removedBridges.length === 0) {
          console.log('No saved Bridge credentials matched.');
        } else {
          console.log(
            `Removed ${result.removedBridges.length} saved Bridge credential(s) from ${result.credentialsFile}${
              result.revokedTokenIds.length > 0
                ? ` (revoked ${result.revokedTokenIds.length} token(s) on Bridge)`
                : ''
            }.`
          );
          for (const w of result.warnings) {
            console.log(`  warning: ${w}`);
          }
        }
        return 0;
      }

      if (sub === 'push' || sub === 'verify-flow') {
        const projectsDirs = flagList(flags, 'projects-dir');
        const explicitProjects = flagList(flags, 'project');
        const extraPositionals = positionals.slice(1).filter(Boolean);
        const workspaces = [...explicitProjects, ...extraPositionals];
        const hasExplicitScope = projectsDirs.length > 0 || workspaces.length > 0;
        const maxDepth = parseNonNegativeIntFlag(flagStr(flags, 'max-depth'), 'max-depth', 4);
        const batchSize = parsePositiveIntFlag(flagStr(flags, 'batch-size'), 'batch-size');
        const timeoutMs = parsePositiveIntFlag(flagStr(flags, 'timeout-ms'), 'timeout-ms');

        let report: BridgeFleetFlowReport;
        try {
          report = await verifyMultiProjectBridgeFlow({
            bridgeUrl: flagStr(flags, 'bridge-url') ?? flagStr(flags, 'url'),
            token: flagStr(flags, 'token'),
            principal: flagStr(flags, 'principal'),
            profileDir: flagStr(flags, 'profile-dir'),
            allowPrivateHosts:
              flagBool(flags, 'allow-private-hosts') || process.env.N1_ALLOW_PRIVATE_HOSTS === '1',
            workspaces: hasExplicitScope ? workspaces : [workspace],
            projectsDirs,
            maxDepth,
            batchSize,
            timeoutMs,
            noPush: sub === 'verify-flow' && flagBool(flags, 'no-push'),
            liveProbe: flagBool(flags, 'live-probe'),
            dryRun: flagBool(flags, 'dry-run')
          });
        } catch (err) {
          throw new CliInputError(err instanceof Error ? err.message : String(err));
        }

        if (asJson) {
          printOutput(report, true);
        } else {
          const statusLabel = report.ok ? 'PASS' : 'FAIL';
          console.log(`Number One Bridge Flow Verification [${statusLabel}] -> ${report.bridgeUrl}`);
          if (report.bridgeHealth) {
            console.log(
              `  Bridge Health: ${report.bridgeHealth.status} (${report.bridgeHealth.service}${report.bridgeHealth.version ? ` v${report.bridgeHealth.version}` : ''}, journal seq #${report.bridgeHealth.journalLastSeq})`
            );
          }
          if (report.actor) {
            console.log(
              `  Authenticated As: ${report.actor.principalId} (${report.actor.isSystemAdmin ? 'system_admin' : report.actor.authMethod})`
            );
          }
          console.log(
            `  SSE Control Plane: ${report.sseSnapshotVerified ? `verified (${report.sseVisibleStreamCount} visible stream(s))` : 'NOT VERIFIED'}${
              report.liveProbeVerified !== null
                ? ` | Live Probe: ${report.liveProbeVerified ? 'PASSED' : 'FAILED'}`
                : ''
            }`
          );
          console.log(
            `  Projects: ${report.syncedProjectsCount}/${report.discoveredProjectsCount} flowing (tenants created: ${report.totals.tenantsProvisioned}, groups created: ${report.totals.groupsProvisioned}, repos registered: ${report.totals.reposRegistered}, events accepted: ${report.totals.eventsAccepted}, dup: ${report.totals.eventsDuplicate})`
          );
          for (const p of report.projects) {
            const mark = p.ok ? 'OK  ' : 'FAIL';
            const probeInfo =
              p.liveProbeReceivedViaSse === null
                ? ''
                : ` | probe=${p.liveProbeReceivedViaSse ? 'sse-ok' : 'missed'}`;
            console.log(
              `    [${mark}] ${p.tenantSlug}/${p.primaryCategory}/${p.repoSlug} — local=${p.localEventsTotal} remote=${p.remoteTotalEvents} chain=${p.remoteChainIntegrity ?? 'n/a'} sse=${p.inSseSnapshot ? 'yes' : 'no'}${probeInfo}`
            );
            for (const w of p.warnings) {
              console.log(`           warning: ${w}`);
            }
            if (p.error) {
              console.log(`           error: ${p.error}`);
            }
          }
          for (const e of report.errors) {
            console.log(`  Error: ${e}`);
          }
        }
        return report.ok ? 0 : 2;
      }

      if (sub === 'deduplicate' || sub === 'dedup') {
        const timeoutMs = parsePositiveIntFlag(flagStr(flags, 'timeout-ms'), 'timeout-ms');
        let report: RemoteBridgeDeduplicateReport;
        try {
          report = await deduplicateRemoteBridge({
            workspaceRoot: workspace,
            bridgeUrl: flagStr(flags, 'bridge-url') ?? flagStr(flags, 'url'),
            token: flagStr(flags, 'token'),
            principal: flagStr(flags, 'principal'),
            profileDir: flagStr(flags, 'profile-dir'),
            allowPrivateHosts:
              flagBool(flags, 'allow-private-hosts') || process.env.N1_ALLOW_PRIVATE_HOSTS === '1',
            timeoutMs,
            dryRun: flagBool(flags, 'dry-run')
          });
        } catch (err) {
          throw new CliInputError(err instanceof Error ? err.message : String(err));
        }

        if (asJson) {
          printOutput(report, true);
        } else {
          const modeLabel = report.dryRun ? 'DRY-RUN' : 'APPLIED';
          console.log(
            `Number One Bridge Deduplication [${report.ok ? 'OK' : 'FAIL'} · ${modeLabel}] -> ${report.bridgeUrl}`
          );
          console.log(
            `  Scanned: ${report.totals.tenantsScanned} tenant(s), ${report.totals.groupsScanned} categor(ies), ${report.totals.reposScanned} stream(s)`
          );
          console.log(
            `  Duplicates: tenants=${report.totals.duplicateTenantsFound} (merged=${report.totals.duplicateTenantsMerged}), streams=${report.totals.duplicateReposFound} (merged=${report.totals.duplicateReposMerged}), categories=${report.totals.duplicateGroupsFound} (removed=${report.totals.duplicateGroupsRemoved})`
          );
          for (const t of report.duplicateTenants) {
            console.log(
              `    [TENANT ${t.applied ? 'MERGED' : report.dryRun ? 'PLAN  ' : 'ERROR '}] ${t.sourceSlug} (${t.sourceTenantId}) -> ${t.targetSlug} (${t.targetTenantId}) — ${t.reason}`
            );
          }
          for (const r of report.duplicateRepos) {
            console.log(
              `    [STREAM ${r.applied ? 'MERGED' : report.dryRun ? 'PLAN  ' : 'ERROR '}] ${r.sourceSlug} (${r.sourceRepoId}) -> ${r.targetSlug} (${r.targetRepoId}) — ${r.reason}`
            );
          }
          for (const g of report.duplicateGroups) {
            console.log(
              `    [GROUP  ${g.applied ? 'CLEAN ' : report.dryRun ? 'PLAN  ' : 'ERROR '}] ${g.sourceSlug} (${g.sourceGroupId}) -> ${g.targetSlug} (${g.targetGroupId}) — ${g.reason}`
            );
          }
          for (const w of report.warnings) {
            console.log(`  Warning: ${w}`);
          }
          for (const e of report.errors) {
            console.log(`  Error: ${e}`);
          }
        }
        return report.ok ? 0 : 2;
      }

      printError(
        'Usage: n1 bridge <start|stop|status|subscribe|check-updates|announce-update|apply-update|login|whoami|logout|push|verify-flow|deduplicate> [options]',
        asJson
      );
      return 1;
    }

    case 'mcp': {
      const rawProfile = (flagStr(flags, 'profile') ?? process.env.N1_MCP_PROFILE ?? 'full').trim().toLowerCase();
      const profile = rawProfile === 'slim' ? 'slim' : 'full';
      const autoWorkspace =
        flagBool(flags, 'auto-workspace') ||
        process.env.N1_MCP_AUTO_WORKSPACE === '1' ||
        process.env.N1_MCP_AUTO_WORKSPACE === 'true';
      const allowWorkspaceOverride =
        autoWorkspace ||
        flagBool(flags, 'allow-workspace-override') ||
        process.env.N1_MCP_ALLOW_WORKSPACE_OVERRIDE === '1';
      const verbose = flagBool(flags, 'verbose') || flagBool(flags, 'full-payloads');
      const prettyJson = flagBool(flags, 'pretty');
      const maxBytesRaw = flagStr(flags, 'max-bytes') ?? process.env.N1_MCP_MAX_BYTES;
      const maxResponseBytes = parsePositiveIntFlag(maxBytesRaw, 'max-bytes');
      const server = new NumberOneMcpServer(agent, {
        profile,
        compactResponses: !verbose,
        ...(maxResponseBytes !== undefined ? { maxResponseBytes } : {}),
        autoWorkspace,
        allowWorkspaceOverride,
        prettyJson
      });
      await server.startStdio();
      return 0;
    }

    default:
      printError(`Unknown command: ${command}`, asJson);
      if (!asJson) printHelp();
      return 1;
  }
}

function isInvokedAsCli(): boolean {
  const invoked = process.argv[1];
  if (!invoked) return false;
  const base = path.basename(invoked);
  if (base === 'numberone' || base === 'n1') return true;
  try {
    const invokedReal = fs.realpathSync(invoked);
    const selfReal = fs.realpathSync(fileURLToPath(import.meta.url));
    return invokedReal === selfReal;
  } catch {
    return path.resolve(invoked) === fileURLToPath(import.meta.url);
  }
}

if (isInvokedAsCli()) {
  runCli(process.argv.slice(2))
    .then((code) => {
      if (code !== 0) process.exitCode = code;
    })
    .catch((err) => {
      const rawArgs = process.argv.slice(2);
      const ddIdx = rawArgs.indexOf('--');
      const preDashArgs = ddIdx === -1 ? rawArgs : rawArgs.slice(0, ddIdx);
      const wantsJson = preDashArgs.includes('--json') || preDashArgs.includes('--json=true');
      printError(err instanceof Error ? err.message : String(err), wantsJson);
      process.exitCode = 1;
    });
}
