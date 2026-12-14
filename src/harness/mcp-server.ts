import fs from 'node:fs';
import path from 'node:path';
import { fileURLToPath } from 'node:url';
import { removeHarnessPresence, writeHarnessPresence } from '../bridge/presence.js';
import {
  getInstalledNumberOneVersion,
  getInstalledPackageName,
  isNewerVersion
} from '../bridge/semver.js';
import { buildBridgeEnvelope } from '../bridge/stream-bridge.js';
import { StreamTailWatcher } from '../bridge/stream-tailer.js';
import { BRIDGE_TOPICS, BridgeTopic, PropagatedReleaseInfo } from '../bridge/types.js';
import {
  DEFAULT_MCP_MAX_BYTES,
  formatCompactArbitrationResult,
  formatCompactConsultationResult
} from '../core/authority-engine.js';
import { ContinuousLessonConsumer, LessonConsumeEvent } from '../core/lesson-consumer.js';
import {
  LESSON_SOURCE_KINDS,
  LESSON_TRIGGER_OUTCOMES,
  LESSON_TRIGGER_SURFACES,
  LessonSourceKind,
  LessonTriggerOutcome,
  LessonTriggerSurface,
  OfficerRole,
  StreamEvent
} from '../core/types.js';
import { generateUlid } from '../core/ulid.js';
import { KnowledgeUpdateProposal } from '../crew/types.js';
import { redactSecrets } from '../utils/redactor.js';
import { NumberOneAgent } from './number-one.js';

interface JsonRpcRequest {
  jsonrpc: '2.0';
  id?: string | number | null;
  method: string;
  params?: Record<string, unknown>;
}

interface JsonRpcResponse {
  jsonrpc: '2.0';
  id: string | number | null;
  result?: unknown;
  error?: { code: number; message: string; data?: unknown };
}

export interface JsonRpcNotification {
  jsonrpc: '2.0';
  method: string;
  params?: Record<string, unknown>;
}

const MCP_LOG_LEVEL_RANK: Record<string, number> = {
  debug: 0,
  info: 1,
  notice: 2,
  warning: 3,
  error: 4,
  critical: 5,
  alert: 6,
  emergency: 7
};

const VALID_BRIDGE_TOPIC_SET = new Set<string>(BRIDGE_TOPICS);
const VALID_LESSON_SOURCE_SET = new Set<string>(LESSON_SOURCE_KINDS);
const VALID_LESSON_SURFACE_SET = new Set<string>(LESSON_TRIGGER_SURFACES);
const VALID_LESSON_OUTCOME_SET = new Set<string>(LESSON_TRIGGER_OUTCOMES);

/**
 * Non-privileged stream event types that an L4 AI session over MCP may record directly.
 * Privileged SoR / Officer / Execution / Directive / Release mutations MUST flow through their
 * dedicated validated engines or local operator CLI — never forged raw via MCP.
 */
const MCP_ALLOWED_RECORD_TYPES = new Set<string>([
  'chat.turn',
  'chat.thinking',
  'attempt.failed',
  'issue.opened',
  'issue.updated',
  'decision.recorded'
]);

function validateMcpWhitepaperConfigPath(raw: unknown): string | undefined {
  if (typeof raw !== 'string') return undefined;
  const trimmed = raw.trim();
  if (!trimmed) return undefined;
  if (
    trimmed.includes('\0') ||
    trimmed.startsWith('/') ||
    trimmed.startsWith('\\') ||
    /^[A-Za-z]:/.test(trimmed)
  ) {
    throw new Error(`MCP whitepaper configPath must be a workspace-relative .numberone/*.json path: "${trimmed}"`);
  }
  const normalized = path.posix
    .normalize(trimmed.replace(/\\/g, '/'))
    .replace(/^(?:\.\/)+/, '');
  if (
    normalized === '..' ||
    normalized.startsWith('../') ||
    !normalized.startsWith('.numberone/') ||
    !normalized.endsWith('.json')
  ) {
    throw new Error(
      `MCP whitepaper configPath is restricted to .numberone/*.json (L4 trust boundary): "${trimmed}"`
    );
  }
  return normalized;
}

export type McpToolProfile = 'full' | 'slim';

export interface NumberOneMcpServerOptions {
  /** Tool exposure profile: 'full' (all 27 tools, default) or 'slim' (6 core tools). */
  profile?: McpToolProfile;
  /** Compact brief/consult/arbitrate responses to stay under inline context caps (default: true). */
  compactResponses?: boolean;
  /** Hard UTF-8 byte cap for compact brief/consult/arbitrate responses (default: 6000). */
  maxResponseBytes?: number;
  /** Opt-in: allow callers to pass `workspace` argument or MCP initialize `rootUri` to switch workspaces. */
  allowWorkspaceOverride?: boolean;
  /** Opt-in: auto-route via MCP initialize rootUri / `workspace` arg and refuse to leak unattached/other workspaces. */
  autoWorkspace?: boolean;
  /** Pretty-print JSON tool responses (default: false to save whitespace tokens). */
  prettyJson?: boolean;
}

export const SLIM_MCP_TOOL_NAMES = new Set<string>([
  'consult_number_one',
  'get_authoritative_brief',
  'arbitrate_action',
  'capture_lesson',
  'record_stream_event',
  'verify_integrity'
]);

const SLIM_MCP_RESOURCE_URIS = new Set<string>([
  'numberone://brief',
  'numberone://lessons',
  'numberone://lesson-usage',
  'numberone://bridge-status'
]);

function normalizeWorkspacePathKey(rawPath: string): string {
  const resolved = path.resolve(rawPath);
  return process.platform === 'win32' ? resolved.toLowerCase() : resolved;
}

function fileUriToLocalPath(rawUri: string): string | null {
  const trimmed = rawUri.trim();
  if (!trimmed) return null;
  if (/^file:\/\//i.test(trimmed)) {
    try {
      return path.resolve(fileURLToPath(trimmed));
    } catch {
      return null;
    }
  }
  if (!trimmed.includes('\0')) {
    return path.resolve(trimmed);
  }
  return null;
}

const SERVER_VERSION = getInstalledNumberOneVersion();

const MCP_TOOLS = [
  {
    name: 'get_authoritative_brief',
    description:
      'Returns compact Number One System of Record (SoR) brief (<=6KB default; pass verbose=true for full). Supersedes ephemeral session context.',
    inputSchema: {
      type: 'object',
      properties: {
        workspace: { type: 'string', description: 'Optional workspace root path (requires --auto-workspace or --allow-workspace-override).' },
        focusPaths: { type: 'array', items: { type: 'string' } },
        verbose: { type: 'boolean' },
        maxBytes: { type: 'number' }
      }
    }
  },
  {
    name: 'consult_number_one',
    description:
      'Consults institutional memory (lessons learned, failed attempts, crashes, active directives) for a targeted intent/paths. Compact <=6KB by default.',
    inputSchema: {
      type: 'object',
      properties: {
        workspace: { type: 'string', description: 'Optional workspace root path.' },
        intent: { type: 'string' },
        targetPaths: { type: 'array', items: { type: 'string' } },
        errorText: { type: 'string' },
        command: { type: 'string' },
        tags: { type: 'array', items: { type: 'string' } },
        reportTriggers: { type: 'boolean' },
        verbose: { type: 'boolean' },
        maxBytes: { type: 'number' }
      }
    }
  },
  {
    name: 'arbitrate_action',
    description:
      'Submits a proposed plan, command, or edit for Number One arbitration (APPROVE, APPROVE_WITH_CONDITIONS, OVERRIDE, BLOCK). Compact <=6KB by default.',
    inputSchema: {
      type: 'object',
      required: ['action', 'intent'],
      properties: {
        workspace: { type: 'string', description: 'Optional workspace root path.' },
        action: { type: 'string' },
        intent: { type: 'string' },
        targetPaths: { type: 'array', items: { type: 'string' } },
        command: { type: 'string' },
        proposedApproach: { type: 'string' },
        sessionAssumptions: { type: 'array', items: { type: 'string' } },
        tags: { type: 'array', items: { type: 'string' } },
        harness: { type: 'string' },
        recordAuditEvent: { type: 'boolean' },
        verbose: { type: 'boolean' },
        maxBytes: { type: 'number' }
      }
    }
  },
  {
    name: 'record_stream_event',
    description:
      'Appends an immutable non-privileged event (chat.turn, chat.thinking, attempt.failed, issue.opened, issue.updated, decision.recorded) to the workspace stream.',
    inputSchema: {
      type: 'object',
      required: ['type', 'summary'],
      properties: {
        workspace: { type: 'string', description: 'Optional workspace root path.' },
        type: {
          type: 'string',
          enum: Array.from(MCP_ALLOWED_RECORD_TYPES)
        },
        summary: { type: 'string' },
        harness: { type: 'string' },
        sessionId: { type: 'string' },
        affectedPaths: { type: 'array', items: { type: 'string' } },
        tags: { type: 'array', items: { type: 'string' } },
        payload: { type: 'object' }
      }
    }
  },
  {
    name: 'record_prompt',
    description:
      'Stores a complete prompt execution trace (input, inference/thinking, and output) in the event-sourced Number One stream and publishes it over the Bridge for real-time consumption.',
    inputSchema: {
      type: 'object',
      required: ['input', 'output'],
      properties: {
        input: { type: 'string' },
        inference: { type: 'string' },
        thinking: { type: 'string' },
        output: { type: 'string' },
        model: { type: 'string' },
        latencyMs: { type: 'number' },
        harness: { type: 'string' },
        sessionId: { type: 'string' },
        promptId: { type: 'string' },
        affectedPaths: { type: 'array', items: { type: 'string' } },
        tags: { type: 'array', items: { type: 'string' } }
      }
    }
  },
  {
    name: 'capture_lesson',
    description: 'Records a durable Lesson Learned including root cause, failed approaches to avoid, and prevention rule.',
    inputSchema: {
      type: 'object',
      required: ['title', 'problem', 'rootCause', 'resolution', 'preventionRule'],
      properties: {
        workspace: { type: 'string', description: 'Optional workspace root path.' },
        title: { type: 'string' },
        problem: { type: 'string' },
        rootCause: { type: 'string' },
        resolution: { type: 'string' },
        preventionRule: { type: 'string' },
        failedApproaches: { type: 'array', items: { type: 'string' } },
        errorSignatures: { type: 'array', items: { type: 'string' } },
        affectedPaths: { type: 'array', items: { type: 'string' } },
        tags: { type: 'array', items: { type: 'string' } },
        severity: { type: 'string', enum: ['low', 'medium', 'high', 'critical'] }
      }
    }
  },
  {
    name: 'report_lesson_used',
    description:
      'Reports that a particular consumed lesson (workspace, global profile, core invariant, or Bridge lesson) was used or triggered, appending an immutable lesson.applied event and propagating over Bridge.',
    inputSchema: {
      type: 'object',
      properties: {
        lessonId: { type: 'string' },
        lessonTitle: { type: 'string' },
        outcome: { type: 'string', enum: [...LESSON_TRIGGER_OUTCOMES] },
        surface: { type: 'string', enum: [...LESSON_TRIGGER_SURFACES] },
        context: { type: 'string' },
        affectedPaths: { type: 'array', items: { type: 'string' } },
        tags: { type: 'array', items: { type: 'string' } },
        agentId: { type: 'string' },
        taskStreamId: { type: 'string' },
        sessionId: { type: 'string' }
      }
    }
  },
  {
    name: 'get_lesson_usage_report',
    description:
      'Returns the structured Lesson Usage & Trigger Report showing which consumed lessons have been triggered/applied, counts by surface/outcome/source, and recent trigger records.',
    inputSchema: {
      type: 'object',
      properties: {
        lessonId: { type: 'string' },
        surface: { type: 'string', enum: [...LESSON_TRIGGER_SURFACES] },
        outcome: { type: 'string', enum: [...LESSON_TRIGGER_OUTCOMES] },
        source: { type: 'string', enum: [...LESSON_SOURCE_KINDS] },
        harness: { type: 'string' },
        sinceSeq: { type: 'number' },
        limit: { type: 'number' }
      }
    }
  },
  {
    name: 'list_consumed_lessons',
    description:
      'Refreshes and returns all continuously consumed lessons (workspace stream, global user profile, and built-in core Number One invariants) hydrated with live applied/trigger counts.',
    inputSchema: {
      type: 'object',
      properties: {
        source: { type: 'string', enum: [...LESSON_SOURCE_KINDS] },
        verifiedOnly: { type: 'boolean' },
        tag: { type: 'string' },
        refresh: { type: 'boolean' }
      }
    }
  },
  {
    name: 'issue_directive',
    description:
      'Records an advisory directive proposal from an MCP session (blocking/mandatory L2 directives require Number One crew consensus or trusted local CLI).',
    inputSchema: {
      type: 'object',
      required: ['title', 'directive', 'rationale'],
      properties: {
        title: { type: 'string' },
        directive: { type: 'string' },
        rationale: { type: 'string' },
        scopePaths: { type: 'array', items: { type: 'string' } },
        scopeTags: { type: 'array', items: { type: 'string' } },
        forbiddenPatterns: { type: 'array', items: { type: 'string' } },
        requiredPatterns: { type: 'array', items: { type: 'string' } },
        severity: { type: 'string', enum: ['advisory'] }
      }
    }
  },
  {
    name: 'replay_workspace_state',
    description: 'Deterministically replays the event stream from genesis (or time-travels via untilSeq/untilTimestamp).',
    inputSchema: {
      type: 'object',
      properties: {
        untilSeq: { type: 'number' },
        untilTimestamp: { type: 'string' }
      }
    }
  },
  {
    name: 'get_documentary',
    description: 'Generates the chronological Documentary of the Workspace spanning sessions, harnesses, crashes, and lessons.',
    inputSchema: { type: 'object', properties: {} }
  },
  {
    name: 'assemble_crew',
    description:
      'Assembles Number One Bridge Crew in BMAD Party Mode (Engineering Officer, Security Officer, Bridge Officer) to audit, cross-verify challenges, and emit an authoritative ruling and remediation plan.',
    inputSchema: {
      type: 'object',
      required: ['topic'],
      properties: {
        topic: { type: 'string' },
        mode: { type: 'string', enum: ['roundtable', 'specialist', 'auto-triage'] },
        officers: { type: 'array', items: { type: 'string', enum: ['engineering', 'security', 'bridge'] } },
        targetPaths: { type: 'array', items: { type: 'string' } }
      }
    }
  },
  {
    name: 'propose_officer_evolution',
    description:
      'Submits a factually-proven expertise update for a Bridge Crew officer. Accepted ONLY if proven to increase that officer main KPI (shell benchmark execution disabled over MCP).',
    inputSchema: {
      type: 'object',
      required: ['officer', 'practice', 'proof'],
      properties: {
        officer: { type: 'string', enum: ['engineering', 'security', 'bridge'] },
        practice: { type: 'object' },
        proof: { type: 'object' }
      }
    }
  },
  {
    name: 'sync_persistence',
    description: 'Synchronizes distributed stream with configured GitHub/Jira Scrum backends while maintaining .numberone fallback integrity.',
    inputSchema: {
      type: 'object',
      properties: {
        direction: { type: 'string', enum: ['push', 'pull', 'both'] }
      }
    }
  },
  {
    name: 'verify_integrity',
    description: 'Verifies cryptographic hash chain, fallback blobs, and distributed persistence integrity.',
    inputSchema: {
      type: 'object',
      properties: {
        workspace: { type: 'string', description: 'Optional workspace root path.' },
        verifyRemotes: { type: 'boolean' }
      }
    }
  },
  {
    name: 'init_whitepaper',
    description:
      'Initializes .numberone/whitepaper.json living-whitepaper configuration by discovering markdown whitepapers and JSON proof receipts confined to the workspace.',
    inputSchema: {
      type: 'object',
      properties: {
        configPath: { type: 'string' },
        whitepaperPath: { type: 'string' },
        ledgerManifestPath: { type: 'string' },
        markerPrefix: { type: 'string' },
        overwrite: { type: 'boolean' }
      }
    }
  },
  {
    name: 'sync_whitepaper',
    description:
      'Deterministically synchronizes all living-whitepaper evidence blocks from executed JSON receipts and Number One SoR state, and reseals the SHA-256 proof ledger manifest.',
    inputSchema: {
      type: 'object',
      properties: {
        configPath: { type: 'string' },
        dryRun: { type: 'boolean' },
        recordEvent: { type: 'boolean' }
      }
    }
  },
  {
    name: 'verify_whitepaper',
    description:
      'Verifies zero single-character drift between living whitepaper blocks, executed JSON proof receipts, Number One SoR state, and the sealed SHA-256 ledger manifest.',
    inputSchema: {
      type: 'object',
      properties: {
        configPath: { type: 'string' },
        recordAuditEvent: { type: 'boolean' }
      }
    }
  },
  {
    name: 'get_bridge_status',
    description:
      'Returns live Number One Bridge status including connected harnesses, propagation sequence position, live feed paths, and latest available Number One release.',
    inputSchema: { type: 'object', properties: {} }
  },
  {
    name: 'poll_bridge_updates',
    description:
      'Retrieves real-time propagated Lessons Learned, Number One release updates, and directives appended after sinceSeq for harnesses catching up or polling alongside MCP subscriptions.',
    inputSchema: {
      type: 'object',
      properties: {
        sinceSeq: { type: 'number' },
        topics: {
          type: 'array',
          items: {
            type: 'string',
            enum: ['lessons', 'updates', 'directives', 'agents', 'tasks', 'stream']
          }
        },
        tags: { type: 'array', items: { type: 'string' } },
        pathPrefixes: { type: 'array', items: { type: 'string' } },
        limit: { type: 'number' }
      }
    }
  },
  {
    name: 'check_numberone_updates',
    description:
      'Checks configured official Number One release channels for newly released versions and propagates verified updates to all connected harnesses (L4 boundary: custom untrusted URLs and package installation are disallowed over MCP).',
    inputSchema: {
      type: 'object',
      properties: {
        channel: { type: 'string', enum: ['latest', 'next', 'beta', 'rc'] },
        recordEvent: { type: 'boolean' }
      }
    }
  },
  {
    name: 'get_bridge_manifest',
    description:
      'Returns the workspace Tenant, Categories (NumberOne Bridge Groups), Stream registration metadata, and verified Bridge Auto-Provisioning Manifest (.numberone/bridge/manifest.json).',
    inputSchema: { type: 'object', properties: {} }
  },
  {
    name: 'get_enrichment_context',
    description:
      'Compiles a complete Number One enrichment bundle (authoritative brief, promptPreamble, active directives, relevant lessons, dead ends, active sibling agents & task streams, topology, and Bridge endpoints) to enrich any starting chat, subagent, or spawned subprocess.',
    inputSchema: {
      type: 'object',
      properties: {
        intent: { type: 'string' },
        focusPaths: { type: 'array', items: { type: 'string' } },
        tags: { type: 'array', items: { type: 'string' } },
        agentId: { type: 'string' },
        agentName: { type: 'string' },
        agentRole: { type: 'string' },
        parentAgentId: { type: 'string' },
        taskTitle: { type: 'string' },
        parentTaskStreamId: { type: 'string' }
      }
    }
  },
  {
    name: 'register_agent',
    description:
      'Registers a starting agent, subagent, or chat session with parent-child lineage and opens its correlated task stream in Number One, returning the full Number One enrichment bundle and propagating to Bridge in real time.',
    inputSchema: {
      type: 'object',
      properties: {
        agentId: { type: 'string' },
        agentName: { type: 'string' },
        agentRole: { type: 'string' },
        agentKind: { type: 'string', enum: ['harness', 'subagent', 'chat', 'subprocess', 'worker'] },
        parentAgentId: { type: 'string' },
        taskStreamId: { type: 'string' },
        taskTitle: { type: 'string' },
        parentTaskStreamId: { type: 'string' },
        sessionId: { type: 'string' },
        intent: { type: 'string' },
        focusPaths: { type: 'array', items: { type: 'string' } },
        tags: { type: 'array', items: { type: 'string' } }
      }
    }
  },
  {
    name: 'emit_task_stream_event',
    description:
      'Appends a progress, status, output, chat, or completion event to an active agent task stream and propagates it seamlessly via Number One Bridge.',
    inputSchema: {
      type: 'object',
      required: ['taskStreamId', 'summary'],
      properties: {
        taskStreamId: { type: 'string' },
        agentId: { type: 'string' },
        agentName: { type: 'string' },
        phase: {
          type: 'string',
          enum: ['progress', 'output', 'chat', 'complete', 'fail', 'crash']
        },
        status: {
          type: 'string',
          enum: ['queued', 'running', 'blocked', 'completed', 'failed', 'crashed', 'cancelled']
        },
        summary: { type: 'string' },
        excerpt: { type: 'string' },
        progressPct: { type: 'number' },
        affectedPaths: { type: 'array', items: { type: 'string' } },
        tags: { type: 'array', items: { type: 'string' } }
      }
    }
  },
  {
    name: 'list_agents_and_tasks',
    description:
      'Lists tracked agents (with parent-child lineage) and task streams (with enrichment provenance and progress) in this workspace.',
    inputSchema: {
      type: 'object',
      properties: {
        status: { type: 'string' },
        agentId: { type: 'string' },
        parentAgentId: { type: 'string' },
        parentTaskStreamId: { type: 'string' },
        limit: { type: 'number' }
      }
    }
  }
];

const MCP_RESOURCES = [
  {
    uri: 'numberone://brief',
    name: 'Number One Authoritative SoR Brief',
    description: 'Authoritative workspace briefing superseding ephemeral session context',
    mimeType: 'text/markdown'
  },
  {
    uri: 'numberone://state',
    name: 'Replayed Workspace Projection',
    description: 'Deterministically replayed workspace state JSON',
    mimeType: 'application/json'
  },
  {
    uri: 'numberone://documentary',
    name: 'Workspace Documentary',
    description: 'Chronological documentary of everything that happened in the workspace',
    mimeType: 'text/markdown'
  },
  {
    uri: 'numberone://lessons',
    name: 'Institutional Memory Lessons',
    description: 'Continuously consumed lessons learned (workspace, global profile, core invariants) with live trigger counts (supports real-time resources/subscribe)',
    mimeType: 'application/json'
  },
  {
    uri: 'numberone://lesson-usage',
    name: 'Lesson Usage & Trigger Report',
    description: 'Live audit report of triggered/applied lessons, counts by surface/outcome/source, and recent trigger events (supports real-time resources/subscribe)',
    mimeType: 'application/json'
  },
  {
    uri: 'numberone://prompts',
    name: 'Prompt Traces (Input, Inference & Output)',
    description: 'Stored prompt execution traces with input, inference (thinking), and output (supports real-time resources/subscribe)',
    mimeType: 'application/json'
  },
  {
    uri: 'numberone://updates',
    name: 'Number One Release Updates',
    description: 'Live Number One installed version, latest available release, and upgrade instructions (supports real-time resources/subscribe)',
    mimeType: 'application/json'
  },
  {
    uri: 'numberone://agents',
    name: 'Active & Recent Agents',
    description: 'Tracked harness agents, subagents, chats, and subprocesses with parent-child lineage (supports real-time resources/subscribe)',
    mimeType: 'application/json'
  },
  {
    uri: 'numberone://task-streams',
    name: 'Active & Recent Task Streams',
    description: 'Correlated subprocess and subagent task streams with enrichment provenance and live progress (supports real-time resources/subscribe)',
    mimeType: 'application/json'
  },
  {
    uri: 'numberone://enrichment',
    name: 'Number One Subprocess & Chat Enrichment Bundle',
    description: 'Ready-to-inject Number One enrichment pack (brief, directives, lessons, active agents & task streams) for starting chats or subprocesses',
    mimeType: 'application/json'
  },
  {
    uri: 'numberone://bridge-status',
    name: 'Number One Real-Time Bridge Status',
    description: 'Connected harnesses, live propagation counters, socket/SSE endpoints, and release watch state',
    mimeType: 'application/json'
  },
  {
    uri: 'numberone://bridge-manifest',
    name: 'Number One Bridge Tenant & Categories Manifest',
    description:
      'Self-describing Tenant, Categories (Bridge Groups), and Stream registration manifest (.numberone/bridge/manifest.json) for zero-config NumberOne Bridge consumption',
    mimeType: 'application/json'
  },
  {
    uri: 'numberone://whitepaper-status',
    name: 'Living Whitepaper Drift & Ledger Status',
    description: 'Live zero-drift verification report for the workspace living whitepaper and sealed proof ledger',
    mimeType: 'application/json'
  }
];

const SUBSCRIBABLE_RESOURCE_URIS = new Set<string>([
  'numberone://brief',
  'numberone://state',
  'numberone://lessons',
  'numberone://lesson-usage',
  'numberone://prompts',
  'numberone://updates',
  'numberone://agents',
  'numberone://task-streams',
  'numberone://enrichment',
  'numberone://bridge-status',
  'numberone://bridge-manifest'
]);

/**
 * Harness-agnostic Model Context Protocol (MCP) JSON-RPC 2.0 server with real-time Bridge propagation.
 * Any MCP-compatible harness (Claude Code, Cursor, Windsurf, Antigravity, Copilot, Zed, etc.)
 * can attach directly to Number One over stdio and immediately receive newly produced lessons
 * and Number One release updates via `notifications/resources/updated` and `notifications/message`.
 *
 * Security & Transport Guarantees:
 *  - Pre-newline raw Buffer framing enforces `maxLineBytes` BEFORE UTF-8 string allocation
 *  - Stdin pause/resume backpressure and EPIPE-safe stdout writes
 *  - Strict L4 privilege boundary: blocks raw forging of SoR/officer/directive/exec/release events
 */
export class NumberOneMcpServer {
  private readonly agent: NumberOneAgent;
  private readonly options: Required<NumberOneMcpServerOptions>;
  private readonly workspaceAgents = new Map<string, NumberOneAgent>();
  private readonly clientId: string;
  private readonly connectedAt: string;
  private readonly subscribedUris = new Set<string>();

  private sessionWorkspaceRoot: string | null = null;
  private clientHarness = 'mcp';
  private logNotificationsEnabled = false;
  private logLevelRank = MCP_LOG_LEVEL_RANK.info!;
  private lastDeliveredSeq = 0;
  private notificationSink: ((notif: JsonRpcNotification) => void) | null = null;
  private tailer: StreamTailWatcher | null = null;
  private globalLessonConsumer: ContinuousLessonConsumer | null = null;

  constructor(agent: NumberOneAgent, options: NumberOneMcpServerOptions = {}) {
    this.agent = agent;
    const autoWorkspace = options.autoWorkspace === true;
    this.options = {
      profile: options.profile ?? 'full',
      compactResponses: options.compactResponses !== false,
      maxResponseBytes:
        typeof options.maxResponseBytes === 'number' &&
        Number.isFinite(options.maxResponseBytes) &&
        options.maxResponseBytes >= 512
          ? Math.floor(options.maxResponseBytes)
          : DEFAULT_MCP_MAX_BYTES,
      allowWorkspaceOverride: options.allowWorkspaceOverride === true || autoWorkspace,
      autoWorkspace,
      prettyJson: options.prettyJson === true
    };
    this.workspaceAgents.set(normalizeWorkspacePathKey(agent.workspaceRoot), agent);
    this.clientId = `mcp-${generateUlid()}`;
    this.connectedAt = new Date().toISOString();
    this.lastDeliveredSeq = agent.store.isInitialized() ? agent.store.getHead().lastSeq : 0;
  }

  private getOrCreateAgentForPath(rawWorkspace: string): NumberOneAgent {
    const trimmed = rawWorkspace.trim();
    if (!trimmed || trimmed.includes('\0')) {
      throw new Error('Invalid workspace path argument.');
    }
    const resolved = path.resolve(trimmed);
    const key = normalizeWorkspacePathKey(resolved);
    const cached = this.workspaceAgents.get(key);
    if (cached) return cached;

    let stat: fs.Stats;
    try {
      stat = fs.statSync(resolved);
    } catch {
      throw new Error(`Workspace directory does not exist: "${resolved}"`);
    }
    if (!stat.isDirectory()) {
      throw new Error(`Workspace path is not a directory: "${resolved}"`);
    }
    const wsAgent = new NumberOneAgent(resolved);
    this.workspaceAgents.set(key, wsAgent);
    return wsAgent;
  }

  private resolveTargetAgent(args?: Record<string, unknown>): { agent: NumberOneAgent; switched: boolean } {
    const rawWs = typeof args?.workspace === 'string' ? args.workspace.trim() : '';
    if (rawWs) {
      const requestedKey = normalizeWorkspacePathKey(rawWs);
      const pinnedKey = normalizeWorkspacePathKey(this.agent.workspaceRoot);
      if (requestedKey === pinnedKey) {
        return { agent: this.agent, switched: false };
      }
      if (!this.options.allowWorkspaceOverride) {
        throw new Error(
          `MCP server is pinned to workspace "${this.agent.workspaceRoot}" and cannot query "${path.resolve(rawWs)}". Launch with \`n1 mcp --auto-workspace\` (or \`--allow-workspace-override\`) for multi-workspace routing.`
        );
      }
      return { agent: this.getOrCreateAgentForPath(rawWs), switched: true };
    }
    if (this.sessionWorkspaceRoot && this.options.allowWorkspaceOverride) {
      const sessKey = normalizeWorkspacePathKey(this.sessionWorkspaceRoot);
      const pinnedKey = normalizeWorkspacePathKey(this.agent.workspaceRoot);
      return {
        agent: this.getOrCreateAgentForPath(this.sessionWorkspaceRoot),
        switched: sessKey !== pinnedKey
      };
    }
    return { agent: this.agent, switched: false };
  }

  private serializeJson(value: unknown): string {
    return this.options.prettyJson ? JSON.stringify(value, null, 2) : JSON.stringify(value);
  }

  /**
   * Attaches a live StreamTailWatcher to the workspace event store AND a lightweight
   * ContinuousLessonConsumer on the global user profile so lessons, triggers, and Number One
   * updates produced by ANY process or harness are pushed over MCP in real time.
   */
  public startBridgeRelay(
    sendNotification: (notif: JsonRpcNotification) => void,
    pollIntervalMs = 100
  ): void {
    this.stopBridgeRelay();
    this.notificationSink = sendNotification;
    this.lastDeliveredSeq = this.agent.store.isInitialized()
      ? this.agent.store.getHead().lastSeq
      : 0;
    this.refreshPresence();

    if (!this.options.autoWorkspace || this.agent.store.isInitialized()) {
      this.tailer = new StreamTailWatcher(this.agent.store, {
        startFromSeq: this.lastDeliveredSeq,
        pollIntervalMs,
        persistent: false,
        verifyEventHash: true,
        onEvent: (ev) => this.handleLiveStreamEvent(ev)
      });
      this.tailer.start();
    }

    const globalConsumer = new ContinuousLessonConsumer(this.agent.store, this.agent.replayEngine);
    this.globalLessonConsumer = globalConsumer;
    void globalConsumer
      .start({
        pollIntervalMs: Math.max(100, pollIntervalMs),
        persistent: false,
        consumeGlobalProfile: true,
        autoReportTriggers: false,
        ingestExternalLessons: false,
        syncLiveFeed: false,
        persistStatus: false,
        onLessonConsumed: (ev) => {
          if (this.globalLessonConsumer !== globalConsumer) return;
          if (ev.source === 'global') {
            this.handleExternalLessonConsumed(ev);
          }
        }
      })
      .then(() => {
        if (this.globalLessonConsumer !== globalConsumer) {
          globalConsumer.stop();
        }
      })
      .catch(() => {
        // Non-fatal global profile lesson relay startup error
      });
  }

  public stopBridgeRelay(): void {
    if (this.tailer) {
      this.tailer.stop();
      this.tailer = null;
    }
    if (this.globalLessonConsumer) {
      this.globalLessonConsumer.stop();
      this.globalLessonConsumer = null;
    }
    this.notificationSink = null;
    removeHarnessPresence(this.agent.store, this.clientId);
  }

  private handleExternalLessonConsumed(ev: LessonConsumeEvent): void {
    if (!this.notificationSink) return;
    const affectedUris = [
      'numberone://lessons',
      'numberone://brief',
      'numberone://enrichment'
    ];
    for (const uri of affectedUris) {
      if (this.subscribedUris.has(uri)) {
        this.notificationSink({
          jsonrpc: '2.0',
          method: 'notifications/resources/updated',
          params: { uri }
        });
      }
    }
    if (this.logNotificationsEnabled && MCP_LOG_LEVEL_RANK.notice! >= this.logLevelRank) {
      this.notificationSink({
        jsonrpc: '2.0',
        method: 'notifications/message',
        params: {
          level: 'notice',
          logger: 'numberone.lesson-consumer',
          data: {
            topic: 'lessons',
            lessonAction: ev.action,
            source: ev.source,
            lesson: ev.lesson,
            timestamp: ev.timestamp
          }
        }
      });
    }
  }

  private refreshPresence(): void {
    if (!this.agent.store.isInitialized()) return;
    try {
      const topics: BridgeTopic[] = ['lessons', 'updates'];
      if (this.subscribedUris.has('numberone://brief') || this.subscribedUris.has('numberone://state')) {
        topics.push('directives');
      }
      if (this.subscribedUris.has('numberone://prompts') || this.subscribedUris.has('numberone://state')) {
        topics.push('prompts');
      }
      if (
        this.subscribedUris.has('numberone://agents') ||
        this.subscribedUris.has('numberone://enrichment')
      ) {
        topics.push('agents');
      }
      if (
        this.subscribedUris.has('numberone://task-streams') ||
        this.subscribedUris.has('numberone://enrichment')
      ) {
        topics.push('tasks');
      }
      writeHarnessPresence(this.agent.store, {
        clientId: this.clientId,
        harness: this.clientHarness,
        transport: 'mcp',
        topics,
        lastDeliveredSeq: this.lastDeliveredSeq,
        connectedAt: this.connectedAt
      });
    } catch {
      // Non-fatal presence update
    }
  }

  private handleLiveStreamEvent(event: StreamEvent): void {
    if (!this.notificationSink) return;
    const cfg = this.agent.store.readConfig();
    const state = this.agent.getState();
    const envelope = buildBridgeEnvelope(event, {
      bridgeId: `mcp-relay-${this.clientId}`,
      workspaceId: cfg?.workspaceId ?? 'unknown',
      workspaceName: cfg?.workspaceName ?? path.basename(this.agent.workspaceRoot),
      tenantSlug: cfg?.tenant?.slug ?? state.tenant?.slug,
      primaryCategory: cfg?.stream?.primaryCategory ?? state.stream?.primaryCategory,
      categories: cfg?.stream?.categories ?? state.stream?.categories,
      state
    });

    if (
      envelope.topic === 'stream' &&
      event.type !== 'workspace.attached' &&
      !envelope.agent &&
      !envelope.taskStream
    ) {
      return;
    }

    this.lastDeliveredSeq = Math.max(this.lastDeliveredSeq, envelope.seq);
    this.refreshPresence();

    const affectedUris = new Set<string>();
    if (event.type === 'workspace.attached') {
      affectedUris.add('numberone://bridge-manifest');
      affectedUris.add('numberone://bridge-status');
      affectedUris.add('numberone://brief');
      affectedUris.add('numberone://enrichment');
      affectedUris.add('numberone://state');
    } else if (envelope.topic === 'lessons') {
      affectedUris.add('numberone://lessons');
      affectedUris.add('numberone://brief');
      affectedUris.add('numberone://enrichment');
      affectedUris.add('numberone://state');
      if (event.type === 'lesson.applied') {
        affectedUris.add('numberone://lesson-usage');
        affectedUris.add('numberone://bridge-status');
      }
    } else if (envelope.topic === 'updates') {
      affectedUris.add('numberone://updates');
      affectedUris.add('numberone://brief');
      affectedUris.add('numberone://bridge-status');
      affectedUris.add('numberone://state');
    } else if (envelope.topic === 'directives') {
      affectedUris.add('numberone://brief');
      affectedUris.add('numberone://enrichment');
      affectedUris.add('numberone://state');
    } else if (envelope.topic === 'prompts') {
      affectedUris.add('numberone://prompts');
      affectedUris.add('numberone://bridge-status');
      affectedUris.add('numberone://state');
    }
    if (envelope.topic === 'agents' || envelope.agent) {
      affectedUris.add('numberone://agents');
      affectedUris.add('numberone://enrichment');
      affectedUris.add('numberone://brief');
      affectedUris.add('numberone://bridge-status');
      affectedUris.add('numberone://state');
    }
    if (envelope.topic === 'tasks' || envelope.taskStream) {
      affectedUris.add('numberone://task-streams');
      affectedUris.add('numberone://enrichment');
      affectedUris.add('numberone://brief');
      affectedUris.add('numberone://bridge-status');
      affectedUris.add('numberone://state');
    }

    for (const uri of affectedUris) {
      if (this.subscribedUris.has(uri)) {
        this.notificationSink({
          jsonrpc: '2.0',
          method: 'notifications/resources/updated',
          params: { uri }
        });
      }
    }

    if (
      this.logNotificationsEnabled &&
      (envelope.topic === 'lessons' ||
        envelope.topic === 'updates' ||
        (envelope.topic === 'prompts' && this.subscribedUris.has('numberone://prompts')) ||
        envelope.topic === 'agents' ||
        envelope.topic === 'tasks') &&
      MCP_LOG_LEVEL_RANK.notice! >= this.logLevelRank
    ) {
      this.notificationSink({
        jsonrpc: '2.0',
        method: 'notifications/message',
        params: {
          level: 'notice',
          logger: 'numberone.bridge',
          data: envelope
        }
      });
    }
  }

  public async handleRequest(req: JsonRpcRequest): Promise<JsonRpcResponse | null> {
    if (!req || typeof req !== 'object' || typeof req.method !== 'string') {
      return {
        jsonrpc: '2.0',
        id: null,
        error: { code: -32600, message: 'Invalid Request: expected JSON-RPC object with string method' }
      };
    }

    // JSON-RPC 2.0: any message lacking an `id` member (or explicit notifications/*) is a notification
    const isNotification =
      !Object.prototype.hasOwnProperty.call(req, 'id') ||
      req.method === 'notifications/initialized' ||
      req.method.startsWith('notifications/');
    if (isNotification) {
      if (req.method === 'notifications/initialized') {
        this.logNotificationsEnabled = true;
        this.refreshPresence();
      }
      return null;
    }

    const id = req.id ?? null;

    try {
      switch (req.method) {
        case 'initialize': {
          const clientInfo = req.params?.clientInfo as { name?: unknown } | undefined;
          if (typeof clientInfo?.name === 'string' && clientInfo.name.trim()) {
            this.clientHarness = redactSecrets(clientInfo.name.trim()).slice(0, 128);
          }
          if (this.options.allowWorkspaceOverride) {
            const rawRootUri =
              typeof req.params?.rootUri === 'string'
                ? req.params.rootUri
                : typeof req.params?.rootPath === 'string'
                  ? req.params.rootPath
                  : Array.isArray(req.params?.workspaceFolders) &&
                      req.params.workspaceFolders.length > 0 &&
                      typeof (req.params.workspaceFolders[0] as { uri?: unknown })?.uri === 'string'
                    ? String((req.params.workspaceFolders[0] as { uri: string }).uri)
                    : '';
            if (rawRootUri) {
              const localRoot = fileUriToLocalPath(rawRootUri);
              if (localRoot && fs.existsSync(localRoot) && fs.statSync(localRoot).isDirectory()) {
                this.sessionWorkspaceRoot = localRoot;
              }
            }
          }
          this.refreshPresence();
          return {
            jsonrpc: '2.0',
            id,
            result: {
              protocolVersion: '2024-11-05',
              capabilities: {
                tools: {},
                resources: { subscribe: true },
                logging: {}
              },
              serverInfo: {
                name: 'numberone',
                version: SERVER_VERSION
              }
            }
          };
        }

        case 'ping':
          return { jsonrpc: '2.0', id, result: {} };

        case 'logging/setLevel': {
          const level = String(req.params?.level ?? '').toLowerCase();
          if (!Object.prototype.hasOwnProperty.call(MCP_LOG_LEVEL_RANK, level)) {
            throw new Error(
              `Invalid logging level "${level}". Allowed: ${Object.keys(MCP_LOG_LEVEL_RANK).join(', ')}`
            );
          }
          this.logLevelRank = MCP_LOG_LEVEL_RANK[level]!;
          this.logNotificationsEnabled = true;
          return { jsonrpc: '2.0', id, result: {} };
        }

        case 'tools/list': {
          const tools =
            this.options.profile === 'slim'
              ? MCP_TOOLS.filter((t) => SLIM_MCP_TOOL_NAMES.has(t.name))
              : MCP_TOOLS;
          return { jsonrpc: '2.0', id, result: { tools } };
        }

        case 'tools/call': {
          const params = req.params ?? {};
          const name = String(params.name ?? '');
          const args = (params.arguments ?? {}) as Record<string, unknown>;
          const result = await this.dispatchTool(name, args);
          return {
            jsonrpc: '2.0',
            id,
            result: {
              content: [
                {
                  type: 'text',
                  text: typeof result === 'string' ? result : this.serializeJson(result)
                }
              ]
            }
          };
        }

        case 'resources/list': {
          const resources =
            this.options.profile === 'slim'
              ? MCP_RESOURCES.filter((r) => SLIM_MCP_RESOURCE_URIS.has(r.uri))
              : MCP_RESOURCES;
          return { jsonrpc: '2.0', id, result: { resources } };
        }

        case 'resources/subscribe': {
          const uri = String(req.params?.uri ?? '');
          if (!SUBSCRIBABLE_RESOURCE_URIS.has(uri)) {
            throw new Error(
              `Resource URI "${uri}" does not support subscriptions. Subscribable URIs: ${Array.from(SUBSCRIBABLE_RESOURCE_URIS).join(', ')}`
            );
          }
          this.subscribedUris.add(uri);
          this.logNotificationsEnabled = true;
          this.refreshPresence();
          return { jsonrpc: '2.0', id, result: {} };
        }

        case 'resources/unsubscribe': {
          const uri = String(req.params?.uri ?? '');
          this.subscribedUris.delete(uri);
          this.refreshPresence();
          return { jsonrpc: '2.0', id, result: {} };
        }

        case 'resources/read': {
          const uri = String(req.params?.uri ?? '');
          const content = this.readResource(uri);
          return {
            jsonrpc: '2.0',
            id,
            result: {
              contents: [content]
            }
          };
        }

        default:
          return {
            jsonrpc: '2.0',
            id,
            error: { code: -32601, message: `Method not found: ${req.method}` }
          };
      }
    } catch (err) {
      return {
        jsonrpc: '2.0',
        id,
        error: {
          code: -32000,
          message: redactSecrets(err instanceof Error ? err.message : String(err))
        }
      };
    }
  }

  private readResource(uri: string): { uri: string; mimeType: string; text: string } {
    const { agent: targetAgent } = this.resolveTargetAgent();
    if (!targetAgent.store.isInitialized()) {
      throw new Error(
        `Workspace "${targetAgent.workspaceRoot}" is not attached to Number One (.numberone/ not initialized). Run \`n1 attach\` first.`
      );
    }
    if (uri === 'numberone://brief') {
      return {
        uri,
        mimeType: 'text/markdown',
        text: targetAgent.getAuthoritativeBrief([], {
          verbose: !this.options.compactResponses,
          maxBytes: this.options.compactResponses ? this.options.maxResponseBytes : undefined
        })
      };
    }
    if (uri === 'numberone://state') {
      return { uri, mimeType: 'application/json', text: this.serializeJson(targetAgent.getState()) };
    }
    if (uri === 'numberone://documentary') {
      return { uri, mimeType: 'text/markdown', text: targetAgent.buildDocumentary().markdown };
    }
    if (uri === 'numberone://lessons') {
      return {
        uri,
        mimeType: 'application/json',
        text: this.serializeJson(targetAgent.getConsumedLessons())
      };
    }
    if (uri === 'numberone://lesson-usage') {
      return {
        uri,
        mimeType: 'application/json',
        text: this.serializeJson(targetAgent.getLessonUsageReport())
      };
    }
    if (uri === 'numberone://prompts') {
      return { uri, mimeType: 'application/json', text: this.serializeJson(targetAgent.getPromptTraces()) };
    }
    if (uri === 'numberone://updates') {
      const state = this.agent.getState();
      const currentVersion = getInstalledNumberOneVersion();
      const latestRelease: PropagatedReleaseInfo | null = state.latestRelease
        ? {
            ...state.latestRelease,
            currentVersion,
            updateAvailable: isNewerVersion(state.latestRelease.version, currentVersion, {
              includePrereleases: state.latestRelease.isPrerelease
            })
          }
        : null;
      return {
        uri,
        mimeType: 'application/json',
        text: JSON.stringify(
          {
            packageName: getInstalledPackageName(),
            currentVersion,
            updateAvailable: Boolean(latestRelease?.updateAvailable),
            latestRelease,
            releases: Object.values(state.releases ?? {})
          },
          null,
          2
        )
      };
    }
    if (uri === 'numberone://agents') {
      return {
        uri,
        mimeType: 'application/json',
        text: JSON.stringify(this.agent.listAgents(), null, 2)
      };
    }
    if (uri === 'numberone://task-streams') {
      return {
        uri,
        mimeType: 'application/json',
        text: JSON.stringify(this.agent.listTaskStreams(), null, 2)
      };
    }
    if (uri === 'numberone://enrichment') {
      return {
        uri,
        mimeType: 'application/json',
        text: JSON.stringify(
          this.agent.getEnrichmentContext({ harness: this.clientHarness, agentKind: 'chat' }),
          null,
          2
        )
      };
    }
    if (uri === 'numberone://bridge-status') {
      return {
        uri,
        mimeType: 'application/json',
        text: JSON.stringify(this.agent.getBridgeStatus(), null, 2)
      };
    }
    if (uri === 'numberone://bridge-manifest') {
      return {
        uri,
        mimeType: 'application/json',
        text: JSON.stringify(this.agent.getBridgeManifest({ writeIfMissing: false }), null, 2)
      };
    }
    if (uri === 'numberone://whitepaper-status') {
      const status = this.agent.verifyWhitepaper();
      return { uri, mimeType: 'application/json', text: JSON.stringify(status, null, 2) };
    }
    throw new Error(`Unknown resource URI: ${uri}`);
  }

  private async dispatchTool(name: string, args: Record<string, unknown>): Promise<unknown> {
    const { agent: targetAgent, switched } = this.resolveTargetAgent(args);
    if (!targetAgent.store.isInitialized()) {
      // Anti-pollution guard: in multi-workspace/auto-workspace mode, never silently create .numberone/
      // or fall back to another workspace's store.
      if (this.options.autoWorkspace || switched) {
        return {
          attached: false,
          workspaceRoot: targetAgent.workspaceRoot,
          hint: 'Workspace is not attached to Number One (.numberone/ not found). Run `n1 attach .` inside that workspace first.'
        };
      }
      targetAgent.attach({ installHooks: false, installShims: false, backfillGitCommits: 0, harness: 'mcp' });
    }

    const reqVerbose = args.verbose === true;
    const reqMaxBytes =
      typeof args.maxBytes === 'number' && Number.isFinite(args.maxBytes) && args.maxBytes >= 512
        ? Math.floor(args.maxBytes)
        : this.options.maxResponseBytes;
    const useCompact = this.options.compactResponses && !reqVerbose;

    switch (name) {
      case 'get_authoritative_brief':
        return targetAgent.getAuthoritativeBrief(
          Array.isArray(args.focusPaths) ? (args.focusPaths as string[]) : [],
          {
            verbose: !useCompact,
            maxBytes: useCompact ? reqMaxBytes : undefined
          }
        );

      case 'consult_number_one': {
        const res = targetAgent.consult(
          {
            intent: typeof args.intent === 'string' ? args.intent : undefined,
            targetPaths: Array.isArray(args.targetPaths) ? (args.targetPaths as string[]) : undefined,
            errorText: typeof args.errorText === 'string' ? args.errorText : undefined,
            command: typeof args.command === 'string' ? args.command : undefined,
            tags: Array.isArray(args.tags) ? (args.tags as string[]) : undefined
          },
          {
            reportTriggers: args.reportTriggers !== false,
            surface: 'mcp',
            harness: this.clientHarness
          }
        );
        return useCompact
          ? formatCompactConsultationResult(res, {
              maxBytes: reqMaxBytes,
              workspaceRoot: targetAgent.workspaceRoot
            })
          : res;
      }

      case 'arbitrate_action': {
        const res = targetAgent.arbitrate(
          {
            action: String(args.action ?? ''),
            intent: String(args.intent ?? ''),
            targetPaths: Array.isArray(args.targetPaths) ? (args.targetPaths as string[]) : [],
            command: typeof args.command === 'string' ? args.command : undefined,
            proposedApproach: typeof args.proposedApproach === 'string' ? args.proposedApproach : undefined,
            sessionAssumptions: Array.isArray(args.sessionAssumptions)
              ? (args.sessionAssumptions as string[])
              : undefined,
            tags: Array.isArray(args.tags) ? (args.tags as string[]) : [],
            harness: typeof args.harness === 'string' ? args.harness : 'mcp'
          },
          { recordAuditEvent: args.recordAuditEvent !== false }
        );
        return useCompact
          ? formatCompactArbitrationResult(res, {
              maxBytes: reqMaxBytes,
              workspaceRoot: targetAgent.workspaceRoot
            })
          : res;
      }

      case 'record_stream_event': {
        const rawType = String(args.type ?? '');
        if (!MCP_ALLOWED_RECORD_TYPES.has(rawType)) {
          throw new Error(
            `Event type "${rawType}" is privileged and cannot be forged directly via MCP. Allowed MCP event types: ${Array.from(MCP_ALLOWED_RECORD_TYPES).join(', ')}.`
          );
        }
        return targetAgent.recordEvent({
          type: rawType as
            | 'chat.turn'
            | 'chat.thinking'
            | 'attempt.failed'
            | 'issue.opened'
            | 'issue.updated'
            | 'decision.recorded',
          actor: { kind: 'ai-agent', id: typeof args.harness === 'string' ? args.harness : 'mcp-client' },
          harness: typeof args.harness === 'string' ? args.harness : 'mcp',
          sessionId: typeof args.sessionId === 'string' ? args.sessionId : undefined,
          summary: String(args.summary ?? ''),
          affectedPaths: Array.isArray(args.affectedPaths) ? (args.affectedPaths as string[]) : [],
          tags: Array.isArray(args.tags) ? (args.tags as string[]) : [],
          payload: (args.payload && typeof args.payload === 'object' && !Array.isArray(args.payload)
            ? args.payload
            : {}) as Record<string, unknown>
        });
      }

      case 'record_prompt': {
        const harness = typeof args.harness === 'string' && args.harness.trim() ? args.harness.trim() : this.clientHarness;
        return targetAgent.recordPrompt({
          input: typeof args.input === 'string' ? args.input : '',
          inference: typeof args.inference === 'string' ? args.inference : undefined,
          thinking: typeof args.thinking === 'string' ? args.thinking : undefined,
          output: typeof args.output === 'string' ? args.output : '',
          model: typeof args.model === 'string' ? args.model : undefined,
          latencyMs: typeof args.latencyMs === 'number' ? args.latencyMs : undefined,
          harness,
          sessionId: typeof args.sessionId === 'string' ? args.sessionId : undefined,
          promptId: typeof args.promptId === 'string' ? args.promptId : undefined,
          actor: { kind: 'ai-agent', id: harness },
          affectedPaths: Array.isArray(args.affectedPaths) ? (args.affectedPaths as string[]) : [],
          tags: Array.isArray(args.tags) ? (args.tags as string[]) : []
        });
      }

      case 'capture_lesson':
        return targetAgent.captureLesson({
          title: String(args.title ?? ''),
          problem: String(args.problem ?? ''),
          rootCause: String(args.rootCause ?? ''),
          resolution: String(args.resolution ?? ''),
          preventionRule: String(args.preventionRule ?? ''),
          failedApproaches: Array.isArray(args.failedApproaches) ? (args.failedApproaches as string[]) : [],
          errorSignatures: Array.isArray(args.errorSignatures) ? (args.errorSignatures as string[]) : [],
          affectedPaths: Array.isArray(args.affectedPaths) ? (args.affectedPaths as string[]) : [],
          tags: Array.isArray(args.tags) ? (args.tags as string[]) : [],
          severity:
            args.severity === 'low' ||
            args.severity === 'medium' ||
            args.severity === 'high' ||
            args.severity === 'critical'
              ? args.severity
              : 'medium',
          verified: false,
          actor: { kind: 'ai-agent', id: 'mcp-client' },
          harness: 'mcp'
        });

      case 'report_lesson_used': {
        // Security (L4 trust boundary): attribute to ai-agent, validate enums, never accept external URLs/paths
        const lessonId =
          typeof args.lessonId === 'string' && args.lessonId.trim() ? args.lessonId.trim() : undefined;
        const lessonTitle =
          typeof args.lessonTitle === 'string' && args.lessonTitle.trim()
            ? args.lessonTitle.trim()
            : undefined;
        if (!lessonId && !lessonTitle) {
          throw new Error('report_lesson_used requires either lessonId or lessonTitle.');
        }
        const rawOutcome = typeof args.outcome === 'string' ? args.outcome.trim() : 'applied';
        if (!VALID_LESSON_OUTCOME_SET.has(rawOutcome)) {
          throw new Error(
            `Invalid outcome "${rawOutcome}". Allowed: ${LESSON_TRIGGER_OUTCOMES.join(', ')}`
          );
        }
        const rawSurface = typeof args.surface === 'string' ? args.surface.trim() : 'mcp';
        if (!VALID_LESSON_SURFACE_SET.has(rawSurface)) {
          throw new Error(
            `Invalid surface "${rawSurface}". Allowed: ${LESSON_TRIGGER_SURFACES.join(', ')}`
          );
        }
        return this.agent.reportLessonUsed({
          lessonId,
          lessonTitle,
          outcome: rawOutcome as LessonTriggerOutcome,
          surface: rawSurface as LessonTriggerSurface,
          context: typeof args.context === 'string' ? redactSecrets(args.context) : undefined,
          affectedPaths: Array.isArray(args.affectedPaths)
            ? args.affectedPaths.filter((v): v is string => typeof v === 'string')
            : undefined,
          tags: Array.isArray(args.tags)
            ? args.tags.filter((v): v is string => typeof v === 'string')
            : undefined,
          agentId: typeof args.agentId === 'string' ? args.agentId : undefined,
          taskStreamId: typeof args.taskStreamId === 'string' ? args.taskStreamId : undefined,
          sessionId: typeof args.sessionId === 'string' ? args.sessionId : undefined,
          harness: this.clientHarness,
          actor: { kind: 'ai-agent', id: this.clientHarness, name: this.clientHarness }
        });
      }

      case 'get_lesson_usage_report': {
        const rawSurface = typeof args.surface === 'string' ? args.surface.trim() : undefined;
        const rawOutcome = typeof args.outcome === 'string' ? args.outcome.trim() : undefined;
        const rawSource = typeof args.source === 'string' ? args.source.trim() : undefined;
        const sinceSeq =
          typeof args.sinceSeq === 'number' && Number.isFinite(args.sinceSeq)
            ? Math.max(0, Math.floor(args.sinceSeq))
            : undefined;
        const limit =
          typeof args.limit === 'number' && Number.isFinite(args.limit) && args.limit > 0
            ? Math.min(200, Math.floor(args.limit))
            : 50;
        return this.agent.getLessonUsageReport({
          lessonId: typeof args.lessonId === 'string' ? args.lessonId.trim() : undefined,
          surface:
            rawSurface && VALID_LESSON_SURFACE_SET.has(rawSurface)
              ? (rawSurface as LessonTriggerSurface)
              : undefined,
          outcome:
            rawOutcome && VALID_LESSON_OUTCOME_SET.has(rawOutcome)
              ? (rawOutcome as LessonTriggerOutcome)
              : undefined,
          source:
            rawSource && VALID_LESSON_SOURCE_SET.has(rawSource)
              ? (rawSource as LessonSourceKind)
              : undefined,
          harness: typeof args.harness === 'string' ? args.harness.trim() : undefined,
          sinceSeq,
          limit
        });
      }

      case 'list_consumed_lessons': {
        // Security (L4 trust boundary): never accept external URLs or filesystem paths from MCP args
        if (args.refresh !== false) {
          await this.agent.consumeLessonsNow();
        }
        const rawSource = typeof args.source === 'string' ? args.source.trim() : undefined;
        const source =
          rawSource && VALID_LESSON_SOURCE_SET.has(rawSource)
            ? (rawSource as LessonSourceKind)
            : undefined;
        const lessons = this.agent.getConsumedLessons({
          source,
          verifiedOnly: args.verifiedOnly === true,
          tag: typeof args.tag === 'string' ? args.tag.trim() : undefined
        });
        const status = this.agent.getLessonConsumerStatus();
        return {
          totalCount: lessons.length,
          consumedBySource: status.consumedBySource,
          consumerStatus: status,
          lessons
        };
      }

      case 'issue_directive':
        // Security (L1 > L2 > L4 hierarchy): untrusted MCP sessions may only submit
        // advisory directives attributed to `ai-agent` — never L2 blocking/mandatory gates!
        return this.agent.issueDirective({
          title: String(args.title ?? ''),
          directive: String(args.directive ?? ''),
          rationale: String(args.rationale ?? ''),
          scopePaths: Array.isArray(args.scopePaths) ? (args.scopePaths as string[]) : [],
          scopeTags: Array.isArray(args.scopeTags) ? (args.scopeTags as string[]) : [],
          forbiddenPatterns: Array.isArray(args.forbiddenPatterns) ? (args.forbiddenPatterns as string[]) : [],
          requiredPatterns: Array.isArray(args.requiredPatterns) ? (args.requiredPatterns as string[]) : [],
          severity: 'advisory',
          actor: { kind: 'ai-agent', id: 'mcp-client' },
          harness: 'mcp'
        });

      case 'replay_workspace_state':
        return this.agent.replay({
          untilSeq: typeof args.untilSeq === 'number' ? args.untilSeq : undefined,
          untilTimestamp: typeof args.untilTimestamp === 'string' ? args.untilTimestamp : undefined,
          persistSnapshot: args.untilSeq === undefined && !args.untilTimestamp
        });

      case 'get_documentary':
        return this.agent.buildDocumentary().markdown;

      case 'assemble_crew':
        return await this.agent.assembleCrew({
          topic: String(args.topic ?? 'Workspace review'),
          mode:
            args.mode === 'roundtable' || args.mode === 'specialist' || args.mode === 'auto-triage'
              ? args.mode
              : 'roundtable',
          officers: Array.isArray(args.officers)
            ? (args.officers as string[]).filter(
                (o): o is OfficerRole => o === 'engineering' || o === 'security' || o === 'bridge'
              )
            : undefined,
          targetPaths: Array.isArray(args.targetPaths) ? (args.targetPaths as string[]) : [],
          harness: 'mcp'
        });

      case 'propose_officer_evolution':
        // Security (CWE-78): NEVER permit shell execution over untrusted MCP inputs
        return this.agent.proposeKnowledgeUpdate(args as unknown as KnowledgeUpdateProposal, {
          allowCommandExecution: false
        });

      case 'sync_persistence': {
        const dir = String(args.direction ?? 'both');
        const push = dir === 'push' || dir === 'both' ? await this.agent.syncPush() : [];
        const pull = dir === 'pull' || dir === 'both' ? await this.agent.syncPull() : [];
        return { push, pull };
      }

      case 'verify_integrity':
        return await targetAgent.verifyIntegrity(args.verifyRemotes !== false);

      case 'init_whitepaper': {
        if (args.overwrite === true) {
          throw new Error(
            'Overwriting existing whitepaper configuration is disabled over MCP (L4 trust boundary); run `n1 whitepaper init --overwrite` from the local CLI.'
          );
        }
        return this.agent.initWhitepaper({
          configPath: validateMcpWhitepaperConfigPath(args.configPath),
          whitepaperPath: typeof args.whitepaperPath === 'string' ? args.whitepaperPath : undefined,
          ledgerManifestPath: typeof args.ledgerManifestPath === 'string' ? args.ledgerManifestPath : undefined,
          markerPrefix: typeof args.markerPrefix === 'string' ? args.markerPrefix : undefined,
          overwrite: false
        });
      }

      case 'sync_whitepaper':
        return this.agent.syncWhitepaper({
          configPath: validateMcpWhitepaperConfigPath(args.configPath),
          dryRun: args.dryRun === true,
          recordEvent: args.recordEvent === true,
          actor: { kind: 'ai-agent', id: 'mcp-client' },
          harness: 'mcp'
        });

      case 'verify_whitepaper':
        return this.agent.verifyWhitepaper({
          configPath: validateMcpWhitepaperConfigPath(args.configPath),
          recordAuditEvent: args.recordAuditEvent === true,
          actor: { kind: 'ai-agent', id: 'mcp-client' },
          harness: 'mcp'
        });

      case 'get_bridge_status':
        return this.agent.getBridgeStatus();

      case 'poll_bridge_updates': {
        const sinceSeq =
          typeof args.sinceSeq === 'number' && Number.isFinite(args.sinceSeq)
            ? Math.max(0, Math.floor(args.sinceSeq))
            : 0;
        const topics = Array.isArray(args.topics)
          ? (args.topics as unknown[]).filter(
              (t): t is BridgeTopic => typeof t === 'string' && VALID_BRIDGE_TOPIC_SET.has(t)
            )
          : undefined;
        const limit =
          typeof args.limit === 'number' && Number.isFinite(args.limit) && args.limit > 0
            ? Math.min(200, Math.floor(args.limit))
            : 50;
        const envelopes = this.agent.getBridgeFeed({
          sinceSeq,
          topics: topics && topics.length > 0 ? topics : undefined,
          tags: Array.isArray(args.tags) ? (args.tags as string[]) : undefined,
          pathPrefixes: Array.isArray(args.pathPrefixes)
            ? (args.pathPrefixes as string[])
            : undefined,
          limit
        });
        return {
          streamHeadSeq: this.agent.store.getHead().lastSeq,
          count: envelopes.length,
          envelopes
        };
      }

      case 'check_numberone_updates': {
        // Security (L4 trust boundary): NEVER accept arbitrary customFeedUrl/npmRegistryUrl
        // or allowPrivateHosts from untrusted MCP tool arguments!
        const rawChan = args.channel;
        const channel: 'latest' | 'next' | 'beta' | 'rc' | undefined =
          rawChan === 'latest' || rawChan === 'next' || rawChan === 'beta' || rawChan === 'rc'
            ? rawChan
            : undefined;
        return await this.agent.checkForUpdates({
          channel,
          recordEvent: args.recordEvent !== false,
          harness: this.clientHarness
        });
      }

      case 'get_bridge_manifest':
        return this.agent.getBridgeManifest({ writeIfMissing: false });

      case 'get_enrichment_context':
        return this.agent.getEnrichmentContext({
          intent: typeof args.intent === 'string' ? args.intent : undefined,
          focusPaths: Array.isArray(args.focusPaths)
            ? args.focusPaths.filter((v): v is string => typeof v === 'string')
            : undefined,
          tags: Array.isArray(args.tags)
            ? args.tags.filter((v): v is string => typeof v === 'string')
            : undefined,
          agentId: typeof args.agentId === 'string' ? args.agentId : undefined,
          agentName: typeof args.agentName === 'string' ? args.agentName : undefined,
          agentRole: typeof args.agentRole === 'string' ? args.agentRole : undefined,
          parentAgentId: typeof args.parentAgentId === 'string' ? args.parentAgentId : undefined,
          taskTitle: typeof args.taskTitle === 'string' ? args.taskTitle : undefined,
          parentTaskStreamId:
            typeof args.parentTaskStreamId === 'string' ? args.parentTaskStreamId : undefined,
          harness: this.clientHarness,
          agentKind: 'chat'
        });

      case 'register_agent': {
        const rawKind = args.agentKind;
        const agentKind =
          rawKind === 'harness' ||
          rawKind === 'subagent' ||
          rawKind === 'chat' ||
          rawKind === 'subprocess' ||
          rawKind === 'worker'
            ? rawKind
            : 'subagent';
        // Security (L4 trust boundary): MCP registrations always emit non-privileged `chat.turn`
        // attributed to `ai-agent` and never spawn shell processes or overwrite host env.
        const reg = this.agent.registerAgent({
          agentId: typeof args.agentId === 'string' ? args.agentId : undefined,
          agentName: typeof args.agentName === 'string' ? args.agentName : undefined,
          agentRole: typeof args.agentRole === 'string' ? args.agentRole : undefined,
          agentKind,
          parentAgentId: typeof args.parentAgentId === 'string' ? args.parentAgentId : undefined,
          taskStreamId: typeof args.taskStreamId === 'string' ? args.taskStreamId : undefined,
          taskTitle: typeof args.taskTitle === 'string' ? args.taskTitle : undefined,
          parentTaskStreamId:
            typeof args.parentTaskStreamId === 'string' ? args.parentTaskStreamId : undefined,
          sessionId: typeof args.sessionId === 'string' ? args.sessionId : undefined,
          intent: typeof args.intent === 'string' ? args.intent : undefined,
          focusPaths: Array.isArray(args.focusPaths)
            ? args.focusPaths.filter((v): v is string => typeof v === 'string')
            : undefined,
          tags: Array.isArray(args.tags)
            ? args.tags.filter((v): v is string => typeof v === 'string')
            : undefined,
          harness: this.clientHarness,
          actor: { kind: 'ai-agent', id: this.clientHarness, name: this.clientHarness },
          eventType: 'chat.turn',
          materializeContext: true,
          registerPresence: false,
          syncLiveFeed: true
        });
        return {
          agent: reg.agent,
          taskStream: reg.taskStream,
          enrichment: reg.enrichment,
          contextFilePath: reg.materialized?.jsonPath,
          briefFilePath: reg.materialized?.markdownPath,
          eventId: reg.event.id,
          seq: reg.event.seq
        };
      }

      case 'emit_task_stream_event': {
        const taskStreamId = String(args.taskStreamId ?? '').trim();
        if (!taskStreamId) {
          throw new Error('emit_task_stream_event requires a non-empty taskStreamId.');
        }
        const rawPhase = args.phase;
        const phase =
          rawPhase === 'progress' ||
          rawPhase === 'output' ||
          rawPhase === 'chat' ||
          rawPhase === 'complete' ||
          rawPhase === 'fail' ||
          rawPhase === 'crash'
            ? rawPhase
            : 'progress';
        const rawStatus = args.status;
        const status =
          rawStatus === 'queued' ||
          rawStatus === 'running' ||
          rawStatus === 'blocked' ||
          rawStatus === 'completed' ||
          rawStatus === 'failed' ||
          rawStatus === 'crashed' ||
          rawStatus === 'cancelled'
            ? rawStatus
            : undefined;
        return await this.agent.emitTaskStreamEvent({
          taskStreamId,
          agentId: typeof args.agentId === 'string' ? args.agentId : undefined,
          agentName: typeof args.agentName === 'string' ? args.agentName : undefined,
          phase,
          status,
          summary: String(args.summary ?? `Task ${taskStreamId} update`),
          excerpt: typeof args.excerpt === 'string' ? args.excerpt : undefined,
          progressPct:
            typeof args.progressPct === 'number' && Number.isFinite(args.progressPct)
              ? args.progressPct
              : undefined,
          affectedPaths: Array.isArray(args.affectedPaths)
            ? args.affectedPaths.filter((v): v is string => typeof v === 'string')
            : undefined,
          tags: Array.isArray(args.tags)
            ? args.tags.filter((v): v is string => typeof v === 'string')
            : undefined,
          harness: this.clientHarness,
          actor: { kind: 'ai-agent', id: this.clientHarness, name: this.clientHarness }
        });
      }

      case 'list_agents_and_tasks': {
        const rawStatus = typeof args.status === 'string' ? args.status.trim() : undefined;
        const limit =
          typeof args.limit === 'number' && Number.isFinite(args.limit) && args.limit > 0
            ? Math.min(200, Math.floor(args.limit))
            : 50;
        const agentStatus =
          rawStatus === 'active' ||
          rawStatus === 'starting' ||
          rawStatus === 'running' ||
          rawStatus === 'idle' ||
          rawStatus === 'completed' ||
          rawStatus === 'failed' ||
          rawStatus === 'crashed' ||
          rawStatus === 'stopped'
            ? rawStatus
            : undefined;
        const taskStatus =
          rawStatus === 'active' ||
          rawStatus === 'queued' ||
          rawStatus === 'running' ||
          rawStatus === 'blocked' ||
          rawStatus === 'completed' ||
          rawStatus === 'failed' ||
          rawStatus === 'crashed' ||
          rawStatus === 'cancelled'
            ? rawStatus
            : undefined;
        const agents = this.agent.listAgents({
          status: agentStatus,
          parentAgentId: typeof args.parentAgentId === 'string' ? args.parentAgentId : undefined,
          limit
        });
        const taskStreams = this.agent.listTaskStreams({
          status: taskStatus,
          agentId: typeof args.agentId === 'string' ? args.agentId : undefined,
          parentTaskStreamId:
            typeof args.parentTaskStreamId === 'string' ? args.parentTaskStreamId : undefined,
          limit
        });
        return {
          streamHeadSeq: this.agent.store.getHead().lastSeq,
          agentsCount: agents.length,
          taskStreamsCount: taskStreams.length,
          agents,
          taskStreams
        };
      }

      default:
        throw new Error(`Unknown MCP tool: ${name}`);
    }
  }

  /**
   * Starts serialized newline-delimited JSON-RPC 2.0 MCP transport on stdin/stdout
   * with raw-Buffer pre-allocation frame limits, stdin backpressure, EPIPE safety,
   * real-time Bridge propagation of lessons & Number One updates, and graceful shutdown.
   */
  public startStdio(maxLineBytes = 2_000_000): Promise<void> {
    return new Promise<void>((resolve) => {
      const MAX_QUEUED_FRAMES = 16;
      let chunks: Buffer[] = [];
      let bufferedBytes = 0;
      let discardingOversized = false;
      let inFlight = 0;
      let closing = false;
      let stdoutBroken = false;
      let queue = Promise.resolve();

      const safeWrite = (payload: JsonRpcResponse | JsonRpcNotification): void => {
        if (stdoutBroken) return;
        try {
          process.stdout.write(JSON.stringify(payload) + '\n');
        } catch {
          stdoutBroken = true;
        }
      };

      // Attach live real-time Bridge stream tailer to push lessons & Number One updates immediately
      this.startBridgeRelay((notif) => safeWrite(notif));

      const onStdoutError = (err: NodeJS.ErrnoException) => {
        if (
          err.code === 'EPIPE' ||
          err.code === 'ECONNRESET' ||
          err.code === 'ERR_STREAM_DESTROYED'
        ) {
          stdoutBroken = true;
          shutdown();
        }
      };
      process.stdout.on('error', onStdoutError);

      const enqueueLine = (lineBuf: Buffer | null, oversized: boolean): void => {
        inFlight++;
        if (inFlight >= MAX_QUEUED_FRAMES) {
          process.stdin.pause();
        }
        queue = queue
          .then(async () => {
            if (oversized || lineBuf === null) {
              safeWrite({
                jsonrpc: '2.0',
                id: null,
                error: {
                  code: -32600,
                  message: `Request exceeds maximum frame size (${maxLineBytes} bytes)`
                }
              });
              return;
            }
            const trimmed = lineBuf.toString('utf8').trim();
            if (!trimmed) return;
            try {
              const req = JSON.parse(trimmed) as JsonRpcRequest;
              const res = await this.handleRequest(req);
              if (res) {
                safeWrite(res);
              }
            } catch (err) {
              safeWrite({
                jsonrpc: '2.0',
                id: null,
                error: {
                  code: -32700,
                  message: `Parse error: ${redactSecrets(err instanceof Error ? err.message : String(err))}`
                }
              });
            }
          })
          .catch((err) => {
            safeWrite({
              jsonrpc: '2.0',
              id: null,
              error: {
                code: -32603,
                message: redactSecrets(err instanceof Error ? err.message : String(err))
              }
            });
          })
          .finally(() => {
            inFlight = Math.max(0, inFlight - 1);
            if (!closing && inFlight < MAX_QUEUED_FRAMES) {
              process.stdin.resume();
            }
          });
      };

      const onData = (data: Buffer | string) => {
        const buf = Buffer.isBuffer(data) ? data : Buffer.from(data, 'utf8');
        let offset = 0;

        while (offset < buf.length) {
          const nlIdx = buf.indexOf(0x0a, offset);
          const endIdx = nlIdx === -1 ? buf.length : nlIdx;
          const segment = buf.subarray(offset, endIdx);

          if (discardingOversized) {
            if (nlIdx !== -1) {
              discardingOversized = false;
              enqueueLine(null, true);
            }
          } else if (bufferedBytes + segment.length > maxLineBytes) {
            chunks = [];
            bufferedBytes = 0;
            if (nlIdx !== -1) {
              enqueueLine(null, true);
            } else {
              discardingOversized = true;
            }
          } else {
            if (segment.length > 0) {
              chunks.push(Buffer.from(segment));
              bufferedBytes += segment.length;
            }
            if (nlIdx !== -1) {
              const lineBuf = Buffer.concat(chunks, bufferedBytes);
              chunks = [];
              bufferedBytes = 0;
              enqueueLine(lineBuf, false);
            }
          }

          offset = nlIdx === -1 ? buf.length : nlIdx + 1;
        }
      };

      const finish = () => {
        if (closing) return;
        closing = true;
        this.stopBridgeRelay();
        process.stdin.removeListener('data', onData);
        process.stdin.removeListener('end', onEnd);
        process.stdin.removeListener('close', finish);
        process.stdin.removeListener('error', shutdown);
        process.removeListener('SIGINT', shutdown);
        process.removeListener('SIGTERM', shutdown);
        queue.finally(() => {
          process.stdout.removeListener('error', onStdoutError);
          resolve();
        });
      };

      const onEnd = () => {
        if (discardingOversized) {
          discardingOversized = false;
          enqueueLine(null, true);
        } else if (bufferedBytes > 0) {
          const lineBuf = Buffer.concat(chunks, bufferedBytes);
          chunks = [];
          bufferedBytes = 0;
          enqueueLine(lineBuf, false);
        }
        finish();
      };

      const shutdown = () => {
        process.stdin.pause();
        finish();
      };

      process.stdin.on('data', onData);
      process.stdin.once('end', onEnd);
      process.stdin.once('close', finish);
      process.stdin.on('error', shutdown);
      process.once('SIGINT', shutdown);
      process.once('SIGTERM', shutdown);
      process.stdin.resume();
    });
  }
}
