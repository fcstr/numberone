import { spawn } from 'node:child_process';
import fs from 'node:fs';
import os from 'node:os';
import path from 'node:path';
import readline from 'node:readline';
import { pathToFileURL } from 'node:url';
import { afterEach, describe, expect, it } from 'vitest';
import {
  DEFAULT_BRIEF_MAX_BYTES,
  DEFAULT_MCP_MAX_BYTES,
  formatCompactArbitrationResult,
  formatCompactConsultationResult
} from '../src/core/authority-engine.js';
import { NumberOneMcpServer, SLIM_MCP_TOOL_NAMES } from '../src/harness/mcp-server.js';
import { NumberOneAgent } from '../src/harness/number-one.js';

const tmpDirs: string[] = [];
const CLI_BIN = path.resolve(process.cwd(), 'dist/cli.js');

function makeTempDir(prefix: string): string {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), prefix));
  tmpDirs.push(dir);
  return dir;
}

function seedHeavyWorkspace(ws: string, tag: string): NumberOneAgent {
  const agent = new NumberOneAgent(ws);
  agent.attach({
    workspaceName: `heavy-${tag}`,
    installHooks: false,
    installShims: false,
    backfillGitCommits: 0
  });

  for (let i = 0; i < 6; i++) {
    agent.issueDirective({
      title: `${tag} Directive #${i}`,
      directive: `Always enforce ${tag} architectural rule #${i}: ` + 'detailed constraint '.repeat(16),
      rationale: 'Long historical rationale '.repeat(12),
      forbiddenPatterns: [`forbidden_${tag}_${i}`],
      severity: 'mandatory'
    });
  }

  for (let i = 0; i < 30; i++) {
    agent.captureLesson({
      title: `${tag} Lesson #${i}: avoiding pipeline stall on module ${i}`,
      problem: `Failure in module ${i}: ` + 'stack trace details '.repeat(25),
      rootCause: `Root cause ${i}: ` + 'deep analysis '.repeat(20),
      resolution: `Fix ${i}: ` + 'concrete fix steps '.repeat(20),
      preventionRule: `Always apply ${tag} guard #${i} before touching src/mod_${i}.ts: ` + 'rule details '.repeat(15),
      failedApproaches: [
        `retrying blind sleep loop ${i} ` + 'extra note '.repeat(10),
        `mutating global singleton ${i} ` + 'extra note '.repeat(10)
      ],
      affectedPaths: [`src/mod_${i}.ts`],
      tags: [tag, `mod-${i}`, 'pipeline'],
      severity: i % 2 === 0 ? 'high' : 'medium'
    });
  }

  for (let i = 0; i < 20; i++) {
    agent.recordDecision({
      title: `${tag} ADR-${i}: Storage & Rendering Architecture`,
      decision: `Use bounded architecture #${i} ` + 'with full context '.repeat(20),
      rationale: `Benchmarked across 10 runs: ` + 'detailed benchmark notes '.repeat(25),
      tags: [tag, 'architecture']
    });
  }

  return agent;
}

afterEach(() => {
  for (const dir of tmpDirs.splice(0)) {
    try {
      fs.rmSync(dir, { recursive: true, force: true });
    } catch {
      // Ignore transient Windows handle release
    }
  }
});

describe('Token-Budgeted Briefs, Compact MCP Payloads, Slim Profile & Multi-Workspace Routing', () => {
  it('caps default authoritative briefs to <=6KB while preserving verbose full output', () => {
    const ws = makeTempDir('n1-heavy-brief-');
    const agent = seedHeavyWorkspace(ws, 'alpha');

    const compactBrief = agent.getAuthoritativeBrief();
    const verboseBrief = agent.getAuthoritativeBrief([], { verbose: true });

    const compactBytes = Buffer.byteLength(compactBrief, 'utf8');
    const verboseBytes = Buffer.byteLength(verboseBrief, 'utf8');

    expect(compactBytes).toBeLessThanOrEqual(DEFAULT_BRIEF_MAX_BYTES);
    expect(verboseBytes).toBeGreaterThan(DEFAULT_BRIEF_MAX_BYTES * 2);
    expect(compactBrief).toContain('alpha Directive #0');
    expect(compactBrief).toContain('Core Number One Invariants');
    expect(compactBrief).toContain('truncated to 6000B budget');
  });

  it('shrinks oversized arbitrate and consult payloads into <=6KB compact JSON without losing verdicts or trigger IDs', () => {
    const ws = makeTempDir('n1-heavy-arb-');
    const agent = seedHeavyWorkspace(ws, 'beta');

    const rawArb = agent.arbitrate({
      action: 'Modify pipeline modules',
      intent: 'Refactor beta pipeline',
      proposedApproach: 'Try forbidden_beta_0 across src/mod_0.ts',
      targetPaths: ['src/mod_0.ts'],
      tags: ['beta', 'pipeline']
    });
    const rawArbBytes = Buffer.byteLength(JSON.stringify(rawArb, null, 2), 'utf8');
    const compactArb = formatCompactArbitrationResult(rawArb, { workspaceRoot: ws });
    const compactArbBytes = Buffer.byteLength(JSON.stringify(compactArb), 'utf8');

    expect(rawArbBytes).toBeGreaterThan(DEFAULT_MCP_MAX_BYTES * 2);
    expect(compactArbBytes).toBeLessThanOrEqual(DEFAULT_MCP_MAX_BYTES);
    expect(compactArb.verdict).toBe(rawArb.verdict);
    expect(compactArb.conflicts.length).toBeGreaterThan(0);
    expect(compactArb.compact).toBe(true);
    expect(compactArb.recordedEventId).toBe(rawArb.recordedEvent?.id);

    const rawConsult = agent.consult(
      { intent: 'Fix beta pipeline stall', targetPaths: ['src/mod_0.ts'], tags: ['beta', 'pipeline'] },
      { reportTriggers: true, surface: 'mcp' }
    );
    const rawConsultBytes = Buffer.byteLength(JSON.stringify(rawConsult, null, 2), 'utf8');
    const compactConsult = formatCompactConsultationResult(rawConsult, { workspaceRoot: ws });
    const compactConsultBytes = Buffer.byteLength(JSON.stringify(compactConsult), 'utf8');

    expect(rawConsultBytes).toBeGreaterThan(DEFAULT_MCP_MAX_BYTES * 2);
    expect(compactConsultBytes).toBeLessThanOrEqual(DEFAULT_MCP_MAX_BYTES);
    expect(compactConsult.totalLessonsMatched).toBe(rawConsult.lessons.length);
    expect(compactConsult.reportedTriggers.length).toBeGreaterThan(0);
    expect(compactConsult.reportedTriggers[0]?.lesson.id).toBeTruthy();
  });

  it('supports slim MCP profile (6 tools), dynamic multi-workspace routing, anti-pollution guard, and L4 pinned guard', async () => {
    const wsA = makeTempDir('n1-ws-a-');
    const wsB = makeTempDir('n1-ws-b-');
    const wsUnattached = makeTempDir('n1-ws-unattached-');

    const agentA = seedHeavyWorkspace(wsA, 'project-alpha');
    seedHeavyWorkspace(wsB, 'project-beta');

    // 1. Pinned server MUST reject cross-workspace override (L4 trust boundary)
    const pinnedMcp = new NumberOneMcpServer(agentA, { profile: 'slim' });
    const toolsList = await pinnedMcp.handleRequest({ jsonrpc: '2.0', id: 1, method: 'tools/list' });
    const toolNames = ((toolsList?.result as { tools: Array<{ name: string }> }).tools).map((t) => t.name);
    expect(toolNames.length).toBe(SLIM_MCP_TOOL_NAMES.size);
    expect(new Set(toolNames)).toEqual(SLIM_MCP_TOOL_NAMES);

    const crossErr = await pinnedMcp.handleRequest({
      jsonrpc: '2.0',
      id: 2,
      method: 'tools/call',
      params: { name: 'get_authoritative_brief', arguments: { workspace: wsB } }
    });
    expect(crossErr?.error?.message).toContain('pinned to workspace');

    // 2. Auto-workspace server routes cleanly to wsA, wsB, and refuses to leak or auto-attach wsUnattached
    const unattachedAgent = new NumberOneAgent(wsUnattached);
    const dynamicMcp = new NumberOneMcpServer(unattachedAgent, {
      profile: 'slim',
      autoWorkspace: true
    });

    // Initialize with rootUri pointing to wsB
    await dynamicMcp.handleRequest({
      jsonrpc: '2.0',
      id: 10,
      method: 'initialize',
      params: { rootUri: pathToFileURL(wsB).href }
    });

    const briefFromInit = await dynamicMcp.handleRequest({
      jsonrpc: '2.0',
      id: 11,
      method: 'tools/call',
      params: { name: 'get_authoritative_brief', arguments: {} }
    });
    const briefBText = (briefFromInit?.result as { content: Array<{ text: string }> }).content[0]!.text;
    expect(briefBText).toContain('project-beta');
    expect(briefBText).not.toContain('project-alpha');
    expect(Buffer.byteLength(briefBText, 'utf8')).toBeLessThanOrEqual(DEFAULT_MCP_MAX_BYTES);

    // Explicit workspace arg routes to wsA
    const briefARes = await dynamicMcp.handleRequest({
      jsonrpc: '2.0',
      id: 12,
      method: 'tools/call',
      params: { name: 'get_authoritative_brief', arguments: { workspace: wsA } }
    });
    const briefAText = (briefARes?.result as { content: Array<{ text: string }> }).content[0]!.text;
    expect(briefAText).toContain('project-alpha');
    expect(briefAText).not.toContain('project-beta');
    expect(Buffer.byteLength(briefAText, 'utf8')).toBeLessThanOrEqual(DEFAULT_MCP_MAX_BYTES);

    // Explicit unattached workspace returns tiny { attached: false } and NEVER creates .numberone/
    const unattachedRes = await dynamicMcp.handleRequest({
      jsonrpc: '2.0',
      id: 13,
      method: 'tools/call',
      params: { name: 'consult_number_one', arguments: { workspace: wsUnattached, intent: 'test' } }
    });
    const unattachedJson = JSON.parse(
      (unattachedRes?.result as { content: Array<{ text: string }> }).content[0]!.text
    ) as { attached: boolean; workspaceRoot: string };
    expect(unattachedJson.attached).toBe(false);
    expect(fs.existsSync(path.join(wsUnattached, '.numberone'))).toBe(false);
  });

  it('runs real stdio CLI `n1 mcp --profile slim --auto-workspace` without spilling >6KB payloads', async () => {
    const ws = makeTempDir('n1-stdio-slim-');
    seedHeavyWorkspace(ws, 'gamma');

    const child = spawn(process.execPath, [CLI_BIN, 'mcp', '--profile', 'slim', '--auto-workspace'], {
      cwd: os.tmpdir(),
      stdio: ['pipe', 'pipe', 'pipe']
    });
    const rl = readline.createInterface({ input: child.stdout, crlfDelay: Infinity });
    const pending = new Map<number, (msg: any) => void>();
    rl.on('line', (line) => {
      const parsed = JSON.parse(line);
      if (typeof parsed.id === 'number' && pending.has(parsed.id)) {
        const res = pending.get(parsed.id)!;
        pending.delete(parsed.id);
        res(parsed);
      }
    });
    const sendRpc = (id: number, method: string, params?: Record<string, unknown>) =>
      new Promise<any>((resolve) => {
        pending.set(id, resolve);
        child.stdin.write(JSON.stringify({ jsonrpc: '2.0', id, method, params }) + '\n');
      });

    try {
      await sendRpc(1, 'initialize', { rootUri: pathToFileURL(ws).href });
      const listRes = await sendRpc(2, 'tools/list');
      expect(listRes.result.tools.length).toBe(6);

      const arbRes = await sendRpc(3, 'tools/call', {
        name: 'arbitrate_action',
        arguments: {
          workspace: ws,
          action: 'Update gamma pipeline',
          intent: 'Refactor gamma pipeline',
          targetPaths: ['src/mod_0.ts'],
          tags: ['gamma', 'pipeline']
        }
      });
      const arbText: string = arbRes.result.content[0].text;
      expect(Buffer.byteLength(arbText, 'utf8')).toBeLessThanOrEqual(DEFAULT_MCP_MAX_BYTES);
      expect(JSON.parse(arbText).compact).toBe(true);
    } finally {
      rl.close();
      child.stdin.end();
      await new Promise<void>((resolve) => {
        child.once('exit', () => resolve());
        child.kill('SIGTERM');
        setTimeout(resolve, 500);
      });
    }
  });
});
