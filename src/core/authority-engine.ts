import path from 'node:path';
import { getInstalledNumberOneVersion, isNewerVersion } from '../bridge/semver.js';
import {
  CORE_LESSON_TESTING_SUITES_ID,
  getInstitutionalLessons,
  normalizeLessonKey
} from './core-lessons.js';
import { LessonEngine, LessonMatch } from './lesson-engine.js';
import { StreamStore } from './stream-store.js';
import {
  DecisionRecord,
  DirectiveRecord,
  LessonRecord,
  LessonSourceKind,
  LessonTriggerOutcome,
  StreamEvent,
  WorkspaceProjection
} from './types.js';
import { generateUlid } from './ulid.js';
import { redactSecrets } from '../utils/redactor.js';
import { compileSafeRegex, matchGlobLinear, MAX_REGEX_INPUT_LENGTH } from '../utils/safe-regex.js';

export type AuthorityLevel =
  | 'L1_SOR_INVARIANT'
  | 'L2_NUMBER_ONE_DIRECTIVE'
  | 'L3_OFFICER_GATE'
  | 'L4_SESSION_CONTEXT';

export type ArbitrationVerdict = 'APPROVE' | 'APPROVE_WITH_CONDITIONS' | 'OVERRIDE' | 'BLOCK';

export interface ArbitrationProposal {
  action: string;
  intent: string;
  targetPaths?: string[];
  command?: string;
  proposedApproach?: string;
  sessionAssumptions?: string[];
  tags?: string[];
  harness?: string;
  sessionId?: string;
}

export interface AuthorityConflict {
  level: AuthorityLevel;
  sourceType: 'directive' | 'lesson' | 'failed_attempt' | 'decision';
  sourceId: string;
  eventId: string;
  severity: 'advisory' | 'mandatory' | 'blocking';
  message: string;
  authoritativeGuidance: string;
}

export interface ArbitrationTriggeredLesson {
  lessonId: string;
  title: string;
  source: LessonSourceKind;
  outcome: LessonTriggerOutcome;
  score: number;
  reasons: string[];
  severity: LessonRecord['severity'];
  usageEventId?: string;
}

export const DEFAULT_BRIEF_MAX_BYTES = 6000;
export const DEFAULT_MCP_MAX_BYTES = 6000;

export interface BriefOptions {
  /** Hard UTF-8 byte cap for the compiled brief (default: 6000 when compact; Infinity when verbose). */
  maxBytes?: number;
  /** When true, emit full uncapped legacy brief with complete rationales and agent listings. */
  verbose?: boolean;
  maxLessons?: number;
  maxDecisions?: number;
  maxIssues?: number;
  maxCrashes?: number;
  maxRecentTriggers?: number;
  includeAgents?: boolean;
}

export interface CompactFormatOptions {
  /** Hard UTF-8 byte cap for serialized compact JSON responses (default: 6000). */
  maxBytes?: number;
  workspaceRoot?: string;
}

function clipCompactText(value: string | undefined | null, maxLen: number): string {
  if (!value) return '';
  const clean = value.replace(/\s+/g, ' ').trim();
  if (clean.length <= maxLen) return clean;
  if (maxLen <= 1) return clean.slice(0, maxLen);
  return `${clean.slice(0, maxLen - 1)}…`;
}

export interface ArbitrationResult {
  verdict: ArbitrationVerdict;
  supersedesSessionContext: boolean;
  precedenceOrder: AuthorityLevel[];
  conflicts: AuthorityConflict[];
  relevantLessons: LessonMatch[];
  triggeredLessons: ArbitrationTriggeredLesson[];
  applicableDirectives: DirectiveRecord[];
  applicableDecisions: DecisionRecord[];
  authoritativeSummary: string;
  recordedEvent?: StreamEvent;
}

export interface CompactArbitrationResult {
  verdict: ArbitrationVerdict;
  supersedesSessionContext: boolean;
  precedenceOrder: AuthorityLevel[];
  workspaceRoot?: string;
  compact: true;
  conflicts: Array<{
    level: AuthorityLevel;
    sourceType: AuthorityConflict['sourceType'];
    sourceId: string;
    severity: AuthorityConflict['severity'];
    message: string;
    authoritativeGuidance: string;
  }>;
  triggeredLessons: Array<{
    lessonId: string;
    title: string;
    source: LessonSourceKind;
    outcome: LessonTriggerOutcome;
    severity: LessonRecord['severity'];
  }>;
  applicableDirectives: Array<{
    id: string;
    title: string;
    severity: DirectiveRecord['severity'];
    directive: string;
    forbiddenPatterns?: string[];
  }>;
  relevantLessons: Array<{
    score: number;
    reasons: string[];
    lesson: {
      id: string;
      title: string;
      severity: LessonRecord['severity'];
      preventionRule: string;
      resolution?: string;
      failedApproaches?: string[];
    };
  }>;
  totalRelevantLessons: number;
  applicableDecisionsCount: number;
  applicableDecisions: Array<{ id: string; title: string; decision: string }>;
  authoritativeSummary: string;
  recordedEventId?: string;
  recordedEventSeq?: number;
  truncated?: boolean;
}

export interface ConsultationRawResult {
  lessons: LessonMatch[];
  failedAttempts: WorkspaceProjection['failedAttempts'];
  activeDirectives: WorkspaceProjection['directives'][string][];
  unresolvedCrashes: WorkspaceProjection['crashes'];
  reportedTriggers: Array<{
    lesson: { id: string; title: string };
    appliedCount: number;
    usage?: { surface?: string; outcome?: string };
  }>;
}

export interface CompactConsultationResult {
  workspaceRoot?: string;
  compact: true;
  totalLessonsMatched: number;
  lessons: Array<{
    score: number;
    reasons: string[];
    lesson: {
      id: string;
      title: string;
      severity: LessonRecord['severity'];
      preventionRule: string;
      resolution?: string;
      failedApproaches?: string[];
    };
  }>;
  failedAttempts: Array<{ approach: string; reason: string; seq?: number }>;
  activeDirectives: Array<{
    id: string;
    title: string;
    severity: DirectiveRecord['severity'];
    directive: string;
    forbiddenPatterns?: string[];
  }>;
  unresolvedCrashes: Array<{
    seq: number;
    command: string;
    exitCode: number | null;
    errorSignature: string;
  }>;
  reportedTriggers: Array<{
    lesson: { id: string; title: string };
    appliedCount: number;
    surface?: string;
    outcome?: string;
  }>;
  truncated?: boolean;
}

/**
 * Formats an ArbitrationResult into a compact, token-budgeted payload (default <= 6 KB)
 * that eliminates raw SHA-256 event chains, storage manifests, and redundant prose while
 * preserving verdicts, conflicts, triggered lessons, directives, and top prevention rules.
 */
export function formatCompactArbitrationResult(
  result: ArbitrationResult,
  options: CompactFormatOptions = {}
): CompactArbitrationResult {
  const maxBytes =
    typeof options.maxBytes === 'number' && Number.isFinite(options.maxBytes) && options.maxBytes >= 512
      ? Math.floor(options.maxBytes)
      : DEFAULT_MCP_MAX_BYTES;

  const compact: CompactArbitrationResult = {
    verdict: result.verdict,
    supersedesSessionContext: result.supersedesSessionContext,
    precedenceOrder: result.precedenceOrder,
    ...(options.workspaceRoot ? { workspaceRoot: options.workspaceRoot } : {}),
    compact: true,
    conflicts: result.conflicts.slice(0, 8).map((c) => ({
      level: c.level,
      sourceType: c.sourceType,
      sourceId: c.sourceId,
      severity: c.severity,
      message: clipCompactText(c.message, 220),
      authoritativeGuidance: clipCompactText(c.authoritativeGuidance, 260)
    })),
    triggeredLessons: result.triggeredLessons.slice(0, 8).map((t) => ({
      lessonId: t.lessonId,
      title: clipCompactText(t.title, 140),
      source: t.source,
      outcome: t.outcome,
      severity: t.severity
    })),
    applicableDirectives: result.applicableDirectives.slice(0, 8).map((d) => ({
      id: d.id,
      title: clipCompactText(d.title, 120),
      severity: d.severity,
      directive: clipCompactText(d.directive, 220),
      ...(d.forbiddenPatterns.length > 0 ? { forbiddenPatterns: d.forbiddenPatterns.slice(0, 5) } : {})
    })),
    relevantLessons: result.relevantLessons.slice(0, 5).map((m) => ({
      score: m.score,
      reasons: m.reasons.slice(0, 3).map((r) => clipCompactText(r, 120)),
      lesson: {
        id: m.lesson.id,
        title: clipCompactText(m.lesson.title, 140),
        severity: m.lesson.severity,
        preventionRule: clipCompactText(m.lesson.preventionRule, 220),
        ...(m.lesson.resolution ? { resolution: clipCompactText(m.lesson.resolution, 160) } : {}),
        ...(m.lesson.failedApproaches.length > 0
          ? { failedApproaches: m.lesson.failedApproaches.slice(0, 3).map((fa) => clipCompactText(fa, 140)) }
          : {})
      }
    })),
    totalRelevantLessons: result.relevantLessons.length,
    applicableDecisionsCount: result.applicableDecisions.length,
    applicableDecisions: result.applicableDecisions.slice(-5).map((dec) => ({
      id: dec.id,
      title: clipCompactText(dec.title, 110),
      decision: clipCompactText(dec.decision, 150)
    })),
    authoritativeSummary: clipCompactText(result.authoritativeSummary, 1000),
    ...(result.recordedEvent
      ? { recordedEventId: result.recordedEvent.id, recordedEventSeq: result.recordedEvent.seq }
      : {})
  };

  const byteLen = () => Buffer.byteLength(JSON.stringify(compact), 'utf8');
  if (byteLen() > maxBytes) {
    compact.truncated = true;
    while (compact.applicableDecisions.length > 0 && byteLen() > maxBytes) {
      compact.applicableDecisions.pop();
    }
    if (byteLen() > maxBytes && compact.authoritativeSummary.length > 320) {
      compact.authoritativeSummary = clipCompactText(compact.authoritativeSummary, 320);
    }
    while (compact.relevantLessons.length > 1 && byteLen() > maxBytes) {
      compact.relevantLessons.pop();
    }
    while (compact.applicableDirectives.length > 2 && byteLen() > maxBytes) {
      compact.applicableDirectives.pop();
    }
  }
  return compact;
}

/**
 * Formats a NumberOneAgent.consult() result into a compact, token-budgeted payload (default <= 6 KB)
 * while preserving top lesson matches, directives, dead-ends, unresolved crashes, and
 * `reportedTriggers[].lesson.id` compatibility.
 */
export function formatCompactConsultationResult(
  result: ConsultationRawResult,
  options: CompactFormatOptions = {}
): CompactConsultationResult {
  const maxBytes =
    typeof options.maxBytes === 'number' && Number.isFinite(options.maxBytes) && options.maxBytes >= 512
      ? Math.floor(options.maxBytes)
      : DEFAULT_MCP_MAX_BYTES;

  const compact: CompactConsultationResult = {
    ...(options.workspaceRoot ? { workspaceRoot: options.workspaceRoot } : {}),
    compact: true,
    totalLessonsMatched: result.lessons.length,
    lessons: result.lessons.slice(0, 8).map((m) => ({
      score: m.score,
      reasons: m.reasons.slice(0, 3).map((r) => clipCompactText(r, 120)),
      lesson: {
        id: m.lesson.id,
        title: clipCompactText(m.lesson.title, 140),
        severity: m.lesson.severity,
        preventionRule: clipCompactText(m.lesson.preventionRule, 220),
        ...(m.lesson.resolution ? { resolution: clipCompactText(m.lesson.resolution, 160) } : {}),
        ...(m.lesson.failedApproaches.length > 0
          ? { failedApproaches: m.lesson.failedApproaches.slice(0, 3).map((fa) => clipCompactText(fa, 140)) }
          : {})
      }
    })),
    failedAttempts: result.failedAttempts.slice(-5).map((fa) => ({
      approach: clipCompactText(fa.approach, 150),
      reason: clipCompactText(fa.reason, 180),
      ...(typeof fa.seq === 'number' ? { seq: fa.seq } : {})
    })),
    activeDirectives: result.activeDirectives.slice(0, 8).map((d) => ({
      id: d.id,
      title: clipCompactText(d.title, 120),
      severity: d.severity,
      directive: clipCompactText(d.directive, 220),
      ...(d.forbiddenPatterns.length > 0 ? { forbiddenPatterns: d.forbiddenPatterns.slice(0, 5) } : {})
    })),
    unresolvedCrashes: result.unresolvedCrashes.slice(-5).map((c) => ({
      seq: c.seq,
      command: clipCompactText(c.command, 120),
      exitCode: c.exitCode,
      errorSignature: clipCompactText(c.errorSignature, 160)
    })),
    reportedTriggers: result.reportedTriggers.slice(0, 10).map((t) => ({
      lesson: { id: t.lesson.id, title: clipCompactText(t.lesson.title, 120) },
      appliedCount: t.appliedCount,
      ...(t.usage?.surface ? { surface: t.usage.surface } : {}),
      ...(t.usage?.outcome ? { outcome: t.usage.outcome } : {})
    }))
  };

  const byteLen = () => Buffer.byteLength(JSON.stringify(compact), 'utf8');
  if (byteLen() > maxBytes) {
    compact.truncated = true;
    while (compact.unresolvedCrashes.length > 1 && byteLen() > maxBytes) {
      compact.unresolvedCrashes.pop();
    }
    while (compact.failedAttempts.length > 1 && byteLen() > maxBytes) {
      compact.failedAttempts.pop();
    }
    while (compact.lessons.length > 2 && byteLen() > maxBytes) {
      compact.lessons.pop();
    }
    while (compact.activeDirectives.length > 2 && byteLen() > maxBytes) {
      compact.activeDirectives.pop();
    }
  }
  return compact;
}

function normalizeScopePath(p: string): string {
  const posix = p.replace(/\\/g, '/');
  let norm = path.posix.normalize(posix);
  while (norm.startsWith('./')) {
    norm = norm.slice(2);
  }
  let start = 0;
  while (start < norm.length && norm.charCodeAt(start) === 47 /* '/' */) {
    start += 1;
  }
  let end = norm.length;
  while (end > start && norm.charCodeAt(end - 1) === 47 /* '/' */) {
    end -= 1;
  }
  norm = norm.slice(start, end);
  return norm === '.' ? '' : norm;
}

function isWildcardScopePath(scopePath: string): boolean {
  const s = normalizeScopePath(scopePath);
  return s === '' || s === '*' || s === '**';
}

function pathMatchesScope(targetPath: string, scopePath: string): boolean {
  const t = normalizeScopePath(targetPath);
  const s = normalizeScopePath(scopePath);
  if (s === '*' || s === '**' || s === '') return true;
  if (t === s) return true;
  if (s.includes('*') || s.includes('?')) {
    return matchGlobLinear(t, s);
  }
  if (t.startsWith(s + '/')) return true;
  return false;
}

const CONTRAST_SPLIT_RX =
  /(?=\b(?:instead\s+of|rather\s+than|as\s+opposed\s+to|not\s+using|without\b)\b)|\b(?:but\s+rather|whereas)\b/i;

const LEADING_NEGATION_RX =
  /^(?:do\s+not|don't|never|avoid|avoiding|instead\s+of|rather\s+than|as\s+opposed\s+to|without|forbid|prohibit|not\s+using|no\s+longer)\b/i;

const SWITCH_BACK_AFFIRMATIVE_RX = /\b(?:by\s+using|by\s+running|by\s+calling|by\s+enabling)\b/i;

/**
 * Extracts affirmative spans while preserving dotted identifiers (`0.0.0.0/0`, `child_process.exec`,
 * `package.json`), handling contrast phrases (`X instead of Y` -> keeps `X`, drops `Y`), and
 * preventing bypasses like `"Deploy with --no-verify without waiting"` or `"Avoid boilerplate by using eval()"`.
 */
export function extractAffirmativeClauses(text: string): string[] {
  // Split ONLY on real sentence boundaries (period followed by whitespace/EOL, semicolon, newline)
  const sentences = text
    .split(/(?:\.(?=\s|$)|[;\n])+/g)
    .map((s) => s.trim())
    .filter(Boolean);

  const affirmative: string[] = [];

  for (const sentence of sentences) {
    const contrastSpans = sentence
      .split(CONTRAST_SPLIT_RX)
      .map((s) => s.trim())
      .filter(Boolean);

    for (const span of contrastSpans) {
      if (LEADING_NEGATION_RX.test(span)) {
        // Check if negated prefix switches back to affirmative ("Avoid boilerplate by using eval(x)")
        const sw = SWITCH_BACK_AFFIRMATIVE_RX.exec(span);
        if (sw) {
          const tail = span.slice(sw.index + sw[0].length).trim();
          if (tail && !LEADING_NEGATION_RX.test(tail)) {
            affirmative.push(tail);
          }
        }
        continue;
      }
      affirmative.push(span);
    }
  }

  return affirmative;
}

function matchesRawPattern(text: string, pattern: string): boolean {
  if (!pattern || !text) return false;
  const bounded = text.length > MAX_REGEX_INPUT_LENGTH ? text.slice(0, MAX_REGEX_INPUT_LENGTH) : text;
  const safeRx = compileSafeRegex(pattern, 'i');
  if (safeRx) {
    return safeRx.test(bounded);
  }
  return bounded.toLowerCase().includes(pattern.toLowerCase());
}

function matchesPatternInAffirmativeText(fullText: string, pattern: string): boolean {
  if (!pattern) return false;
  const affirmative = extractAffirmativeClauses(fullText);
  if (affirmative.length === 0) return false;
  const safeRx = compileSafeRegex(pattern, 'i');
  return affirmative.some((clause) => {
    const bounded =
      clause.length > MAX_REGEX_INPUT_LENGTH ? clause.slice(0, MAX_REGEX_INPUT_LENGTH) : clause;
    if (safeRx) {
      return safeRx.test(bounded);
    }
    return bounded.toLowerCase().includes(pattern.toLowerCase());
  });
}

const STOP_WORDS = new Set([
  'the',
  'and',
  'for',
  'use',
  'with',
  'from',
  'that',
  'this',
  'into',
  'using',
  'used',
  'when',
  'where',
  'have',
  'will',
  'code',
  'file',
  'not',
  'run',
  'set',
  'add',
  'get'
]);

const SHORT_TECH_TOKENS = new Set(['db', 'rm', 'ci', 'cd', 'ip', 'ca', 'go', 'js', 'ts', 'py', 'sh']);

function stripTrailingFailedNote(phrase: string): string {
  if (!phrase.endsWith(')')) return phrase;
  const idx = phrase.toLowerCase().indexOf('(failed:');
  if (idx === -1) return phrase;
  return phrase.slice(0, idx).trimEnd();
}

function extractSignificantTokens(phrase: string): string[] {
  const cleaned = stripTrailingFailedNote(phrase);
  const raw = cleaned.toLowerCase().match(/[a-z0-9_.-]{2,}/g) ?? [];
  return raw.filter((w) => {
    if (STOP_WORDS.has(w)) return false;
    return w.length >= 3 || SHORT_TECH_TOKENS.has(w);
  });
}

function clauseMatchesApproach(clause: string, normalizedFailed: string, targetTokens: string[]): boolean {
  const lower = clause.toLowerCase();
  if (normalizedFailed.length >= 6 && lower.includes(normalizedFailed)) {
    return true;
  }
  const clauseTokens = new Set(extractSignificantTokens(clause));
  const matched = targetTokens.filter((t) => clauseTokens.has(t)).length;
  const required =
    targetTokens.length <= 2 ? targetTokens.length : Math.max(3, Math.ceil(targetTokens.length * 0.75));
  return matched >= required;
}

/**
 * Checks whether any affirmative clause of the proposal (or raw executable command)
 * proposes repeating a historically failed approach.
 */
function affirmativelyRepeatsApproach(
  proposalText: string,
  failedApproach: string,
  rawCommand = ''
): boolean {
  const cleanedFailed = stripTrailingFailedNote(failedApproach).trim();
  const targetTokens = extractSignificantTokens(cleanedFailed);
  if (targetTokens.length === 0) return false;

  const normalizedFailed = cleanedFailed.toLowerCase();

  if (rawCommand.trim().length > 0 && clauseMatchesApproach(rawCommand, normalizedFailed, targetTokens)) {
    return true;
  }

  const affirmativeClauses = extractAffirmativeClauses(proposalText);
  for (const clause of affirmativeClauses) {
    if (clauseMatchesApproach(clause, normalizedFailed, targetTokens)) {
      return true;
    }
  }
  return false;
}

/**
 * Authoritative SoR Arbitration Engine.
 *
 * Precedence Ladder:
 *   L1: SoR Invariants & Verified Lessons Learned
 *   L2: Number One Authoritative Directives
 *   L3: Bridge Crew Officer Mandatory Gates
 *   L4: Current Ephemeral Session / Harness Context (lowest priority)
 */
export class AuthorityEngine {
  private readonly store: StreamStore;
  private readonly lessonEngine: LessonEngine;

  public static readonly PRECEDENCE: AuthorityLevel[] = [
    'L1_SOR_INVARIANT',
    'L2_NUMBER_ONE_DIRECTIVE',
    'L3_OFFICER_GATE',
    'L4_SESSION_CONTEXT'
  ];

  constructor(store: StreamStore, lessonEngine: LessonEngine) {
    this.store = store;
    this.lessonEngine = lessonEngine;
  }

  public arbitrate(
    state: WorkspaceProjection,
    proposal: ArbitrationProposal,
    options: {
      recordAuditEvent?: boolean;
      reportLessonTriggers?: boolean;
      extraLessons?: LessonRecord[];
    } = {}
  ): ArbitrationResult {
    const conflicts: AuthorityConflict[] = [];
    const targetPaths = proposal.targetPaths ?? [];
    const rawCommand = (proposal.command ?? '').trim();
    const proseApproach = [
      proposal.proposedApproach ?? '',
      ...(proposal.sessionAssumptions ?? [])
    ]
      .filter(Boolean)
      .join('\n');
    const proseProposalText = [proposal.action, proposal.intent, proseApproach]
      .filter(Boolean)
      .join('\n');

    const proposalTags = new Set((proposal.tags ?? []).map((t) => t.toLowerCase()));

    // 1. Check active authoritative directives (L2 / L3)
    const applicableDirectives: DirectiveRecord[] = [];
    for (const directive of Object.values(state.directives)) {
      if (!directive.active) continue;

      const hasPathScope = directive.scopePaths.length > 0;
      const hasTagScope = directive.scopeTags.length > 0;
      const hasWildcardPathScope =
        hasPathScope && directive.scopePaths.some((sp) => isWildcardScopePath(sp));

      const pathMatch =
        hasWildcardPathScope ||
        (hasPathScope &&
          targetPaths.some((tp) => directive.scopePaths.some((sp) => pathMatchesScope(tp, sp))));
      const tagMatch =
        hasTagScope &&
        directive.scopeTags.some((st) => proposalTags.has(st.toLowerCase()));

      // Global when both scopePaths and scopeTags are empty, or when scopePaths contains a wildcard (*, **, .)
      const inScope = (!hasPathScope && !hasTagScope) || pathMatch || tagMatch;

      if (inScope) {
        applicableDirectives.push(directive);

        for (const forbidden of directive.forbiddenPatterns) {
          const hitProse = matchesPatternInAffirmativeText(proseProposalText, forbidden);
          const hitCommand = rawCommand.length > 0 && matchesRawPattern(rawCommand, forbidden);
          if (hitProse || hitCommand) {
            conflicts.push({
              level: directive.issuedBy === 'numberone' ? 'L2_NUMBER_ONE_DIRECTIVE' : 'L3_OFFICER_GATE',
              sourceType: 'directive',
              sourceId: directive.id,
              eventId: directive.eventId,
              severity: directive.severity,
              message: `Proposal violates active directive "${directive.title}" (matched forbidden pattern: ${forbidden}).`,
              authoritativeGuidance: directive.directive
            });
          }
        }

        if ((proposal.proposedApproach || proposal.command) && directive.requiredPatterns.length > 0) {
          for (const required of directive.requiredPatterns) {
            const hitProse = matchesPatternInAffirmativeText(proseProposalText, required);
            const hitCommand = rawCommand.length > 0 && matchesRawPattern(rawCommand, required);
            if (!hitProse && !hitCommand) {
              conflicts.push({
                level: directive.issuedBy === 'numberone' ? 'L2_NUMBER_ONE_DIRECTIVE' : 'L3_OFFICER_GATE',
                sourceType: 'directive',
                sourceId: directive.id,
                eventId: directive.eventId,
                severity: directive.severity === 'blocking' ? 'mandatory' : directive.severity,
                message: `Proposal omits required invariant from directive "${directive.title}" (missing: ${required}).`,
                authoritativeGuidance: directive.directive
              });
            }
          }
        }
      }
    }

    // 2. Check verified lessons learned & previously failed approaches (L1)
    const relevantLessons = this.lessonEngine.findRelevantLessons(
      state,
      {
        intent: `${proposal.action} ${proposal.intent} ${proposal.proposedApproach ?? ''}`,
        targetPaths,
        command: proposal.command,
        tags: proposal.tags
      },
      options.extraLessons ?? []
    );

    for (const match of relevantLessons) {
      const lesson = match.lesson;
      for (const failed of lesson.failedApproaches) {
        if (affirmativelyRepeatsApproach(proseProposalText, failed, rawCommand)) {
          conflicts.push({
            level: lesson.verified ? 'L1_SOR_INVARIANT' : 'L3_OFFICER_GATE',
            sourceType: 'lesson',
            sourceId: lesson.id,
            eventId: lesson.eventId,
            severity: lesson.verified && lesson.severity === 'critical' ? 'blocking' : 'mandatory',
            message: `Proposed approach repeats failed approach recorded in lesson "${lesson.title}": "${failed}".`,
            authoritativeGuidance: `Apply verified resolution: ${lesson.resolution || lesson.preventionRule}`
          });
        }
      }
    }

    // 2b. Enforce built-in L1 core invariant: never release or deploy features without automated test suites
    const coreTestingLesson = getInstitutionalLessons().find(
      (l) => l.id === CORE_LESSON_TESTING_SUITES_ID
    );
    if (coreTestingLesson) {
      const alreadyFlagged = conflicts.some(
        (c) => c.sourceType === 'lesson' && c.sourceId === coreTestingLesson.id
      );
      if (!alreadyFlagged) {
        const sentences = proseProposalText
          .split(/(?:\.(?=\s|$)|[;\n])+/g)
          .map((s) => s.trim())
          .filter(Boolean);
        const nonNegatedSentences = sentences.filter((s) => !LEADING_NEGATION_RX.test(s));
        const releaseWithoutTestsRx =
          /\b(?:release|deploy|ship|publish|merge)\b[^.\n]{0,120}\bwithout\s+(?:running\s+|writing\s+|adding\s+|any\s+)?(?:automated\s+)?test(?:s|ing|\s+suites?)?\b/i;
        const skipTestsRx =
          /(?:--skip-tests\b|\bskip(?:ping)?\s+(?:the\s+)?(?:automated\s+)?test(?:s|ing|\s+suites?)?\b|\bno\s+tests?\s+(?:needed|required)\b)/i;
        const violatesInProse = nonNegatedSentences.some((s) => {
          const bounded = s.length > MAX_REGEX_INPUT_LENGTH ? s.slice(0, MAX_REGEX_INPUT_LENGTH) : s;
          return releaseWithoutTestsRx.test(bounded) || skipTestsRx.test(bounded);
        });
        const violatesInCommand = rawCommand.length > 0 && skipTestsRx.test(rawCommand.slice(0, MAX_REGEX_INPUT_LENGTH));
        if (violatesInProse || violatesInCommand) {
          conflicts.push({
            level: 'L1_SOR_INVARIANT',
            sourceType: 'lesson',
            sourceId: coreTestingLesson.id,
            eventId: coreTestingLesson.eventId,
            severity: 'blocking',
            message: `Proposal violates core Number One invariant "${coreTestingLesson.title}".`,
            authoritativeGuidance: coreTestingLesson.preventionRule
          });
        }
      }
    }

    // 3. Check raw failed attempts history (L1)
    const relevantFailedAttempts = this.lessonEngine.findRelevantFailedAttempts(state, {
      intent: `${proposal.action} ${proposal.intent} ${proposal.proposedApproach ?? ''}`,
      targetPaths,
      command: proposal.command,
      tags: proposal.tags
    });
    for (const attempt of relevantFailedAttempts) {
      if (affirmativelyRepeatsApproach(proseProposalText, attempt.approach, rawCommand)) {
        conflicts.push({
          level: 'L1_SOR_INVARIANT',
          sourceType: 'failed_attempt',
          sourceId: attempt.eventId,
          eventId: attempt.eventId,
          severity: 'mandatory',
          message: `Proposal retries dead-end recorded at seq #${attempt.seq}: "${attempt.approach}" (failed: ${attempt.reason}).`,
          authoritativeGuidance: `Avoid dead-end from seq #${attempt.seq}.`
        });
      }
    }

    // 4. Find applicable active architectural decisions
    const applicableDecisions = Object.values(state.decisions).filter((d) => {
      if (d.status !== 'active') return false;
      const pathHit =
        d.affectedPaths.length > 0 &&
        targetPaths.some((tp) => d.affectedPaths.some((dp) => pathMatchesScope(tp, dp)));
      const tagHit = d.tags.some((t) => proposalTags.has(t.toLowerCase()));
      return pathHit || tagHit;
    });

    const hasBlocking = conflicts.some((c) => c.severity === 'blocking');
    const hasMandatory = conflicts.some((c) => c.severity === 'mandatory');
    const hasAdvisory = conflicts.some((c) => c.severity === 'advisory');

    let verdict: ArbitrationVerdict = 'APPROVE';
    if (hasBlocking) {
      verdict = 'BLOCK';
    } else if (hasMandatory) {
      verdict = 'OVERRIDE';
    } else if (hasAdvisory || applicableDirectives.length > 0) {
      verdict = 'APPROVE_WITH_CONDITIONS';
    }

    const supersedesSessionContext = verdict === 'BLOCK' || verdict === 'OVERRIDE';

    // Collect every lesson triggered by conflicts (blocked/overridden) or high-confidence advisory match
    const lessonById = new Map<string, LessonRecord>();
    for (const m of relevantLessons) {
      lessonById.set(m.lesson.id, m.lesson);
    }
    if (coreTestingLesson) {
      lessonById.set(coreTestingLesson.id, coreTestingLesson);
    }
    const triggeredById = new Map<string, ArbitrationTriggeredLesson>();
    for (const c of conflicts) {
      if (c.sourceType !== 'lesson') continue;
      const lessonRec = lessonById.get(c.sourceId);
      const matchEntry = relevantLessons.find((m) => m.lesson.id === c.sourceId);
      const outcome: LessonTriggerOutcome = c.severity === 'blocking' ? 'blocked' : 'overridden';
      const prev = triggeredById.get(c.sourceId);
      const resolvedSource: LessonSourceKind =
        lessonRec?.source ??
        (c.sourceId.startsWith('n1-core-')
          ? 'core'
          : c.sourceId.startsWith('glesson-')
            ? 'global'
            : 'workspace');
      if (!prev || (outcome === 'blocked' && prev.outcome !== 'blocked')) {
        triggeredById.set(c.sourceId, {
          lessonId: c.sourceId,
          title: lessonRec?.title ?? c.sourceId,
          source: resolvedSource,
          outcome,
          score: matchEntry?.score ?? 100,
          reasons: Array.from(new Set([...(matchEntry?.reasons ?? []), c.message])),
          severity: lessonRec?.severity ?? (c.severity === 'blocking' ? 'critical' : 'high')
        });
      }
    }
    for (const m of relevantLessons.slice(0, 3)) {
      if (m.score < 45 || triggeredById.has(m.lesson.id)) continue;
      const resolvedSource: LessonSourceKind =
        m.lesson.source ??
        (m.lesson.id.startsWith('n1-core-')
          ? 'core'
          : m.lesson.id.startsWith('glesson-')
            ? 'global'
            : 'workspace');
      triggeredById.set(m.lesson.id, {
        lessonId: m.lesson.id,
        title: m.lesson.title,
        source: resolvedSource,
        outcome: 'advised',
        score: m.score,
        reasons: m.reasons,
        severity: m.lesson.severity
      });
    }
    const triggeredLessons = Array.from(triggeredById.values());

    const authoritativeSummary = this.formatVerdictSummary(
      verdict,
      conflicts,
      relevantLessons.slice(0, 5),
      applicableDirectives,
      triggeredLessons
    );

    let recordedEvent: StreamEvent | undefined;
    if (options.recordAuditEvent) {
      recordedEvent = this.store.append({
        type: 'arbitration.decided',
        actor: { kind: 'numberone', id: 'numberone', name: 'Number One' },
        harness: proposal.harness ?? 'cli',
        sessionId: proposal.sessionId,
        summary: `[${verdict}] Arbitrated "${proposal.action}" (${conflicts.length} conflict(s))`,
        affectedPaths: targetPaths,
        tags: Array.from(new Set(['arbitration', verdict.toLowerCase(), ...(proposal.tags ?? [])])),
        payload: {
          proposal,
          verdict,
          supersedesSessionContext,
          conflicts,
          matchedLessonIds: relevantLessons.slice(0, 5).map((m) => m.lesson.id),
          triggeredLessonIds: triggeredLessons.map((t) => t.lessonId),
          appliedDirectiveIds: applicableDirectives.map((d) => d.id)
        }
      });
    }

    const shouldReportLessons =
      options.reportLessonTriggers !== false &&
      (options.recordAuditEvent === true || options.reportLessonTriggers === true);
    if (shouldReportLessons && triggeredLessons.length > 0 && this.store.isInitialized()) {
      for (const trig of triggeredLessons) {
        const lessonRec = lessonById.get(trig.lessonId);
        const appliedEv = this.store.append({
          type: 'lesson.applied',
          actor: { kind: 'numberone', id: 'numberone', name: 'Number One' },
          harness: proposal.harness ?? 'cli',
          sessionId: proposal.sessionId,
          causationId: recordedEvent?.id,
          correlationId: trig.lessonId,
          summary: redactSecrets(
            `Lesson triggered [arbitrate/${trig.outcome}]: ${trig.title} — "${proposal.action}"`
          ).slice(0, 260),
          affectedPaths: targetPaths.length > 0 ? targetPaths : (lessonRec?.affectedPaths ?? []),
          tags: Array.from(
            new Set([
              'lesson',
              'lesson-applied',
              'surface:arbitrate',
              `outcome:${trig.outcome}`,
              `source:${trig.source}`,
              ...(proposal.tags ?? [])
            ])
          ),
          payload: {
            usageId: `luse_${generateUlid()}`,
            lessonId: trig.lessonId,
            lessonTitle: trig.title,
            lessonSource: trig.source,
            surface: 'arbitrate',
            outcome: trig.outcome,
            score: trig.score,
            matchReasons: trig.reasons.slice(0, 12),
            context: redactSecrets(
              `Arbitrated "${proposal.action}" -> ${verdict} (${proposal.intent})`
            ).slice(0, 600),
            preventionRule: lessonRec?.preventionRule ?? trig.title,
            resolution: lessonRec?.resolution ?? '',
            severity: trig.severity,
            verified: lessonRec?.verified ?? false,
            ...(recordedEvent ? { triggerEventId: recordedEvent.id, triggerEventType: recordedEvent.type } : {})
          }
        });
        trig.usageEventId = appliedEv.id;
      }
    }

    return {
      verdict,
      supersedesSessionContext,
      precedenceOrder: AuthorityEngine.PRECEDENCE,
      conflicts,
      relevantLessons,
      triggeredLessons,
      applicableDirectives,
      applicableDecisions,
      authoritativeSummary,
      recordedEvent
    };
  }

  private formatVerdictSummary(
    verdict: ArbitrationVerdict,
    conflicts: AuthorityConflict[],
    lessons: LessonMatch[],
    directives: DirectiveRecord[],
    triggeredLessons: ArbitrationTriggeredLesson[] = []
  ): string {
    const lines: string[] = [
      `Verdict: ${verdict}`,
      `Precedence: ${AuthorityEngine.PRECEDENCE.join(' > ')}`
    ];

    if (conflicts.length > 0) {
      lines.push('', 'Conflicts (Session Context Superseded):');
      for (const c of conflicts) {
        lines.push(`- [${c.level} | ${c.severity}] ${c.message}`);
        lines.push(`  Guidance: ${c.authoritativeGuidance} (event: ${c.eventId})`);
      }
    }

    if (triggeredLessons.length > 0) {
      lines.push('', `Triggered Lessons (${triggeredLessons.length}):`);
      for (const t of triggeredLessons) {
        lines.push(`- [${t.outcome.toUpperCase()} | ${t.severity}] ${t.title} (${t.lessonId})`);
      }
    }

    if (directives.length > 0) {
      lines.push('', 'Active Directives in Scope:');
      for (const d of directives) {
        lines.push(`- [${d.severity}] ${d.title}: ${d.directive}`);
      }
    }

    if (lessons.length > 0) {
      lines.push('', 'Relevant Lessons:');
      for (const m of lessons) {
        lines.push(
          `- ${m.lesson.title} (score ${m.score}): ${m.lesson.preventionRule} [Resolution: ${m.lesson.resolution}]`
        );
      }
    }

    return lines.join('\n');
  }

  public compileAuthoritativeBrief(
    state: WorkspaceProjection,
    focusPaths: string[] = [],
    options: BriefOptions = {}
  ): string {
    const verbose = options.verbose === true;
    const maxBytes =
      typeof options.maxBytes === 'number' && Number.isFinite(options.maxBytes) && options.maxBytes >= 512
        ? Math.floor(options.maxBytes)
        : verbose
          ? Number.POSITIVE_INFINITY
          : DEFAULT_BRIEF_MAX_BYTES;

    const maxLessons = options.maxLessons ?? (verbose ? 15 : 8);
    const maxDecisions = options.maxDecisions ?? (verbose ? 10 : 6);
    const maxIssues = options.maxIssues ?? (verbose ? 10 : 5);
    const maxCrashes = options.maxCrashes ?? (verbose ? 5 : 3);
    const maxRecentTriggers = options.maxRecentTriggers ?? (verbose ? 8 : 3);
    const includeAgents = options.includeAgents ?? verbose;

    const activeDirectives = Object.values(state.directives).filter((d) => d.active);
    const activeLessons = Object.values(state.lessons).filter((l) => !l.supersededBy);
    const openIssues = Object.values(state.issues).filter((i) => i.status !== 'resolved');
    const unresolvedCrashes = state.crashes.filter((c) => !c.resolvedByEventId);
    const activeDecisions = Object.values(state.decisions).filter((d) => d.status === 'active');
    const activeAgents = Object.values(state.agents ?? {}).filter(
      (a) => a.status === 'starting' || a.status === 'running' || a.status === 'idle'
    );
    const activeTaskStreams = Object.values(state.taskStreams ?? {}).filter(
      (t) => t.status === 'queued' || t.status === 'running' || t.status === 'blocked'
    );

    const cfg = this.store.isInitialized() ? this.store.readConfig() : null;
    const tenant = state.tenant ?? cfg?.tenant ?? null;
    const stream = state.stream ?? cfg?.stream ?? null;
    const categories = state.categories.length > 0 ? state.categories : (cfg?.categories ?? []);

    const fmt = (text: string, limit: number): string => (verbose ? text : clipCompactText(text, limit));

    const headerLines: string[] = [
      `# Number One — System of Record Brief`,
      '',
      `Precedence: SoR Invariants & Directives supersede local session context on conflict.`,
      '',
      `- Workspace: \`${state.workspaceRoot}\``,
      ...(tenant
        ? [
            `- Tenant: \`${tenant.slug}\` (${tenant.name}, owner: \`${tenant.ownerId}\`)`,
            `- Categories (Bridge Groups): ${categories.map((c) => `\`${c.slug}\`${stream?.primaryCategory === c.slug ? ' (primary)' : ''}`).join(', ') || 'none'}`
          ]
        : []),
      `- Stream Position: seq #${state.lastSeq} (\`${state.lastEventHash.slice(0, 12)}\`) | Branch: \`${state.currentBranch ?? 'unknown'}\` @ \`${state.lastCommitSha?.slice(0, 8) ?? 'none'}\``,
      `- Totals: ${activeDirectives.length} directives, ${activeLessons.length} lessons, ${activeDecisions.length} decisions, ${unresolvedCrashes.length} failures, ${openIssues.length} open issues, ${activeAgents.length} active agents`,
      ...(verbose
        ? [
            `- Files Tracked: ${Object.values(state.files).filter((f) => f.status === 'exists').length}`,
            `- Harnesses Observed: ${state.harnessesSeen.join(', ') || 'none'}`,
            `- Officer KPIs: Engineering=${state.officers.engineering.currentKpiScore ?? 'unmeasured'} | Security=${state.officers.security.currentKpiScore ?? 'unmeasured'} | Bridge=${state.officers.bridge.currentKpiScore ?? 'unmeasured'}`
          ]
        : []),
      ''
    ];

    const sections: string[][] = [];

    const installedVersion = getInstalledNumberOneVersion();
    if (
      state.latestRelease &&
      isNewerVersion(state.latestRelease.version, installedVersion, {
        includePrereleases: state.latestRelease.isPrerelease
      })
    ) {
      const upd: string[] = [
        `## Number One Update Available`,
        `- **Release \`v${state.latestRelease.version}\`** (installed: \`v${installedVersion}\`, channel: \`${state.latestRelease.npmTag}\`)`,
        `  - Upgrade: \`${state.latestRelease.installCommand}\``
      ];
      if (state.latestRelease.releaseUrl) {
        upd.push(`  - Release Notes: ${state.latestRelease.releaseUrl}`);
      }
      upd.push('');
      sections.push(upd);
    }

    if (activeDirectives.length > 0) {
      const dirLines: string[] = [`## Active Directives (${activeDirectives.length})`];
      for (const d of activeDirectives) {
        dirLines.push(`- **[${d.severity} | ${d.issuedBy}] ${fmt(d.title, 120)}**: ${fmt(d.directive, 240)}`);
        if (d.forbiddenPatterns.length > 0) {
          const pats = verbose ? d.forbiddenPatterns : d.forbiddenPatterns.slice(0, 5);
          dirLines.push(`  - Forbidden: \`${pats.join('`, `')}\``);
        }
      }
      dirLines.push('');
      sections.push(dirLines);
    }

    const usageCounts = state.lessonUsageCounts ?? {};
    const coreInvariants = getInstitutionalLessons();
    if (coreInvariants.length > 0) {
      const invLines: string[] = [`## Core Number One Invariants (${coreInvariants.length})`];
      for (const inv of coreInvariants) {
        const count =
          Object.prototype.hasOwnProperty.call(usageCounts, inv.id) &&
          typeof usageCounts[inv.id] === 'number'
            ? usageCounts[inv.id]!
            : 0;
        const triggeredNote = count > 0 ? ` *(triggered ${count}x)*` : '';
        invLines.push(`- **[L1 | ${inv.severity.toUpperCase()}] ${inv.title}** (\`${inv.id}\`)${triggeredNote}`);
        invLines.push(`  - Prevention Rule: ${fmt(inv.preventionRule, 200)}`);
      }
      invLines.push('');
      sections.push(invLines);
    }

    const coreTitleKeys = new Set(coreInvariants.map((c) => normalizeLessonKey(c.title)));
    const relevantLessons =
      focusPaths.length > 0
        ? this.lessonEngine
            .findRelevantLessons(state, { targetPaths: focusPaths })
            .map((m) => m.lesson)
            .filter((l) => !coreTitleKeys.has(normalizeLessonKey(l.title)))
            .slice(0, maxLessons)
        : activeLessons.slice(-maxLessons);

    if (relevantLessons.length > 0) {
      const lessonLines: string[] = [`## Lessons Learned (${relevantLessons.length}/${activeLessons.length})`];
      for (const l of relevantLessons) {
        const usedNote = l.appliedCount > 0 ? `, triggered ${l.appliedCount}x` : '';
        lessonLines.push(
          `- **${fmt(l.title, 130)}** (\`${l.id}\`) [${l.severity}${l.verified ? ', verified' : ''}${usedNote}]`
        );
        lessonLines.push(`  - Prevention Rule: ${fmt(l.preventionRule, 200)}`);
        if (l.failedApproaches.length > 0) {
          const failed = verbose
            ? l.failedApproaches.join('; ')
            : clipCompactText(l.failedApproaches.slice(0, 2).join('; '), 160);
          lessonLines.push(`  - Failed Approaches: ${failed}`);
        }
      }
      lessonLines.push('');
      sections.push(lessonLines);
    }

    if (unresolvedCrashes.length > 0) {
      const crashLines: string[] = [`## Unresolved Failures (${unresolvedCrashes.length})`];
      for (const c of unresolvedCrashes.slice(-maxCrashes)) {
        crashLines.push(
          `- [seq #${c.seq}] \`${fmt(c.command, 100)}\` (exit ${c.exitCode ?? 'null'}): ${fmt(c.errorSignature, 140)}`
        );
      }
      crashLines.push('');
      sections.push(crashLines);
    }

    if (activeDecisions.length > 0) {
      const decLines: string[] = [`## Active Decisions (${activeDecisions.length})`];
      for (const dec of activeDecisions.slice(-maxDecisions)) {
        if (verbose) {
          decLines.push(`- **${dec.title}**: ${dec.decision} *(Rationale: ${dec.rationale})*`);
        } else {
          decLines.push(`- **${fmt(dec.title, 100)}**: ${fmt(dec.decision, 160)}`);
        }
      }
      decLines.push('');
      sections.push(decLines);
    }

    const recentUsages = Array.isArray(state.lessonUsages) ? state.lessonUsages.slice(-maxRecentTriggers) : [];
    if (recentUsages.length > 0) {
      const trigLines: string[] = [`## Recent Lesson Triggers (${state.lessonUsages.length})`];
      for (const u of [...recentUsages].reverse()) {
        trigLines.push(
          `- [#${u.seq}] **${fmt(u.lessonTitle, 90)}** (\`${u.lessonId}\`) [${u.surface} | ${u.outcome}]: ${fmt(u.context, verbose ? 180 : 120)}`
        );
      }
      trigLines.push('');
      sections.push(trigLines);
    }

    if (openIssues.length > 0) {
      const issueLines: string[] = [`## Open Issues (${openIssues.length})`];
      for (const issue of openIssues.slice(-maxIssues)) {
        issueLines.push(`- **[${issue.priority} | ${issue.kind}] ${fmt(issue.title, 120)}** (${issue.status})`);
      }
      issueLines.push('');
      sections.push(issueLines);
    }

    if (includeAgents && (activeAgents.length > 0 || activeTaskStreams.length > 0)) {
      const agentLines: string[] = [
        `## Active Agents & Task Streams (${activeAgents.length} agent(s), ${activeTaskStreams.length} task stream(s))`
      ];
      for (const a of activeAgents.slice(-10)) {
        const parentNote = a.parentAgentId ? `, parent: \`${a.parentAgentId}\`` : '';
        const taskNote = a.taskStreamId ? `, task: \`${a.taskStreamId}\`` : '';
        agentLines.push(
          `- **Agent \`${a.id}\`** (${a.name}, role: \`${a.role}\`, kind: \`${a.kind}\`, harness: \`${a.harness}\`, status: \`${a.status}\`${parentNote}${taskNote})`
        );
      }
      for (const t of activeTaskStreams.slice(-10)) {
        const pct = t.progressPct !== undefined ? `, ${t.progressPct}%` : '';
        const parentNote = t.parentTaskStreamId ? `, parent: \`${t.parentTaskStreamId}\`` : '';
        agentLines.push(
          `- **Task Stream \`${t.id}\`** [${t.kind} | ${t.status}${pct}]: ${t.title} *(agent: \`${t.agentId}\`${parentNote})*`
        );
      }
      agentLines.push('');
      sections.push(agentLines);
    }

    if (!Number.isFinite(maxBytes)) {
      return [...headerLines, ...sections.flat()].join('\n');
    }

    // Enforce strict UTF-8 byte budget in section priority order so brief stays inline without disk spills
    const truncationNote = `_… truncated to ${maxBytes}B budget (use \`verbose: true\` or \`consult_number_one\` for full details)._`;
    const reserveBytes = Buffer.byteLength('\n' + truncationNote, 'utf8');
    const out: string[] = [...headerLines];
    let usedBytes = Buffer.byteLength(out.join('\n'), 'utf8');
    let truncated = false;

    for (const section of sections) {
      if (section.length === 0) continue;
      const sectionHeading = section[0]!;
      const headingBytes = Buffer.byteLength('\n' + sectionHeading, 'utf8');
      if (usedBytes + headingBytes + reserveBytes > maxBytes) {
        truncated = true;
        break;
      }
      let addedHeading = false;
      for (let i = 1; i < section.length; i++) {
        const line = section[i]!;
        const lineBytes = Buffer.byteLength('\n' + line, 'utf8');
        const needed = (addedHeading ? 0 : headingBytes) + lineBytes;
        if (usedBytes + needed + reserveBytes > maxBytes) {
          truncated = true;
          break;
        }
        if (!addedHeading) {
          out.push(sectionHeading);
          usedBytes += headingBytes;
          addedHeading = true;
        }
        out.push(line);
        usedBytes += lineBytes;
      }
      if (truncated) break;
    }

    if (truncated) {
      out.push(truncationNote);
    }

    return out.join('\n');
  }
}
