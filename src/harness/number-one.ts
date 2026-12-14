import path from 'node:path';
import { BridgeClient, BridgeClientOptions } from '../bridge/bridge-client.js';
import { BridgeDaemonManager } from '../bridge/daemon.js';
import { listLiveHarnessPresences } from '../bridge/presence.js';
import {
  announceNumberOneRelease,
  applyNumberOneUpdate,
  checkForNumberOneUpdates
} from '../bridge/release-monitor.js';
import {
  getInstalledNumberOneVersion,
  getInstalledPackageName,
  isNewerVersion
} from '../bridge/semver.js';
import {
  getBridgeLiveFeedPaths,
  queryBridgeEnvelopes,
  readLiveBridgeEndpoint,
  StreamBridge,
  StreamBridgeOptions,
  syncBridgeLiveFeedFiles
} from '../bridge/stream-bridge.js';
import {
  BridgeFleetFlowOptions,
  BridgeFleetFlowReport,
  pushWorkspaceToRemoteBridge,
  RemoteBridgeProjectSyncResult,
  RemoteBridgePushOptions,
  verifyMultiProjectBridgeFlow
} from '../bridge/remote-bridge-sync.js';
import {
  AnnounceReleaseInput,
  AnnounceReleaseResult,
  BridgeEnvelope,
  BridgeStatus,
  BridgeTopic,
  PropagatedReleaseInfo,
  ReleaseCheckOptions,
  ReleaseCheckResult,
  UpdateApplyOptions,
  UpdateApplyResult
} from '../bridge/types.js';
import {
  ArbitrationProposal,
  ArbitrationResult,
  AuthorityEngine,
  BriefOptions
} from '../core/authority-engine.js';
import { buildWorkspaceDocumentary, WorkspaceDocumentary } from '../core/documentary.js';
import {
  initWhitepaperConfig,
  syncLivingWhitepaper,
  verifyLivingWhitepaper,
  WhitepaperInitOptions,
  WhitepaperInitResult,
  WhitepaperSyncOptions,
  WhitepaperSyncResult,
  WhitepaperVerifyResult
} from '../core/whitepaper.js';
import {
  ContinuousLessonConsumer,
  LessonConsumerOptions,
  LessonConsumerStatus,
  LessonConsumeSyncResult,
  reportLessonUsed,
  ReportLessonUsedInput,
  ReportLessonUsedResult
} from '../core/lesson-consumer.js';
import { ConsultationQuery, LessonEngine, LessonMatch } from '../core/lesson-engine.js';
import {
  buildLessonUsageReport,
  LessonUsageReport,
  LessonUsageReportOptions
} from '../core/lesson-usage.js';
import { ReplayEngine, ReplayOptions } from '../core/replay-engine.js';
import { StreamStore } from '../core/stream-store.js';
import {
  addProfileCategory,
  buildBridgeBootstrapManifest,
  CategoryInput,
  getBridgeManifestPath,
  parseCategoryInput,
  readBridgeBootstrapManifest,
  removeProfileCategory,
  resolveWorkspaceTopology,
  sanitizeStreamTags,
  slugifyBridgeSlug,
  TenantTopologySource,
  upsertProfileTenant,
  writeBridgeBootstrapManifest
} from '../core/tenant.js';
import {
  AgentRecord,
  AppendEventInput,
  BridgeBootstrapManifest,
  CategoryDefinition,
  ConsumedLesson,
  LessonSourceKind,
  LessonTriggerSurface,
  NumberOneConfig,
  OfficerRole,
  PromptTraceRecord,
  StreamEvent,
  StreamRegistrationConfig,
  SubprocessEnrichmentPack,
  TaskStreamRecord,
  TenantDefinition,
  WorkspaceProjection
} from '../core/types.js';
import { generateUlid } from '../core/ulid.js';
import { redactSecrets } from '../utils/redactor.js';
import { KnowledgeEvolutionEngine } from '../crew/evolution-engine.js';
import { createDefaultCrewRoster, PartyModeOrchestrator } from '../crew/party-mode.js';
import {
  CrewOfficer,
  EvolutionVerdict,
  KnowledgeUpdateProposal,
  OfficerAssessment,
  PartyModeOptions,
  PartyModeSessionResult
} from '../crew/types.js';
import { PersistenceFabric } from '../persistence/fabric.js';
import {
  DistributedIntegrityReport,
  PersistenceAdapter,
  SyncPullReport,
  SyncPushReport
} from '../persistence/types.js';
import { CommandRunOptions, CommandRunResult, runWatchedCommand } from '../watchers/command-runner.js';
import { WatcherDaemonManager } from '../watchers/daemon.js';
import { FsWatcherOptions, WorkspaceFsWatcher } from '../watchers/fs-watcher.js';
import { importGitHistory, installGitHooks, isGitRepository } from '../watchers/git-hooks.js';
import {
  IngestResult,
  IngestTranscriptOptions,
  ingestTranscriptFile
} from '../watchers/transcript-ingestor.js';
import { registerKnownWorkspace } from '../core/core-lessons.js';
import {
  LessonPropagationReport,
  PropagateLessonInput,
  PropagateLessonOptions,
  propagateLessonToWorkspaces
} from './lesson-propagation.js';
import { installHarnessShims, ShimInstallResult } from './shims.js';
import {
  buildSubprocessEnrichment,
  dispatchHarnessHook,
  emitTaskStreamEvent,
  EmitTaskStreamEventOptions,
  EmitTaskStreamEventResult,
  EnrichmentBuildOptions,
  generateHarnessEnvExports,
  HarnessHookDispatchInput,
  HarnessHookDispatchResult,
  installClaudeHarnessHooks,
  materializeEnrichmentBundle,
  MaterializedEnrichmentFiles,
  registerAgentAndTaskStream,
  RegisterAgentTaskOptions,
  RegisterAgentTaskResult,
  spawnEnrichedSubprocess,
  SubprocessRunResult,
  SubprocessSpawnOptions
} from './subprocess-bridge.js';

export interface AttachOptions {
  workspaceName?: string;
  installHooks?: boolean;
  installShims?: boolean;
  backfillGitCommits?: number;
  config?: Partial<NumberOneConfig>;
  harness?: string;
  /** Tenant slug or display name (e.g. `acme-corp` or `"Acme Corp"`). */
  tenant?: string;
  /** Explicit human-readable Tenant display name. */
  tenantName?: string;
  /** Optional Tenant description. */
  tenantDescription?: string;
  /** Bridge owner principal ID (e.g. `user:raul`). */
  ownerId?: string;
  /** Categories mapping 1:1 to NumberOne Bridge Groups under the Tenant. */
  categories?: Array<string | CategoryInput>;
  /** Primary category / Bridge Group that owns this workspace stream. */
  primaryCategory?: string;
  /** Custom Bridge repository/stream slug (defaults to slugified workspaceName). */
  repoSlug?: string;
  /** Optional workspace/stream description for NumberOne Bridge. */
  repoDescription?: string;
  /** Additional tags attached to the Bridge stream registration. */
  streamTags?: string[];
  /** Optional target NumberOne Bridge control-plane URL (e.g. `http://127.0.0.1:8080`). */
  bridgeUrl?: string;
  /** Save this tenant and its categories to `~/.numberone/profile.json` for reuse across workspaces. */
  saveToProfile?: boolean;
  /** Mark this tenant as the default profile tenant (implies `saveToProfile`). */
  setAsDefaultProfileTenant?: boolean;
  /** Override user-level profile directory (defaults to `$N1_PROFILE_DIR` or `~/.numberone`). */
  profileDir?: string;
}

export interface AttachResult {
  config: NumberOneConfig;
  attachedEvent: StreamEvent;
  gitHooksInstalled: string[];
  gitCommitsBackfilled: number;
  shimsInstalled: string[];
  initialFilesIndexed: number;
  tenant: TenantDefinition;
  categories: CategoryDefinition[];
  stream: StreamRegistrationConfig;
  tenantSource: TenantTopologySource;
  bridgeManifestPath: string;
  bridgeManifest: BridgeBootstrapManifest;
  savedToProfile: boolean;
}

export interface ConfigureTenantOptions {
  tenant?: string;
  tenantName?: string;
  tenantDescription?: string;
  ownerId?: string;
  categories?: Array<string | CategoryInput>;
  assignedCategories?: string[];
  primaryCategory?: string;
  repoSlug?: string;
  repoDescription?: string;
  streamTags?: string[];
  bridgeUrl?: string;
  replaceCategories?: boolean;
  saveToProfile?: boolean;
  setAsDefaultProfileTenant?: boolean;
  profileDir?: string;
  harness?: string;
}

export interface ConfigureTenantResult {
  config: NumberOneConfig;
  tenant: TenantDefinition;
  categories: CategoryDefinition[];
  stream: StreamRegistrationConfig;
  tenantSource: TenantTopologySource;
  bridgeManifestPath: string;
  bridgeManifest: BridgeBootstrapManifest;
  event: StreamEvent;
  savedToProfile: boolean;
}

/**
 * NumberOneAgent — High-level authoritative workspace curator, event-sourced
 * System of Record (SoR), distributed persistence coordinator, and Bridge Crew commander.
 */
export class NumberOneAgent {
  public readonly workspaceRoot: string;
  public readonly store: StreamStore;
  public readonly replayEngine: ReplayEngine;
  public readonly lessonEngine: LessonEngine;
  public readonly lessonConsumer: ContinuousLessonConsumer;
  public readonly authority: AuthorityEngine;
  public readonly persistence: PersistenceFabric;
  public readonly roster: Record<OfficerRole, CrewOfficer>;
  public readonly partyMode: PartyModeOrchestrator;
  public readonly evolution: KnowledgeEvolutionEngine;
  public readonly daemon: WatcherDaemonManager;
  public readonly bridgeDaemon: BridgeDaemonManager;

  private readonly hasCustomAdapters: boolean;

  constructor(workspaceRoot: string, customAdapters?: PersistenceAdapter[]) {
    this.workspaceRoot = path.resolve(workspaceRoot);
    this.store = new StreamStore(this.workspaceRoot);
    this.replayEngine = new ReplayEngine(this.store);
    this.lessonEngine = new LessonEngine(this.store);
    this.lessonConsumer = new ContinuousLessonConsumer(this.store, this.replayEngine);
    this.authority = new AuthorityEngine(this.store, this.lessonEngine);
    this.hasCustomAdapters = Boolean(customAdapters && customAdapters.length > 0);
    this.persistence = new PersistenceFabric(this.store, customAdapters);
    this.roster = createDefaultCrewRoster();
    this.partyMode = new PartyModeOrchestrator(this.store, this.replayEngine, this.roster);
    this.evolution = new KnowledgeEvolutionEngine(this.store, this.replayEngine, this.roster);
    this.daemon = new WatcherDaemonManager(this.store);
    this.bridgeDaemon = new BridgeDaemonManager(this.store);
  }

  /**
   * Attaches Number One to a workspace: initializes `.numberone/`, configures Tenant & Categories
   * (Bridge Groups) and `.numberone/bridge/manifest.json` for zero-config NumberOne Bridge
   * consumption, records the genesis attachment event, optionally installs Git hooks & universal
   * harness shims, backfills Git commit history, and snapshots existing files.
   */
  public attach(options: AttachOptions = {}): AttachResult {
    const existingConfig = this.store.isInitialized() ? this.store.readConfig() : null;
    const resolvedWorkspaceName =
      options.workspaceName ??
      options.config?.workspaceName ??
      existingConfig?.workspaceName ??
      path.basename(this.workspaceRoot);

    const topology = resolveWorkspaceTopology({
      workspaceRoot: this.workspaceRoot,
      workspaceName: resolvedWorkspaceName,
      existingConfig,
      tenant: options.tenant ?? options.config?.tenant?.slug,
      tenantName: options.tenantName ?? options.config?.tenant?.name,
      tenantDescription: options.tenantDescription ?? options.config?.tenant?.description,
      ownerId: options.ownerId ?? options.config?.tenant?.ownerId,
      categories: options.categories ?? options.config?.categories,
      primaryCategory: options.primaryCategory ?? options.config?.stream?.primaryCategory,
      repoSlug: options.repoSlug ?? options.config?.stream?.slug,
      repoDescription: options.repoDescription ?? options.config?.stream?.description,
      streamTags: options.streamTags ?? options.config?.stream?.tags,
      bridgeUrl: options.bridgeUrl ?? options.config?.bridge?.remoteUrl,
      profileDir: options.profileDir
    });

    const mergedBridgeConfig = {
      ...(options.config?.bridge ?? {}),
      enabled: options.config?.bridge?.enabled ?? existingConfig?.bridge?.enabled ?? true,
      autoProvision: options.config?.bridge?.autoProvision ?? existingConfig?.bridge?.autoProvision ?? true,
      ...(topology.bridgeUrl ? { remoteUrl: topology.bridgeUrl } : {})
    };

    const config = this.store.init({
      ...(options.config ?? {}),
      workspaceName: resolvedWorkspaceName,
      tenant: topology.tenant,
      categories: topology.categories,
      stream: topology.stream,
      bridge: mergedBridgeConfig
    });
    if (!this.hasCustomAdapters) {
      this.persistence.loadAdaptersFromConfig(config);
    }

    const { path: bridgeManifestPath, manifest: bridgeManifest } = writeBridgeBootstrapManifest(
      this.store,
      config
    );

    let savedToProfile = false;
    if (options.saveToProfile || options.setAsDefaultProfileTenant) {
      upsertProfileTenant(
        {
          slug: topology.tenant.slug,
          name: topology.tenant.name,
          description: topology.tenant.description,
          ownerId: topology.tenant.ownerId,
          categories: topology.categories,
          defaultCategory: topology.stream.primaryCategory,
          bridgeUrl: topology.bridgeUrl,
          setAsDefault: Boolean(options.setAsDefaultProfileTenant)
        },
        { profileDir: options.profileDir }
      );
      registerKnownWorkspace(this.workspaceRoot, { profileDir: options.profileDir });
      savedToProfile = true;
    }

    const attachedTags = Array.from(
      new Set([
        'lifecycle',
        'attach',
        `tenant:${topology.tenant.slug}`,
        ...topology.stream.categories.map((c) => `category:${c}`)
      ])
    );

    const attachedEvent = this.store.append({
      type: 'workspace.attached',
      actor: { kind: 'numberone', id: 'numberone', name: 'Number One' },
      harness: options.harness ?? 'cli',
      summary: `Number One attached as authoritative System of Record for ${config.workspaceName} (tenant: ${topology.tenant.slug}, category: ${topology.stream.primaryCategory})`,
      tags: attachedTags,
      payload: {
        workspaceId: config.workspaceId,
        workspaceName: config.workspaceName,
        workspaceRoot: this.workspaceRoot,
        authoritativeMode: config.authoritativeMode,
        tenant: topology.tenant,
        categories: topology.categories,
        stream: topology.stream,
        bridgeBootstrap: bridgeManifest.bridgeBootstrap
      }
    });

    let gitHooksInstalled: string[] = [];
    let gitCommitsBackfilled = 0;
    if (isGitRepository(this.workspaceRoot)) {
      if (options.installHooks !== false) {
        gitHooksInstalled = installGitHooks(this.workspaceRoot).installed;
      }
      const backfillCount = options.backfillGitCommits ?? 25;
      if (backfillCount > 0) {
        gitCommitsBackfilled = importGitHistory(this.store, backfillCount).length;
      }
    }

    let shimsInstalled: string[] = [];
    if (options.installShims) {
      const shimRes: ShimInstallResult = installHarnessShims(this.workspaceRoot, config.workspaceName);
      shimsInstalled = shimRes.updatedFiles;
    }

    const watcher = new WorkspaceFsWatcher(this.store);
    const snapEv = watcher.recordBaselineSnapshot(attachedEvent.id, options.harness ?? 'cli');
    const initialFilesIndexed = Number(snapEv.payload.fileCount ?? 0);

    this.replayEngine.replay({ persistSnapshot: true });

    return {
      config,
      attachedEvent,
      gitHooksInstalled,
      gitCommitsBackfilled,
      shimsInstalled,
      initialFilesIndexed,
      tenant: topology.tenant,
      categories: topology.categories,
      stream: topology.stream,
      tenantSource: topology.source,
      bridgeManifestPath,
      bridgeManifest,
      savedToProfile
    };
  }

  public recordEvent(input: AppendEventInput): StreamEvent {
    return this.store.append(input);
  }

  public recordThinking(input: {
    thought: string;
    harness?: string;
    sessionId?: string;
    affectedPaths?: string[];
    tags?: string[];
  }): StreamEvent {
    return this.store.append({
      type: 'chat.thinking',
      actor: { kind: 'ai-agent', id: input.harness ?? 'session-agent' },
      harness: input.harness ?? 'cli',
      sessionId: input.sessionId,
      summary: `Thinking: ${input.thought.slice(0, 140)}`,
      affectedPaths: input.affectedPaths,
      tags: ['thinking', ...(input.tags ?? [])],
      payload: { thought: input.thought }
    });
  }

  /**
   * Records a complete prompt execution trace (input, inference/thinking, and output)
   * as an immutable, SHA-256 hash-chained `chat.turn` stream event (with secret redaction
   * and fallback blobs for large bodies) so local & remote Bridges can consume it in real time.
   */
  public recordPrompt(params: {
    input: string;
    inference?: string;
    thinking?: string;
    output: string;
    model?: string;
    latencyMs?: number;
    harness?: string;
    sessionId?: string;
    promptId?: string;
    actor?: AppendEventInput['actor'];
    affectedPaths?: string[];
    tags?: string[];
    causationId?: string;
    correlationId?: string;
    timestamp?: string;
  }): StreamEvent {
    const cleanInput = redactSecrets(String(params.input ?? '').trim());
    const cleanInference = redactSecrets(String(params.inference ?? params.thinking ?? '').trim());
    const cleanOutput = redactSecrets(String(params.output ?? '').trim());

    if (!cleanInput && !cleanInference && !cleanOutput) {
      throw new Error('recordPrompt requires at least one non-empty field (input, inference/thinking, or output).');
    }

    const MAX_INLINE_CHARS = 4000;
    const promptId = params.promptId?.trim() || `prm_${generateUlid()}`;
    const harness = params.harness?.trim() || 'cli';
    const model = params.model?.trim() || undefined;
    const latencyMs =
      typeof params.latencyMs === 'number' && Number.isFinite(params.latencyMs) && params.latencyMs >= 0
        ? Math.round(params.latencyMs)
        : undefined;

    const fallbackBlobs: NonNullable<AppendEventInput['fallbackBlobs']> = [];
    if (cleanInput.length > MAX_INLINE_CHARS) {
      fallbackBlobs.push({
        key: 'promptInput',
        content: cleanInput,
        contentType: 'text/plain; charset=utf-8'
      });
    }
    if (cleanInference.length > MAX_INLINE_CHARS) {
      fallbackBlobs.push({
        key: 'promptInference',
        content: cleanInference,
        contentType: 'text/plain; charset=utf-8'
      });
    }
    if (cleanOutput.length > MAX_INLINE_CHARS) {
      fallbackBlobs.push({
        key: 'promptOutput',
        content: cleanOutput,
        contentType: 'text/plain; charset=utf-8'
      });
    }

    const summaryBase = (cleanInput || cleanOutput || cleanInference).replace(/\s+/g, ' ');
    const summary = `Prompt [${harness}]: ${summaryBase.slice(0, 140)}`;
    const tagSet = new Set<string>(['prompt', 'chat', harness]);
    if (cleanInference) tagSet.add('thinking');
    for (const t of params.tags ?? []) {
      if (t && t.trim()) tagSet.add(t.trim());
    }

    return this.store.append({
      type: 'chat.turn',
      actor: params.actor ?? { kind: 'ai-agent', id: harness, name: model ?? harness },
      harness,
      sessionId: params.sessionId,
      causationId: params.causationId,
      correlationId: params.correlationId ?? promptId,
      timestamp: params.timestamp,
      summary,
      affectedPaths: params.affectedPaths,
      tags: Array.from(tagSet),
      payload: {
        promptId,
        role: 'prompt-exchange',
        input: cleanInput.slice(0, MAX_INLINE_CHARS),
        inference: cleanInference.slice(0, MAX_INLINE_CHARS),
        output: cleanOutput.slice(0, MAX_INLINE_CHARS),
        ...(model ? { model } : {}),
        ...(latencyMs !== undefined ? { latencyMs } : {})
      },
      fallbackBlobs
    });
  }

  public getPromptTraces(options?: {
    limit?: number;
    harness?: string;
    sessionId?: string;
  }): PromptTraceRecord[] {
    const state = this.getState();
    let traces = Array.isArray(state.promptTraces) ? state.promptTraces : [];
    if (options?.harness) {
      traces = traces.filter((t) => t.harness === options.harness);
    }
    if (options?.sessionId) {
      traces = traces.filter((t) => t.sessionId === options.sessionId);
    }
    if (options?.limit !== undefined && Number.isFinite(options.limit) && options.limit > 0) {
      return traces.slice(-Math.floor(options.limit));
    }
    return traces;
  }

  public recordFailedAttempt(input: {
    approach: string;
    reason: string;
    harness?: string;
    sessionId?: string;
    affectedPaths?: string[];
    tags?: string[];
  }): StreamEvent {
    return this.store.append({
      type: 'attempt.failed',
      actor: { kind: 'human', id: process.env.USER ?? 'operator' },
      harness: input.harness ?? 'cli',
      sessionId: input.sessionId,
      summary: `Dead-end recorded: ${input.approach.slice(0, 100)} (${input.reason.slice(0, 80)})`,
      affectedPaths: input.affectedPaths,
      tags: ['dead-end', 'failed-attempt', ...(input.tags ?? [])],
      payload: { approach: input.approach, reason: input.reason }
    });
  }

  public captureLesson(input: {
    title: string;
    problem: string;
    rootCause: string;
    resolution: string;
    preventionRule: string;
    failedApproaches?: string[];
    errorSignatures?: string[];
    affectedPaths?: string[];
    tags?: string[];
    severity?: 'low' | 'medium' | 'high' | 'critical';
    verified?: boolean;
    actor?: AppendEventInput['actor'];
    harness?: string;
    sessionId?: string;
    causationId?: string;
  }): StreamEvent {
    const lessonId = `lesson-${generateUlid()}`;
    return this.store.append({
      type: 'lesson.captured',
      actor: input.actor ?? { kind: 'numberone', id: 'numberone', name: 'Number One' },
      harness: input.harness ?? 'cli',
      sessionId: input.sessionId,
      causationId: input.causationId,
      summary: `Lesson: ${input.title}`,
      affectedPaths: input.affectedPaths,
      tags: ['lesson', ...(input.tags ?? [])],
      payload: {
        lessonId,
        title: input.title,
        problem: input.problem,
        rootCause: input.rootCause,
        resolution: input.resolution,
        preventionRule: input.preventionRule,
        failedApproaches: input.failedApproaches ?? [],
        errorSignatures: input.errorSignatures ?? [],
        severity: input.severity ?? 'medium',
        verified: input.verified ?? true
      }
    });
  }

  /**
   * Saves a lesson to the global Number One profile (`~/.numberone/global-lessons.json`)
   * and idempotently propagates it across this workspace plus all target/known workspaces,
   * refreshing live Bridge feeds (`live-lessons.json` + `feed.md`) and optional harness shims.
   */
  public propagateLesson(
    input: PropagateLessonInput,
    options: Omit<PropagateLessonOptions, 'sourceWorkspaceRoot'> = {}
  ): LessonPropagationReport {
    return propagateLessonToWorkspaces(input, {
      ...options,
      sourceWorkspaceRoot: this.workspaceRoot
    });
  }

  /**
   * Starts continuous real-time lesson consumption across workspace stream, global user profile,
   * built-in core invariants, optional peer workspaces, and local/remote Bridge sources, and
   * automatically monitors live workspace activity to report when lessons are triggered/used.
   */
  public async startLessonConsumer(
    options: LessonConsumerOptions = {}
  ): Promise<LessonConsumerStatus> {
    return this.lessonConsumer.start(options);
  }

  /**
   * Stops the active continuous lesson consumer and persists its latest status snapshot.
   */
  public stopLessonConsumer(): void {
    this.lessonConsumer.stop();
  }

  /**
   * Returns live telemetry for this agent's continuous lesson consumer (consumed counts by source,
   * evaluated event counts, recent triggers, and active watchers).
   */
  public getLessonConsumerStatus(): LessonConsumerStatus {
    return this.lessonConsumer.getStatus();
  }

  /**
   * Returns all currently consumed lessons across workspace, Bridge/peers, global profile,
   * and built-in core invariants, hydrated with live usage counts.
   */
  public getConsumedLessons(filter?: {
    source?: LessonSourceKind;
    verifiedOnly?: boolean;
    tag?: string;
    profileDir?: string;
  }): ConsumedLesson[] {
    return this.lessonConsumer.getConsumedLessons(filter);
  }

  /**
   * Performs an immediate consumption sync across all configured lesson sources.
   */
  public async consumeLessonsNow(options?: {
    profileDir?: string;
    ingestExternalLessons?: boolean;
  }): Promise<LessonConsumeSyncResult> {
    return this.lessonConsumer.consumeNow(options);
  }

  /**
   * Reports that a particular lesson was used or triggered: appends a canonical SHA-256
   * hash-chained `lesson.applied` event, updates live Bridge feeds (`live-lessons.json` +
   * `feed.md`), notifies active consumer listeners, and optionally pushes to remote Bridge.
   */
  public reportLessonUsed(input: ReportLessonUsedInput): ReportLessonUsedResult {
    const extraLessons = [
      ...(input.extraLessons ?? []),
      ...this.lessonConsumer.getExtraLessons()
    ];
    const result = reportLessonUsed(this.store, this.replayEngine, {
      ...input,
      extraLessons
    });
    this.lessonConsumer.notifyExternalTrigger(result);
    return result;
  }

  /**
   * Returns a structured analytics & audit report of consumed lessons and recorded lesson
   * triggers/usages (totals, breakdowns by surface/outcome/source, top triggered lessons,
   * recent usage history, and rendered Markdown summary).
   */
  public getLessonUsageReport(options?: LessonUsageReportOptions): LessonUsageReport {
    const state = this.getState();
    const extraLessons = [
      ...(options?.extraLessons ?? []),
      ...this.lessonConsumer.getExtraLessons()
    ];
    return buildLessonUsageReport(this.store, state, {
      ...options,
      extraLessons
    });
  }

  public recordDecision(input: {
    title: string;
    decision: string;
    rationale: string;
    alternativesRejected?: string[];
    consequences?: string[];
    affectedPaths?: string[];
    tags?: string[];
    owner?: string;
    supersedes?: string;
    harness?: string;
    sessionId?: string;
  }): StreamEvent {
    const decisionId = `adr-${generateUlid()}`;
    return this.store.append({
      type: 'decision.recorded',
      actor: { kind: 'human', id: input.owner ?? process.env.USER ?? 'architect' },
      harness: input.harness ?? 'cli',
      sessionId: input.sessionId,
      summary: `Decision: ${input.title}`,
      affectedPaths: input.affectedPaths,
      tags: ['decision', 'adr', ...(input.tags ?? [])],
      payload: {
        decisionId,
        title: input.title,
        decision: input.decision,
        rationale: input.rationale,
        alternativesRejected: input.alternativesRejected ?? [],
        consequences: input.consequences ?? [],
        owner: input.owner ?? 'numberone',
        supersedes: input.supersedes
      }
    });
  }

  public issueDirective(input: {
    title: string;
    directive: string;
    rationale: string;
    scopePaths?: string[];
    scopeTags?: string[];
    forbiddenPatterns?: string[];
    requiredPatterns?: string[];
    severity?: 'advisory' | 'mandatory' | 'blocking';
    issuedBy?: 'numberone' | OfficerRole;
    actor?: AppendEventInput['actor'];
    supersedes?: string;
    harness?: string;
    sessionId?: string;
  }): StreamEvent {
    const directiveId = `dir-${generateUlid()}`;
    return this.store.append({
      type: 'directive.issued',
      actor: input.actor ?? { kind: 'numberone', id: input.issuedBy ?? 'numberone', name: 'Number One' },
      harness: input.harness ?? 'cli',
      sessionId: input.sessionId,
      summary: `Directive [${(input.severity ?? 'mandatory').toUpperCase()}]: ${input.title}`,
      affectedPaths: input.scopePaths,
      tags: ['directive', input.severity ?? 'mandatory', ...(input.scopeTags ?? [])],
      payload: {
        directiveId,
        title: input.title,
        directive: input.directive,
        rationale: input.rationale,
        scopePaths: input.scopePaths ?? [],
        scopeTags: input.scopeTags ?? [],
        forbiddenPatterns: input.forbiddenPatterns ?? [],
        requiredPatterns: input.requiredPatterns ?? [],
        severity: input.severity ?? 'mandatory',
        issuedBy: input.issuedBy ?? 'numberone',
        supersedes: input.supersedes
      }
    });
  }

  public openIssue(input: {
    title: string;
    description: string;
    kind?: 'bug' | 'crash' | 'story' | 'epic' | 'task' | 'debt' | 'security' | 'infra' | 'release';
    priority?: 'low' | 'medium' | 'high' | 'critical';
    ownerOfficer?: OfficerRole;
    affectedPaths?: string[];
    tags?: string[];
    harness?: string;
    sessionId?: string;
  }): StreamEvent {
    const issueId = `iss-${generateUlid()}`;
    return this.store.append({
      type: 'issue.opened',
      actor: { kind: 'human', id: process.env.USER ?? 'operator' },
      harness: input.harness ?? 'cli',
      sessionId: input.sessionId,
      correlationId: issueId,
      summary: `Issue [${input.kind ?? 'task'}]: ${input.title}`,
      affectedPaths: input.affectedPaths,
      tags: ['issue', input.kind ?? 'task', ...(input.tags ?? [])],
      payload: {
        issueId,
        title: input.title,
        description: input.description,
        kind: input.kind ?? 'task',
        priority: input.priority ?? 'medium',
        ownerOfficer: input.ownerOfficer
      }
    });
  }

  public resolveIssue(issueId: string, resolution: string, harness = 'cli'): StreamEvent {
    return this.store.append({
      type: 'issue.resolved',
      actor: { kind: 'human', id: process.env.USER ?? 'operator' },
      harness,
      correlationId: issueId,
      summary: `Resolved issue ${issueId}: ${resolution}`,
      tags: ['issue', 'resolved'],
      payload: { issueId, resolution }
    });
  }

  public replay(options?: ReplayOptions): WorkspaceProjection {
    return this.replayEngine.replay(options);
  }

  public getState(): WorkspaceProjection {
    return this.replayEngine.getCurrentState();
  }

  public consult(
    query: ConsultationQuery,
    options?: {
      reportTriggers?: boolean;
      minScore?: number;
      maxTriggers?: number;
      surface?: LessonTriggerSurface;
      harness?: string;
      sessionId?: string;
      agentId?: string;
      taskStreamId?: string;
      profileDir?: string;
    }
  ): {
    lessons: LessonMatch[];
    failedAttempts: WorkspaceProjection['failedAttempts'];
    activeDirectives: WorkspaceProjection['directives'][string][];
    unresolvedCrashes: WorkspaceProjection['crashes'];
    reportedTriggers: ReportLessonUsedResult[];
  } {
    const state = this.getState();
    const consumed = this.lessonConsumer.getConsumedLessons({ profileDir: options?.profileDir });
    const lessons = this.lessonEngine.findRelevantLessons(state, query, consumed);
    const reportedTriggers: ReportLessonUsedResult[] = [];

    const shouldReport =
      this.store.isInitialized() &&
      (options?.reportTriggers === true ||
        (this.lessonConsumer.isRunning() && options?.reportTriggers !== false));

    if (shouldReport && lessons.length > 0) {
      const minScore = options?.minScore ?? 40;
      const maxTriggers = Math.max(1, Math.min(10, options?.maxTriggers ?? 3));
      const contextBits = [
        query.intent ? `intent="${query.intent.slice(0, 120)}"` : '',
        query.command ? `command="${query.command.slice(0, 120)}"` : '',
        query.errorText ? `error="${query.errorText.slice(0, 120)}"` : '',
        query.targetPaths && query.targetPaths.length > 0
          ? `paths=${query.targetPaths.slice(0, 4).join(',')}`
          : ''
      ].filter(Boolean);
      const consultContext =
        contextBits.length > 0
          ? `Consultation matched (${contextBits.join('; ')})`
          : 'Consultation matched institutional lesson';

      for (const match of lessons.filter((m) => m.score >= minScore).slice(0, maxTriggers)) {
        const matchedConsumed = consumed.find((c) => c.id === match.lesson.id);
        const reported = this.reportLessonUsed({
          lesson: match.lesson,
          lessonSource: matchedConsumed?.source ?? match.lesson.source ?? 'workspace',
          surface: options?.surface ?? 'consult',
          outcome: 'advised',
          score: match.score,
          matchReasons: match.reasons,
          context: consultContext,
          affectedPaths: query.targetPaths,
          tags: query.tags,
          harness: options?.harness ?? 'consult',
          sessionId: options?.sessionId,
          agentId: options?.agentId,
          taskStreamId: options?.taskStreamId,
          profileDir: options?.profileDir
        });
        reportedTriggers.push(reported);
      }
    }

    return {
      lessons,
      failedAttempts: this.lessonEngine.findRelevantFailedAttempts(state, query),
      activeDirectives: Object.values(state.directives).filter((d) => d.active),
      unresolvedCrashes: state.crashes.filter((c) => !c.resolvedByEventId),
      reportedTriggers
    };
  }

  public arbitrate(
    proposal: ArbitrationProposal,
    options?: {
      recordAuditEvent?: boolean;
      reportLessonTriggers?: boolean;
    }
  ): ArbitrationResult {
    const state = this.getState();
    const consumed = this.lessonConsumer.getConsumedLessons();
    const result = this.authority.arbitrate(state, proposal, {
      ...options,
      extraLessons: consumed
    });

    if (
      this.store.isInitialized() &&
      result.triggeredLessons.some((t) => Boolean(t.usageEventId))
    ) {
      const nextState = this.getState();
      const cfg = this.store.readConfig();
      if (cfg?.bridge?.syncLiveFeed !== false) {
        try {
          syncBridgeLiveFeedFiles(this.store, nextState);
        } catch {
          // non-fatal
        }
      }
      if (!this.lessonConsumer.isRunning()) {
        for (const t of result.triggeredLessons) {
          if (!t.usageEventId) continue;
          const ev = this.store.query({ types: ['lesson.applied'] }).find((e) => e.id === t.usageEventId);
          const usage = nextState.lessonUsages.find((u) => u.eventId === t.usageEventId);
          const lesson =
            nextState.lessons[t.lessonId] ?? consumed.find((c) => c.id === t.lessonId);
          if (ev && usage && lesson) {
            this.lessonConsumer.notifyExternalTrigger({
              event: ev,
              usage,
              lesson,
              lessonSource: usage.lessonSource,
              appliedCount: nextState.lessonUsageCounts[t.lessonId] ?? lesson.appliedCount
            });
          }
        }
      }
    }

    return result;
  }

  public getAuthoritativeBrief(focusPaths: string[] = [], options?: BriefOptions): string {
    return this.authority.compileAuthoritativeBrief(this.getState(), focusPaths, options);
  }

  public buildDocumentary(): WorkspaceDocumentary {
    return buildWorkspaceDocumentary(this.store.readAllEvents(), this.getState());
  }

  public assessOfficer(
    role: OfficerRole,
    topic?: string,
    targetPaths?: string[]
  ): OfficerAssessment {
    const state = this.getState();
    const officer = this.roster[role];
    const assessment = officer.assess(this.workspaceRoot, state, topic, targetPaths);
    this.store.append({
      type: 'officer.kpi.measured',
      actor: { kind: 'officer', id: role, name: officer.title },
      harness: 'officer-audit',
      summary: `${officer.title} measured ${assessment.mainKpiName} = ${assessment.kpiScore}/100`,
      tags: ['kpi', role],
      payload: {
        officer: role,
        kpiName: assessment.mainKpiName,
        score: assessment.kpiScore,
        breakdown: assessment.kpiBreakdown,
        findingCount: assessment.findings.length
      }
    });
    return assessment;
  }

  public async assembleCrew(options: PartyModeOptions): Promise<PartyModeSessionResult> {
    return this.partyMode.convene(options);
  }

  public proposeKnowledgeUpdate(
    proposal: KnowledgeUpdateProposal,
    options?: { allowCommandExecution?: boolean }
  ): EvolutionVerdict {
    return this.evolution.proposeUpdate(proposal, options);
  }

  public auditOfficerRegressions(
    role: OfficerRole,
    regressionThreshold = 5,
    options?: { forceRevertOnStrictnessDrop?: boolean }
  ): string[] {
    return this.evolution.auditLiveRegressions(role, regressionThreshold, options);
  }

  public revertOfficerPractice(role: OfficerRole, practiceId: string, reason: string): string {
    return this.evolution.revertPractice(role, practiceId, reason);
  }

  public async syncPush(): Promise<SyncPushReport[]> {
    return this.persistence.syncPush();
  }

  public async syncPull(): Promise<SyncPullReport[]> {
    return this.persistence.syncPull();
  }

  public async verifyIntegrity(verifyRemotes = true): Promise<DistributedIntegrityReport> {
    return this.persistence.verifyDistributedIntegrity(verifyRemotes);
  }

  public async runCommand(options: CommandRunOptions): Promise<CommandRunResult> {
    return runWatchedCommand(this.store, options);
  }

  public ingestTranscript(options: IngestTranscriptOptions): IngestResult {
    return ingestTranscriptFile(this.store, options);
  }

  public createWatcher(options?: FsWatcherOptions): WorkspaceFsWatcher {
    return new WorkspaceFsWatcher(this.store, options);
  }

  public reconcileOfflineChanges(): StreamEvent[] {
    const watcher = new WorkspaceFsWatcher(this.store);
    return watcher.reconcileOfflineChanges(this.getState());
  }

  public initWhitepaper(options: WhitepaperInitOptions = {}): WhitepaperInitResult {
    return initWhitepaperConfig(this.workspaceRoot, options);
  }

  public syncWhitepaper(
    options: WhitepaperSyncOptions & {
      recordEvent?: boolean;
      harness?: string;
      actor?: AppendEventInput['actor'];
    } = {}
  ): WhitepaperSyncResult {
    const state = this.getState();
    const events = this.store.isInitialized() ? this.store.query() : [];
    const res = syncLivingWhitepaper(this.workspaceRoot, state, events, options);

    if (this.store.isInitialized() && !options.dryRun && (res.changed || options.recordEvent === true)) {
      const affected = [res.whitepaperPath];
      if (res.ledgerManifestPath) affected.push(res.ledgerManifestPath);
      this.store.append({
        type: 'whitepaper.synced',
        actor: options.actor ?? { kind: 'numberone', id: 'numberone', name: 'Number One' },
        harness: options.harness ?? 'cli',
        summary: `Synced living whitepaper ${res.whitepaperPath} (${res.blocksEvaluated.length} block(s), ${res.sealedFileCount} sealed file(s))`,
        affectedPaths: affected,
        tags: ['whitepaper', 'ledger', 'evidence'],
        payload: {
          whitepaperPath: res.whitepaperPath,
          whitepaperSha256: res.whitepaperSha256,
          blocksEvaluated: res.blocksEvaluated,
          blocksChanged: res.blocksChanged,
          ledgerManifestPath: res.ledgerManifestPath,
          ledgerRootSha256: res.ledgerRootSha256,
          sealedFileCount: res.sealedFileCount,
          failedClaimsCount: res.failedClaims.length
        }
      });
    }

    return res;
  }

  public verifyWhitepaper(
    options: {
      configPath?: string;
      recordAuditEvent?: boolean;
      harness?: string;
      actor?: AppendEventInput['actor'];
    } = {}
  ): WhitepaperVerifyResult {
    const state = this.getState();
    const events = this.store.isInitialized() ? this.store.query() : [];
    const res = verifyLivingWhitepaper(this.workspaceRoot, state, events, {
      configPath: options.configPath
    });

    if (this.store.isInitialized() && options.recordAuditEvent === true) {
      const affected = [res.whitepaperPath];
      if (res.ledgerManifestPath) affected.push(res.ledgerManifestPath);
      this.store.append({
        type: 'whitepaper.verified',
        actor: options.actor ?? { kind: 'numberone', id: 'numberone', name: 'Number One' },
        harness: options.harness ?? 'cli',
        summary: res.valid
          ? `Verified living whitepaper ${res.whitepaperPath}: 0 drift (${res.sealedFileCount} sealed file(s))`
          : `Living whitepaper drift detected in ${res.whitepaperPath}: ${res.errors.length} error(s)`,
        affectedPaths: affected,
        tags: ['whitepaper', 'verify', res.valid ? 'pass' : 'drift'],
        payload: {
          valid: res.valid,
          whitepaperPath: res.whitepaperPath,
          whitepaperSha256: res.whitepaperSha256,
          driftedBlocks: res.driftedBlocks,
          ledgerDrift: res.ledgerDrift,
          expectedLedgerRootSha256: res.expectedLedgerRootSha256,
          actualLedgerRootSha256: res.actualLedgerRootSha256,
          tamperedFiles: res.tamperedFiles,
          failedClaimsCount: res.failedClaims.length
        }
      });
    }

    return res;
  }

  public createBridge(options?: StreamBridgeOptions): StreamBridge {
    return new StreamBridge(this.store, this.replayEngine, options);
  }

  public createBridgeClient(options: BridgeClientOptions): BridgeClient {
    return new BridgeClient(this.store, this.replayEngine, options);
  }

  public getBridgeStatus(): BridgeStatus {
    const initialized = this.store.isInitialized();
    const cfg = initialized ? this.store.readConfig() : null;
    const state = initialized ? this.getState() : null;
    const headSeq = initialized ? this.store.getHead().lastSeq : 0;
    const liveEndpoint = initialized ? readLiveBridgeEndpoint(this.store) : null;
    const daemonStatus = initialized ? this.bridgeDaemon.getStatus() : null;
    const connectedHarnesses = initialized ? listLiveHarnessPresences(this.store) : [];
    const currentVersion = getInstalledNumberOneVersion();
    const packageName = getInstalledPackageName();
    const tenant = state?.tenant ?? cfg?.tenant ?? null;
    const primaryCategory = state?.stream?.primaryCategory ?? cfg?.stream?.primaryCategory ?? null;
    const categories = state?.stream?.categories ?? cfg?.stream?.categories ?? [];

    const latestRelease: PropagatedReleaseInfo | null = state?.latestRelease
      ? {
          ...state.latestRelease,
          currentVersion,
          updateAvailable: isNewerVersion(state.latestRelease.version, currentVersion, {
            includePrereleases: state.latestRelease.isPrerelease
          })
        }
      : null;

    const lessonCount = state ? Object.keys(state.lessons).length : 0;
    const lessonUsageCount = state && Array.isArray(state.lessonUsages) ? state.lessonUsages.length : 0;
    const releaseCount = state ? Object.keys(state.releases ?? {}).length : 0;
    const directiveCount = state ? Object.keys(state.directives).length : 0;
    const promptCount = state && Array.isArray(state.promptTraces) ? state.promptTraces.length : 0;
    const allAgents = state ? Object.values(state.agents ?? {}) : [];
    const allTasks = state ? Object.values(state.taskStreams ?? {}) : [];
    const activeAgentsCount = allAgents.filter(
      (a) => a.status === 'starting' || a.status === 'running' || a.status === 'idle'
    ).length;
    const activeTaskStreamsCount = allTasks.filter(
      (t) => t.status === 'queued' || t.status === 'running' || t.status === 'blocked'
    ).length;

    return {
      running: Boolean(liveEndpoint || daemonStatus?.running),
      bridgeId: liveEndpoint?.bridgeId ?? null,
      pid: liveEndpoint?.pid ?? daemonStatus?.pid ?? null,
      startedAt: liveEndpoint?.startedAt ?? daemonStatus?.startedAt ?? null,
      workspaceRoot: this.workspaceRoot,
      currentVersion,
      packageName,
      tenant: tenant ? { slug: tenant.slug, name: tenant.name, ownerId: tenant.ownerId } : null,
      primaryCategory,
      categories,
      manifestPath: getBridgeManifestPath(this.store),
      lastPropagatedSeq: headSeq,
      streamHeadSeq: headSeq,
      totalMessagesPropagated:
        lessonCount +
        lessonUsageCount +
        releaseCount +
        directiveCount +
        promptCount +
        allAgents.length +
        allTasks.length,
      lessonsPropagated: lessonCount,
      lessonUsagesPropagated: lessonUsageCount,
      updatesPropagated: releaseCount,
      directivesPropagated: directiveCount,
      promptsPropagated: promptCount,
      agentsPropagated: allAgents.length,
      tasksPropagated: allTasks.length,
      activeAgentsCount,
      activeTaskStreamsCount,
      connectedHarnesses,
      socketPath: liveEndpoint?.socketPath ?? null,
      httpUrl: liveEndpoint?.httpUrl ?? null,
      liveFeedPaths: getBridgeLiveFeedPaths(this.store),
      latestRelease,
      releaseWatch: null
    };
  }

  /**
   * Returns the workspace's active Tenant, Categories (Bridge Groups), Stream registration,
   * and verified Bridge Auto-Provisioning Manifest.
   */
  public getTenantConfig(): {
    tenant: TenantDefinition | null;
    categories: CategoryDefinition[];
    stream: StreamRegistrationConfig | null;
    bridgeUrl: string | null;
    manifestPath: string;
    manifestValid: boolean;
    manifest: BridgeBootstrapManifest | null;
  } {
    const initialized = this.store.isInitialized();
    const cfg = initialized ? this.store.readConfig() : null;
    const state = initialized ? this.getState() : null;
    const manifestPath = getBridgeManifestPath(this.store);
    const manifest = initialized ? readBridgeBootstrapManifest(this.store) : null;
    return {
      tenant: cfg?.tenant ?? state?.tenant ?? null,
      categories: cfg?.categories ?? state?.categories ?? [],
      stream: cfg?.stream ?? state?.stream ?? null,
      bridgeUrl: cfg?.bridge?.remoteUrl ?? null,
      manifestPath,
      manifestValid: Boolean(manifest),
      manifest
    };
  }

  /**
   * Returns the verified `.numberone/bridge/manifest.json` for zero-config NumberOne Bridge
   * consumption, regenerating it deterministically from config if absent or stale.
   */
  public getBridgeManifest(options: { writeIfMissing?: boolean } = {}): BridgeBootstrapManifest {
    if (!this.store.isInitialized()) {
      throw new Error(`Workspace is not initialized at ${this.workspaceRoot}. Run \`n1 attach\` first.`);
    }
    const existing = readBridgeBootstrapManifest(this.store);
    if (existing) return existing;
    const cfg = this.store.readConfig();
    if (!cfg) {
      throw new Error(`Unable to read .numberone/config.json in ${this.workspaceRoot}.`);
    }
    if (options.writeIfMissing !== false) {
      return writeBridgeBootstrapManifest(this.store, cfg).manifest;
    }
    return buildBridgeBootstrapManifest(this.store, cfg);
  }

  /**
   * Updates the workspace's Tenant, Categories (Bridge Groups), and Stream registration,
   * atomically regenerates `.numberone/bridge/manifest.json`, and appends an immutable
   * `workspace.attached` (`topology.updated`) event into the cryptographic stream.
   */
  public configureTenant(options: ConfigureTenantOptions): ConfigureTenantResult {
    if (!this.store.isInitialized()) {
      const res = this.attach({
        tenant: options.tenant,
        tenantName: options.tenantName,
        tenantDescription: options.tenantDescription,
        ownerId: options.ownerId,
        categories: options.categories,
        primaryCategory: options.primaryCategory,
        repoSlug: options.repoSlug,
        repoDescription: options.repoDescription,
        streamTags: options.streamTags,
        bridgeUrl: options.bridgeUrl,
        saveToProfile: options.saveToProfile,
        setAsDefaultProfileTenant: options.setAsDefaultProfileTenant,
        profileDir: options.profileDir,
        harness: options.harness
      });
      return {
        config: res.config,
        tenant: res.tenant,
        categories: res.categories,
        stream: res.stream,
        tenantSource: res.tenantSource,
        bridgeManifestPath: res.bridgeManifestPath,
        bridgeManifest: res.bridgeManifest,
        event: res.attachedEvent,
        savedToProfile: res.savedToProfile
      };
    }

    const existingConfig = this.store.readConfig();
    if (!existingConfig) {
      throw new Error(`Unable to read .numberone/config.json in ${this.workspaceRoot}.`);
    }

    const baseConfigForResolve: NumberOneConfig =
      options.replaceCategories && options.categories && options.categories.length > 0
        ? {
            ...existingConfig,
            categories: [],
            stream: existingConfig.stream
              ? { ...existingConfig.stream, categories: [] }
              : undefined
          }
        : existingConfig;

    const topology = resolveWorkspaceTopology({
      workspaceRoot: this.workspaceRoot,
      workspaceName: existingConfig.workspaceName,
      existingConfig: baseConfigForResolve,
      tenant: options.tenant,
      tenantName: options.tenantName,
      tenantDescription: options.tenantDescription,
      ownerId: options.ownerId,
      categories: options.categories,
      assignedCategories: options.assignedCategories,
      primaryCategory: options.primaryCategory,
      repoSlug: options.repoSlug,
      repoDescription: options.repoDescription,
      streamTags: options.streamTags,
      bridgeUrl: options.bridgeUrl,
      profileDir: options.profileDir
    });

    const updatedConfig = this.store.init({
      tenant: topology.tenant,
      categories: topology.categories,
      stream: topology.stream,
      bridge: {
        ...(existingConfig.bridge ?? { enabled: true }),
        autoProvision: existingConfig.bridge?.autoProvision ?? true,
        ...(topology.bridgeUrl ? { remoteUrl: topology.bridgeUrl } : {})
      }
    });

    const { path: bridgeManifestPath, manifest: bridgeManifest } = writeBridgeBootstrapManifest(
      this.store,
      updatedConfig
    );

    let savedToProfile = false;
    if (options.saveToProfile || options.setAsDefaultProfileTenant) {
      upsertProfileTenant(
        {
          slug: topology.tenant.slug,
          name: topology.tenant.name,
          description: topology.tenant.description,
          ownerId: topology.tenant.ownerId,
          categories: topology.categories,
          defaultCategory: topology.stream.primaryCategory,
          bridgeUrl: topology.bridgeUrl,
          setAsDefault: Boolean(options.setAsDefaultProfileTenant)
        },
        { profileDir: options.profileDir }
      );
      savedToProfile = true;
    }

    const event = this.store.append({
      type: 'workspace.attached',
      actor: { kind: 'numberone', id: 'numberone', name: 'Number One' },
      harness: options.harness ?? 'cli',
      summary: `Updated workspace topology for ${updatedConfig.workspaceName} (tenant: ${topology.tenant.slug}, categories: ${topology.categories.map((c) => c.slug).join(', ')})`,
      tags: Array.from(
        new Set([
          'lifecycle',
          'topology',
          `tenant:${topology.tenant.slug}`,
          ...topology.stream.categories.map((c) => `category:${c}`)
        ])
      ),
      payload: {
        action: 'topology.updated',
        workspaceId: updatedConfig.workspaceId,
        workspaceName: updatedConfig.workspaceName,
        workspaceRoot: this.workspaceRoot,
        tenant: topology.tenant,
        categories: topology.categories,
        stream: topology.stream,
        bridgeBootstrap: bridgeManifest.bridgeBootstrap
      }
    });

    this.replayEngine.replay({ persistSnapshot: true });

    return {
      config: updatedConfig,
      tenant: topology.tenant,
      categories: topology.categories,
      stream: topology.stream,
      tenantSource: topology.source,
      bridgeManifestPath,
      bridgeManifest,
      event,
      savedToProfile
    };
  }

  /**
   * Adds (or updates) a Category / Bridge Group on the initialized workspace and refreshes
   * `.numberone/bridge/manifest.json` + stream history.
   */
  public addCategory(
    input: string | CategoryInput,
    options: {
      setPrimary?: boolean;
      saveToProfile?: boolean;
      profileDir?: string;
      harness?: string;
    } = {}
  ): ConfigureTenantResult {
    if (!this.store.isInitialized()) {
      throw new Error(`Workspace is not initialized at ${this.workspaceRoot}. Run \`n1 attach\` first.`);
    }
    const existing = this.store.readConfig();
    if (!existing) {
      throw new Error(`Unable to read .numberone/config.json in ${this.workspaceRoot}.`);
    }
    const ownerId = existing.tenant?.ownerId;
    const parsedCat = parseCategoryInput(input, ownerId);
    const existingAssigned = existing.stream?.categories ?? [];
    const nextAssigned = Array.from(
      new Set(
        options.setPrimary
          ? [parsedCat.slug, ...existingAssigned]
          : [...existingAssigned, parsedCat.slug]
      )
    );
    const result = this.configureTenant({
      categories: [...(existing.categories ?? []), parsedCat],
      assignedCategories: nextAssigned,
      primaryCategory: options.setPrimary ? parsedCat.slug : existing.stream?.primaryCategory,
      streamTags: sanitizeStreamTags([...(existing.stream?.tags ?? []), parsedCat.slug, ...parsedCat.tags]),
      saveToProfile: false,
      profileDir: options.profileDir,
      harness: options.harness
    });

    if (options.saveToProfile) {
      try {
        addProfileCategory(result.tenant.slug, parsedCat, {
          profileDir: options.profileDir,
          setAsDefault: options.setPrimary
        });
      } catch {
        upsertProfileTenant(
          {
            slug: result.tenant.slug,
            name: result.tenant.name,
            description: result.tenant.description,
            ownerId: result.tenant.ownerId,
            categories: result.categories,
            defaultCategory: result.stream.primaryCategory,
            bridgeUrl: result.config.bridge?.remoteUrl
          },
          { profileDir: options.profileDir }
        );
      }
      result.savedToProfile = true;
    }

    return result;
  }

  /**
   * Removes a Category / Bridge Group from the workspace (promoting another category to primary
   * if needed; refuses removing the last remaining category so Bridge topology remains valid).
   */
  public removeCategory(
    categorySlug: string,
    options: { saveToProfile?: boolean; profileDir?: string; harness?: string } = {}
  ): ConfigureTenantResult {
    if (!this.store.isInitialized()) {
      throw new Error(`Workspace is not initialized at ${this.workspaceRoot}. Run \`n1 attach\` first.`);
    }
    const existing = this.store.readConfig();
    if (!existing) {
      throw new Error(`Unable to read .numberone/config.json in ${this.workspaceRoot}.`);
    }
    const targetSlug = slugifyBridgeSlug(categorySlug, 'general');
    const currentCats = existing.categories ?? [];
    const remaining = currentCats.filter((c) => c.slug !== targetSlug);
    if (remaining.length === currentCats.length) {
      throw new Error(`Category "${targetSlug}" is not configured in this workspace.`);
    }
    if (remaining.length === 0) {
      throw new Error(
        `Cannot remove the last remaining category "${targetSlug}" from this workspace.`
      );
    }

    const nextPrimary =
      existing.stream?.primaryCategory === targetSlug
        ? remaining[0]!.slug
        : existing.stream?.primaryCategory ?? remaining[0]!.slug;
    const nextAssigned = (existing.stream?.categories ?? []).filter((s) => s !== targetSlug);
    const effectiveAssigned = Array.from(new Set([nextPrimary, ...nextAssigned]));

    const nextStreamTags = sanitizeStreamTags(
      (existing.stream?.tags ?? []).filter((t) => t !== targetSlug && t !== `category:${targetSlug}`),
      24
    );

    const updatedStream: StreamRegistrationConfig = {
      ...(existing.stream ?? {
        slug: slugifyBridgeSlug(existing.workspaceName, 'workspace'),
        name: existing.workspaceName,
        description: '',
        ownerId: existing.tenant?.ownerId ?? 'user:operator',
        defaultBranch: 'main'
      }),
      primaryCategory: nextPrimary,
      categories: effectiveAssigned,
      tags: sanitizeStreamTags([...effectiveAssigned, ...nextStreamTags], 24)
    };

    const updatedConfig = this.store.init({
      categories: remaining,
      stream: updatedStream
    });

    const { path: bridgeManifestPath, manifest: bridgeManifest } = writeBridgeBootstrapManifest(
      this.store,
      updatedConfig
    );

    let savedToProfile = false;
    if (options.saveToProfile && updatedConfig.tenant) {
      try {
        removeProfileCategory(updatedConfig.tenant.slug, targetSlug, {
          profileDir: options.profileDir
        });
        savedToProfile = true;
      } catch {
        // Profile may not contain this tenant/category; leave workspace update intact
      }
    }

    const event = this.store.append({
      type: 'workspace.attached',
      actor: { kind: 'numberone', id: 'numberone', name: 'Number One' },
      harness: options.harness ?? 'cli',
      summary: `Removed category "${targetSlug}" from ${updatedConfig.workspaceName} (primary: ${nextPrimary})`,
      tags: Array.from(
        new Set([
          'lifecycle',
          'topology',
          ...(updatedConfig.tenant ? [`tenant:${updatedConfig.tenant.slug}`] : []),
          ...effectiveAssigned.map((c) => `category:${c}`)
        ])
      ),
      payload: {
        action: 'topology.updated',
        removedCategory: targetSlug,
        workspaceId: updatedConfig.workspaceId,
        workspaceName: updatedConfig.workspaceName,
        workspaceRoot: this.workspaceRoot,
        tenant: updatedConfig.tenant,
        categories: remaining,
        stream: updatedStream,
        bridgeBootstrap: bridgeManifest.bridgeBootstrap
      }
    });

    this.replayEngine.replay({ persistSnapshot: true });

    return {
      config: updatedConfig,
      tenant: updatedConfig.tenant ?? bridgeManifest.tenant,
      categories: remaining,
      stream: updatedStream,
      tenantSource: 'workspace',
      bridgeManifestPath,
      bridgeManifest,
      event,
      savedToProfile
    };
  }

  /**
   * Sets the workspace stream's primary Category (the Bridge Group that owns this repo stream).
   */
  public setPrimaryCategory(
    categorySlug: string,
    options: { harness?: string } = {}
  ): ConfigureTenantResult {
    return this.configureTenant({
      primaryCategory: categorySlug,
      harness: options.harness
    });
  }

  public getBridgeFeed(options?: {
    sinceSeq?: number;
    topics?: BridgeTopic[];
    tags?: string[];
    pathPrefixes?: string[];
    harness?: string;
    excludeSelfHarness?: boolean;
    limit?: number;
  }): BridgeEnvelope[] {
    return queryBridgeEnvelopes(this.store, this.replayEngine, options);
  }

  public async checkForUpdates(options?: ReleaseCheckOptions): Promise<ReleaseCheckResult> {
    return checkForNumberOneUpdates(this.store, this.replayEngine, options);
  }

  public announceRelease(input: AnnounceReleaseInput): AnnounceReleaseResult {
    return announceNumberOneRelease(this.store, this.replayEngine, input);
  }

  public async applyUpdate(options?: UpdateApplyOptions): Promise<UpdateApplyResult> {
    return applyNumberOneUpdate(this.store, this.replayEngine, options);
  }

  public async pushToRemoteBridge(
    options?: RemoteBridgePushOptions
  ): Promise<RemoteBridgeProjectSyncResult> {
    return pushWorkspaceToRemoteBridge(this.workspaceRoot, options);
  }

  public async verifyRemoteBridgeFlow(
    options: BridgeFleetFlowOptions = {}
  ): Promise<BridgeFleetFlowReport> {
    const hasExplicitScope =
      (options.workspaces && options.workspaces.length > 0) ||
      (options.projectsDirs && options.projectsDirs.length > 0);
    return verifyMultiProjectBridgeFlow({
      ...options,
      workspaces: hasExplicitScope ? options.workspaces : [this.workspaceRoot]
    });
  }

  /**
   * Builds a deterministic Number One enrichment bundle (authoritative brief, directives,
   * relevant lessons, dead ends, active agents/task streams, topology, Bridge coordinates,
   * and inherited parent-child lineage) for any starting subprocess, subagent, or chat.
   */
  public getEnrichmentContext(options: EnrichmentBuildOptions = {}): SubprocessEnrichmentPack {
    return buildSubprocessEnrichment(this.store, this.replayEngine, options);
  }

  /**
   * Compiles and atomically materializes an owner-only (`0o600`) enrichment bundle under
   * `.numberone/bridge/context/` for consumption by starting subprocesses or chats.
   */
  public materializeEnrichment(options: EnrichmentBuildOptions = {}): {
    pack: SubprocessEnrichmentPack;
    materialized: MaterializedEnrichmentFiles;
  } {
    const pack = buildSubprocessEnrichment(this.store, this.replayEngine, options);
    const materialized = materializeEnrichmentBundle(this.store, pack);
    return { pack, materialized };
  }

  /**
   * Registers a starting agent, subagent, chat, or subprocess and opens its correlated
   * task stream with Number One enrichment data and live Bridge visibility.
   */
  public registerAgent(options: RegisterAgentTaskOptions = {}): RegisterAgentTaskResult {
    return registerAgentAndTaskStream(this.store, this.replayEngine, options);
  }

  /**
   * Emits a progress, output, status, or completion event into a task stream and propagates
   * seamlessly to local and (when configured) remote NumberOne Bridge.
   */
  public async emitTaskStreamEvent(
    options: EmitTaskStreamEventOptions
  ): Promise<EmitTaskStreamEventResult> {
    return emitTaskStreamEvent(this.store, this.replayEngine, options);
  }

  /**
   * Completes (or fails/cancels) an active task stream and updates its owning agent status.
   */
  public async completeTaskStream(
    taskStreamId: string,
    options: Omit<EmitTaskStreamEventOptions, 'taskStreamId' | 'summary'> & { summary?: string } = {}
  ): Promise<EmitTaskStreamEventResult> {
    const status = options.status ?? 'completed';
    const phase =
      options.phase ??
      (status === 'completed' ? 'complete' : status === 'crashed' ? 'crash' : 'fail');
    return emitTaskStreamEvent(this.store, this.replayEngine, {
      ...options,
      taskStreamId,
      phase,
      status,
      progressPct: options.progressPct ?? (status === 'completed' ? 100 : undefined),
      summary: options.summary ?? `Task stream ${taskStreamId} ${status}`
    });
  }

  /**
   * Lists tracked agents in this workspace (optionally filtered by active/status/harness/parent).
   */
  public listAgents(
    filter: {
      status?: 'active' | AgentRecord['status'];
      harness?: string;
      parentAgentId?: string;
      limit?: number;
    } = {}
  ): AgentRecord[] {
    const state = this.getState();
    let list = Object.values(state.agents ?? {}).sort((a, b) => a.lastSeq - b.lastSeq);
    if (filter.status === 'active') {
      list = list.filter((a) => a.status === 'starting' || a.status === 'running' || a.status === 'idle');
    } else if (filter.status) {
      list = list.filter((a) => a.status === filter.status);
    }
    if (filter.harness) {
      list = list.filter((a) => a.harness === filter.harness);
    }
    if (filter.parentAgentId) {
      list = list.filter((a) => a.parentAgentId === filter.parentAgentId);
    }
    if (filter.limit && filter.limit > 0) {
      return list.slice(-filter.limit);
    }
    return list;
  }

  /**
   * Lists tracked task streams in this workspace (optionally filtered by active/status/agent/parent).
   */
  public listTaskStreams(
    filter: {
      status?: 'active' | TaskStreamRecord['status'];
      agentId?: string;
      parentTaskStreamId?: string;
      harness?: string;
      limit?: number;
    } = {}
  ): TaskStreamRecord[] {
    const state = this.getState();
    let list = Object.values(state.taskStreams ?? {}).sort((a, b) => a.lastSeq - b.lastSeq);
    if (filter.status === 'active') {
      list = list.filter((t) => t.status === 'queued' || t.status === 'running' || t.status === 'blocked');
    } else if (filter.status) {
      list = list.filter((t) => t.status === filter.status);
    }
    if (filter.agentId) {
      list = list.filter((t) => t.agentId === filter.agentId);
    }
    if (filter.parentTaskStreamId) {
      list = list.filter((t) => t.parentTaskStreamId === filter.parentTaskStreamId);
    }
    if (filter.harness) {
      list = list.filter((t) => t.harness === filter.harness);
    }
    if (filter.limit && filter.limit > 0) {
      return list.slice(-filter.limit);
    }
    return list;
  }

  /**
   * Spawns any subprocess enriched with Number One data, tracked as an Agent + Task Stream
   * with live output/progress streaming, parent-child lineage, and transparent Bridge production.
   */
  public async spawnSubprocess(options: SubprocessSpawnOptions): Promise<SubprocessRunResult> {
    return spawnEnrichedSubprocess(this.store, this.replayEngine, options);
  }

  /**
   * Dispatches a harness lifecycle hook (`session-start`, `subagent-start`, `subagent-stop`,
   * `subprocess-start`, `subprocess-end`, `task-progress`, `task-completed`, etc.).
   */
  public async dispatchHook(input: HarnessHookDispatchInput): Promise<HarnessHookDispatchResult> {
    return dispatchHarnessHook(this.store, this.replayEngine, input);
  }

  /**
   * Generates shell `export` statements to transparently enrich subprocesses and optionally
   * activate Node.js `child_process` preload interception (`NODE_OPTIONS=--import=...`).
   */
  public generateEnvExports(
    options: EnrichmentBuildOptions & {
      intercept?: boolean;
      autoPushBridge?: boolean;
      bridgeUrl?: string;
    } = {}
  ) {
    return generateHarnessEnvExports(this.store, this.replayEngine, options);
  }

  /**
   * Installs Claude Code lifecycle hooks into `.claude/settings.json` for automatic chat &
   * subagent Number One enrichment and Bridge production.
   */
  public installClaudeHooks(options: { cliCommand?: string[] } = {}) {
    return installClaudeHarnessHooks(this.workspaceRoot, options);
  }
}
