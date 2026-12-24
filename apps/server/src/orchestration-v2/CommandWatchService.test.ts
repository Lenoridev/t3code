import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import { assert, it } from "@effect/vitest";
import { CommandId, ProjectId, ThreadId } from "@t3tools/contracts/baseSchemas";
import { ProviderDriverKind, ProviderInstanceId } from "@t3tools/contracts/providerInstance";
import type { RuntimeMode } from "@t3tools/contracts/providerPolicy";
import type * as ProviderAdapter from "@t3tools/provider-core/server/ProviderAdapter";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";
import * as SqlClient from "effect/sql/SqlClient";
import * as TestClock from "effect/testing/TestClock";

import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as ProcessRunner from "../processRunner.ts";
import * as ProjectService from "../project/ProjectService.ts";
import * as Scheduler from "../scheduling/Scheduler.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as ProviderReplayHarness from "../../testkit/ProviderReplayHarness.ts";
import { CodexProviderCapabilities } from "./Adapters/CodexAdapterSupport.ts";
import * as CommandWatchService from "./CommandWatchService.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ProviderAdapterRegistry from "./ProviderAdapterRegistry.ts";

const modelSelection = { instanceId: ProviderInstanceId.make("codex"), model: "gpt-5.4" };
const driver = ProviderDriverKind.make("codex");
const adapter = {
  instanceId: modelSelection.instanceId,
  driver,
  getCapabilities: () => Effect.succeed(CodexProviderCapabilities),
  planSelectionTransition: () => Effect.succeed({ type: "apply_on_next_turn" }),
  openSession: () => Effect.die("sessions are not used by command watch tests"),
} as ProviderAdapter.ProviderAdapter["Service"];

const layerDatabase = SqlitePersistence.layerMemory;
const layerTest = Layer.mergeAll(
  ProviderReplayHarness.layerWithRegistry(
    { name: "command-watches" },
    ProviderAdapterRegistry.layerFromAdapters([adapter]),
    {
      databaseLayer: layerDatabase,
      runEffectWorker: false,
      settings: { providerInstances: { [modelSelection.instanceId]: { driver, enabled: true } } },
    },
  ),
  layerDatabase,
  // Every thread here has a worktree, so its project is never read.
  Layer.succeed(ProjectService.ProjectService, {} as ProjectService.ProjectService["Service"]),
  ServerSettings.layerTest(),
  NodeCrypto.layer,
).pipe(Layer.provide(NodeCrypto.layer));

/** A thread whose watched command prints `shell.output`, or fails while it is null. */
const setup = Effect.fn(function* (name: string, runtimeMode: RuntimeMode = "full-access") {
  const orchestrator = yield* Orchestrator.OrchestratorV2;
  const threadId = ThreadId.make(`command-watch-${name}`);
  yield* orchestrator.dispatch({
    type: "thread.create",
    createdBy: "user",
    creationSource: "web",
    commandId: CommandId.make(`${name}-create`),
    threadId,
    projectId: ProjectId.make("command-watch-project"),
    title: name,
    modelSelection,
    runtimeMode,
    interactionMode: "default",
    branch: null,
    worktreePath: "/workspace/watched",
  });
  const command = `gh issue view ${name}`;
  const shell: { output: string | null; readonly cwds: Array<string | undefined> } = {
    output: "open",
    cwds: [],
  };
  const context = yield* Layer.build(
    CommandWatchService.layer.pipe(
      Layer.provide(
        Layer.mergeAll(
          Layer.succeed(Scheduler.Scheduler, { register: () => Effect.void }),
          Layer.succeed(ProcessRunner.ProcessRunner, {
            run: ({ args, cwd }) =>
              Effect.sync(() => {
                // The cases share a database, so a sweep also meets the watches of earlier ones.
                if (args[0] === command) shell.cwds.push(cwd);
                return {
                  stdout: shell.output === null ? "" : `${shell.output}\n`,
                  stderr: shell.output === null ? "gh: not signed in" : "",
                  code: ChildProcessSpawner.ExitCode(shell.output === null ? 1 : 0),
                  timedOut: false,
                  stdoutTruncated: false,
                  stderrTruncated: false,
                  stdoutInvalidUtf8: false,
                  stderrInvalidUtf8: false,
                };
              }),
          }),
        ),
      ),
    ),
  );
  const service = Context.get(context, CommandWatchService.CommandWatchService);
  return {
    orchestrator,
    threadId,
    shell,
    watch: (label = "Issue 42") => service.watch({ threadId, label, command, everyMinutes: 10 }),
    unwatch: service.unwatch({ threadId }),
    checkAfter: (minutes: number) =>
      TestClock.adjust(`${minutes} minutes`).pipe(Effect.andThen(service.checkDue)),
    watches: Effect.map(
      orchestrator.getThreadRecords(threadId, []),
      ({ thread }) => thread.commandWatches ?? [],
    ),
    messages: Effect.map(
      orchestrator.getThreadRecords(threadId, ["messages"]),
      ({ messages }) => messages,
    ),
  };
});

it.layer(layerTest)("CommandWatchService", (it) => {
  it.effect("wakes the agent with a diff only when the output changes", () =>
    Effect.gen(function* () {
      const test = yield* setup("changes");
      const started = yield* test.watch();
      assert.equal(started.output, "open");
      const thread = yield* test.orchestrator.getThreadShell(test.threadId);
      assert.deepEqual(thread?.pendingBackgroundTasks, [
        {
          taskId: started.watch.id,
          kind: "monitor",
          description: "Issue 42",
          command: "gh issue view changes",
          awaited: true,
        },
      ]);

      yield* test.checkAfter(9);
      assert.deepEqual(test.shell.cwds, ["/workspace/watched"]);
      yield* test.checkAfter(1);
      assert.lengthOf(test.shell.cwds, 2);
      assert.deepEqual(yield* test.messages, []);

      test.shell.output = "open\nmaintainer: please add a test";
      yield* test.checkAfter(10);
      const [message] = yield* test.messages;
      assert.equal(message?.notification?.summary, "Issue 42: output changed");
      assert.include(message?.text ?? "", "```\n open\n+maintainer: please add a test\n```");

      // The agent has not started on that update, so a further change waits for the next one.
      test.shell.output = "closed";
      yield* test.checkAfter(10);
      assert.lengthOf(yield* test.messages, 1);
    }),
  );

  it.effect("repeating a command updates its watch instead of adding one", () =>
    Effect.gen(function* () {
      const test = yield* setup("repeat");
      const first = yield* test.watch();
      test.shell.output = "closed";
      const second = yield* test.watch("Renamed");
      assert.deepEqual(yield* test.watches, [{ ...first.watch, label: "Renamed" }]);
      assert.equal(second.output, "closed");
      // The agent just read "closed", so it is not news.
      yield* test.checkAfter(10);
      assert.deepEqual(yield* test.messages, []);
    }),
  );

  it.effect.each(["unwatch", "thread.stop", "thread.settle", "thread.archive"] as const)(
    "%s ends the watch for good",
    (end) =>
      Effect.gen(function* () {
        const test = yield* setup(end);
        yield* test.watch();
        if (end === "unwatch") yield* test.unwatch;
        else {
          yield* test.orchestrator.dispatch({
            type: end,
            commandId: CommandId.make(`${end}-end`),
            threadId: test.threadId,
          });
        }
        assert.deepEqual(yield* test.watches, []);
        test.shell.output = "closed";
        yield* test.checkAfter(10);
        assert.lengthOf(test.shell.cwds, 1);
        assert.deepEqual(yield* test.messages, []);
        const sql = yield* SqlClient.SqlClient;
        assert.deepEqual(
          yield* sql`SELECT * FROM command_watches WHERE thread_id = ${test.threadId}`,
          [],
        );
      }),
  );

  it.effect("runs nothing without Full access, also when it is taken away later", () =>
    Effect.gen(function* () {
      const refused = yield* setup("no-access", "approval-required");
      const error = yield* Effect.flip(refused.watch());
      assert.equal(error._tag, "CommandWatchRefusedError");
      assert.deepEqual(refused.shell.cwds, []);

      const test = yield* setup("lost-access");
      yield* test.watch();
      yield* test.orchestrator.dispatch({
        type: "thread.runtime-mode.set",
        commandId: CommandId.make("lost-access-mode"),
        threadId: test.threadId,
        runtimeMode: "approval-required",
      });
      yield* test.checkAfter(10);
      assert.lengthOf(test.shell.cwds, 1);
      assert.deepEqual(yield* test.watches, []);
      assert.include((yield* test.messages)[0]?.text ?? "", "no longer has Full access");
    }),
  );

  it.effect("refuses a command that fails at once, and gives up on one that keeps failing", () =>
    Effect.gen(function* () {
      const test = yield* setup("failures");
      test.shell.output = null;
      const error = yield* Effect.flip(test.watch());
      assert.include(error.message, "gh: not signed in");
      assert.deepEqual(yield* test.watches, []);

      test.shell.output = "open";
      yield* test.watch();
      test.shell.output = null;
      // Each failure backs off, up to 60 minutes.
      yield* Effect.forEach([10, 20, 40, 60, 60, 60, 60], test.checkAfter, { discard: true });
      assert.lengthOf(test.shell.cwds, 9);
      assert.deepEqual(yield* test.messages, []);
      yield* test.checkAfter(60);
      assert.deepEqual(yield* test.watches, []);
      assert.include((yield* test.messages)[0]?.text ?? "", "gh: not signed in");
    }),
  );
});
