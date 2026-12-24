import { OrchestratorMcpFailure } from "@t3tools/contracts/orchestratorMcp";
import { ThreadCommandWatch } from "@t3tools/contracts/threadCommandWatch";
import * as Schema from "effect/Schema";
import * as McpSchema from "effect/ai/McpSchema";
import * as Tool from "effect/ai/Tool";
import * as Toolkit from "effect/ai/Toolkit";

import * as CommandWatchService from "../../../orchestration-v2/CommandWatchService.ts";
import * as ThreadManagementService from "../../../orchestration-v2/ThreadManagementService.ts";
import * as McpInvocationContext from "../../McpInvocationContext.ts";

const { command, label, everyMinutes } = ThreadCommandWatch.fields;

const shared = {
  failure: Schema.Union([
    OrchestratorMcpFailure,
    CommandWatchService.CommandWatchRefusedError,
    CommandWatchService.CommandWatchCheckError,
    CommandWatchService.CommandWatchFailedError,
  ]),
  failureMode: "return" as const,
  dependencies: [
    CommandWatchService.CommandWatchService,
    McpInvocationContext.McpInvocationContext,
    ThreadManagementService.ThreadManagementService,
  ],
};

export const CommandWatchesToolkit = Toolkit.make(
  Tool.make("watch_command", {
    ...shared,
    description:
      "Wait for something outside this thread, such as an issue reply, a deploy or a job. T3 runs a read-only shell command in this thread's folder on an interval, at no token cost, and wakes you with a diff when its output changes. It runs once now and returns that output; end your turn after. Print only what should wake you, sorted, without timestamps. For pull requests, use `watch_pull_request`.",
    parameters: Schema.Struct({
      command,
      label: label.annotate({ description: "What you wait for, shown to the user." }),
      everyMinutes: Schema.optional(everyMinutes).annotate({ description: "Default 10." }),
    }),
    success: Schema.Struct({ watchId: Schema.String, output: Schema.String }),
  })
    .annotate(Tool.Title, "Watch command")
    .annotate(Tool.Destructive, false)
    .annotate(Tool.Idempotent, true)
    .annotate(McpSchema.EnabledWhen, McpInvocationContext.hiddenFromSubagentsAndOutsideClients),
  Tool.make("unwatch_command", {
    ...shared,
    description: "Stop a command watch. Omit `watchId` to stop all of this thread's.",
    parameters: Schema.Struct({ watchId: Schema.optional(Schema.String) }),
    success: Schema.Struct({
      stillWatching: Schema.Array(Schema.Struct({ watchId: Schema.String, label: Schema.String })),
    }),
  })
    .annotate(Tool.Title, "Stop watching command")
    .annotate(Tool.Destructive, false)
    .annotate(Tool.Idempotent, true)
    .annotate(McpSchema.EnabledWhen, McpInvocationContext.hiddenFromSubagentsAndOutsideClients),
);
