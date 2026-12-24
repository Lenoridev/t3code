import * as Effect from "effect/Effect";

import * as CommandWatchService from "../../../orchestration-v2/CommandWatchService.ts";
import * as McpInvocationContext from "../../McpInvocationContext.ts";
import * as McpToolAccess from "../../McpToolAccess.ts";
import { CommandWatchesToolkit } from "./tools.ts";

const DEFAULT_EVERY_MINUTES = 10;

const callerThreadId = Effect.flatMap(McpInvocationContext.McpInvocationContext, (scope) =>
  Effect.map(
    McpInvocationContext.requireThreadScope(scope, "This tool"),
    ({ thread }) => thread.threadId,
  ),
);

export const layer = McpToolAccess.toLayer(CommandWatchesToolkit, {
  watch_command: McpToolAccess.actsAsCaller((input) =>
    Effect.gen(function* () {
      const watches = yield* CommandWatchService.CommandWatchService;
      const { watch, output } = yield* watches.watch({
        ...input,
        everyMinutes: input.everyMinutes ?? DEFAULT_EVERY_MINUTES,
        threadId: yield* callerThreadId,
      });
      return { watchId: watch.id, output };
    }),
  ),
  unwatch_command: McpToolAccess.actsAsCaller((input) =>
    Effect.gen(function* () {
      const watches = yield* CommandWatchService.CommandWatchService;
      const left = yield* watches.unwatch({ ...input, threadId: yield* callerThreadId });
      return { stillWatching: left.map(({ id, label }) => ({ watchId: id, label })) };
    }),
  ),
});
