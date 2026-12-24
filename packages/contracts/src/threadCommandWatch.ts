import * as Schema from "effect/Schema";

import { IsoDateTime, TrimmedNonEmptyString } from "./baseSchemas.ts";

/** Commands one thread may watch at once. */
export const THREAD_COMMAND_WATCH_LIMIT = 5;

/** A shell command the server runs on an interval, waking the thread's agent when its output changes. */
export const ThreadCommandWatch = Schema.Struct({
  id: TrimmedNonEmptyString,
  label: TrimmedNonEmptyString.check(Schema.isMaxLength(120)),
  command: TrimmedNonEmptyString.check(Schema.isMaxLength(4_000)),
  everyMinutes: Schema.Int.check(Schema.isBetween({ minimum: 1, maximum: 24 * 60 })),
  startedAt: IsoDateTime,
});
export type ThreadCommandWatch = typeof ThreadCommandWatch.Type;
