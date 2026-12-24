import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";

// What the server needs between checks of a command watch. The thread holds what clients show.
export default Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  yield* sql`
    CREATE TABLE command_watches (
      watch_id TEXT PRIMARY KEY,
      thread_id TEXT NOT NULL,
      output TEXT NOT NULL,
      wakes INTEGER NOT NULL DEFAULT 0,
      failures INTEGER NOT NULL DEFAULT 0,
      next_check_at INTEGER NOT NULL
    )
  `;
});
