import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";

export default Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  // The mesh identity key the user approved for a link and its peer proved it holds. A table of
  // its own, not a column of upstream's link table, so an upstream rebuild of that table keeps it.
  yield* sql`
    CREATE TABLE IF NOT EXISTS fork_peer_link_mesh_identity (
      environment_id TEXT PRIMARY KEY NOT NULL,
      mesh_identity_key TEXT NOT NULL
    ) WITHOUT ROWID
  `;
});
