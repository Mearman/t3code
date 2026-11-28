import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";

export default Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  // The mesh identity key the user approved for a link and the peer proved it holds.
  yield* sql`ALTER TABLE peer_environment_links ADD COLUMN mesh_identity_key TEXT`;
});
