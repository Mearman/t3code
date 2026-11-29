import * as Effect from "effect/Effect";
import * as SqlClient from "effect/sql/SqlClient";

export default Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  // Where a link through the mesh channel last reached its machine, so the link keeps a route when
  // discovery is off or has not heard it lately. JSON, as the link table keeps its addresses.
  yield* sql`
    ALTER TABLE fork_peer_link_mesh_identity ADD COLUMN mesh_urls_json TEXT NOT NULL DEFAULT '[]'
  `;
});
