import { vector } from "@electric-sql/pglite-pgvector";
import { pg_trgm } from "@electric-sql/pglite/contrib/pg_trgm";
import { uuid_ossp } from "@electric-sql/pglite/contrib/uuid_ossp";
import { citext } from "@electric-sql/pglite/contrib/citext";
import { hstore } from "@electric-sql/pglite/contrib/hstore";
import { ltree } from "@electric-sql/pglite/contrib/ltree";
import { fuzzystrmatch } from "@electric-sql/pglite/contrib/fuzzystrmatch";
import { btree_gin } from "@electric-sql/pglite/contrib/btree_gin";
import { btree_gist } from "@electric-sql/pglite/contrib/btree_gist";
import { unaccent } from "@electric-sql/pglite/contrib/unaccent";
import { tablefunc } from "@electric-sql/pglite/contrib/tablefunc";
import { intarray } from "@electric-sql/pglite/contrib/intarray";
import { cube } from "@electric-sql/pglite/contrib/cube";
import { earthdistance } from "@electric-sql/pglite/contrib/earthdistance";

/** The same default extension set as the Workers build, from PGlite's npm packages. */
export const NODE_EXTENSIONS: Record<string, any> = {
  vector, pg_trgm, uuid_ossp, citext, hstore, ltree, fuzzystrmatch, btree_gin, btree_gist, unaccent,
  tablefunc, intarray, cube, earthdistance,
};

export function pickExtensions(list?: string) {
  if (!list) return NODE_EXTENSIONS;
  const out: Record<string, any> = {};
  for (const raw of list.split(",").map((s) => s.trim()).filter(Boolean)) {
    const name = raw.replace(/-/g, "_");
    if (!NODE_EXTENSIONS[name]) throw new Error(`unknown extension "${raw}"`);
    out[name] = NODE_EXTENSIONS[name];
  }
  return out;
}
