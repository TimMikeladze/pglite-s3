/**
 * Result values as node-postgres + Drizzle expect them: ints, floats, bools, json and arrays
 * are parsed by PGlite's defaults; date/time, int8, numeric and bytea stay as Postgres text
 * (JSON-safe, and Drizzle's column mappers parse them).
 */
const RAW_OIDS = [
  20, // int8
  17, // bytea
  1700, // numeric
  1082, 1083, 1114, 1184, 1186, 1266, // date, time, timestamp, timestamptz, interval, timetz
  1016, 1231, 1182, 1183, 1115, 1185, 1187, 1270, 1001, // arrays of the above
];
const raw = (x: string) => x;
export const DRIVER_PARSERS: Record<number, (x: string) => any> = Object.fromEntries(
  RAW_OIDS.map((oid) => [oid, raw]),
);

/**
 * Query parameters for pgvector columns. PGlite serializes a parameter whose type it doesn't
 * know with toString(), so [1,2,3] arrives as "1,2,3" and vector_in rejects it. vector and
 * halfvec get their OIDs at CREATE EXTENSION time, so they're read per database.
 */
export type Serializers = Record<number, (x: any) => string>;
const VECTOR_TYPES_SQL = `select oid::int as oid from pg_type where typname in ('vector', 'halfvec') and typtype = 'b'`;
const isArrayLike = (v: unknown) => Array.isArray(v) || ArrayBuffer.isView(v);
const vectorText = (v: any) => (isArrayLike(v) ? `[${Array.from(v as ArrayLike<number>).join(",")}]` : String(v));

export async function vectorSerializers(pg: { query<T>(sql: string): Promise<{ rows: T[] }> }): Promise<Serializers> {
  const { rows } = await pg.query<{ oid: number }>(VECTOR_TYPES_SQL);
  return Object.fromEntries(rows.map((r) => [r.oid, vectorText]));
}

export const hasArrayParam = (params: unknown[]) => params.some(isArrayLike);

/** Statements that can create or drop the vector types. */
export const TOUCHES_EXTENSIONS = /\bextension\b/i;
