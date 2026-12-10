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
