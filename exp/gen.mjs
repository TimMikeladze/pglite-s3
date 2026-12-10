import { PGlite } from "@electric-sql/pglite";
import { vector } from "@electric-sql/pglite-pgvector";
import { rmSync } from "node:fs";
const dir = "/tmp/pgdata-real";
rmSync(dir, { recursive: true, force: true });
const pg = await PGlite.create(dir, { extensions: { vector }, postgresqlconf: ["max_wal_size=64MB", "min_wal_size=32MB", "wal_recycle=off", "wal_init_zero=off"] });
const t0 = Date.now();
await pg.exec(`
create extension vector;
create table words(w text);
insert into words select unnest(string_to_array('the of and to in is you that it he was for on are as with his they at be this have from or one had by word but not what all were we when your can said there use an each which she do how their if will up other about out many then them these so some her would make like him into time has look two more write go see number no way could people my than first water been call who oil its now find long down day did get come made may part over new sound take only little work know place year live me back give most very after thing our just name good sentence man think say great where help through much before line right too mean old any same tell boy follow came want show also around form three small set put end does another well large must big even such because turn here why ask went men read need land different home us move try kind hand picture again change off play spell air away animal house point page letter mother answer found study still learn should america world customer invoice order payment shipped pending refund account subscription renewal trial upgrade billing support ticket', ' '));
create table users(id serial primary key, email text unique, name text, plan text, created_at timestamptz, settings jsonb);
insert into users(email, name, plan, created_at, settings)
select 'user' || g || '@example' || (g % 97) || '.com', initcap((select string_agg(w, ' ') from (select w from words order by random() limit 2) x)),
 (array['free','pro','team','enterprise'])[1 + g % 4], now() - (g || ' minutes')::interval,
 jsonb_build_object('theme', (array['light','dark'])[1 + g % 2], 'notifications', g % 3 = 0, 'locale', (array['en-US','de-DE','es-ES','ja-JP'])[1 + g % 4])
from generate_series(1, 100000) g;
create table events(id bigserial primary key, user_id int, kind text, at timestamptz, props jsonb);
insert into events(user_id, kind, at, props)
select 1 + (random() * 99999)::int, (array['page_view','click','signup','purchase','invoice.paid','subscription.renewed','api.call'])[1 + (random()*6)::int],
 now() - (g || ' seconds')::interval,
 jsonb_build_object('path', '/app/' || (array['dashboard','settings','billing','reports','projects'])[1 + g % 5] || '/' || (g % 1000), 'ms', (random()*900)::int, 'ua', 'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/605.1.15', 'country', (array['US','DE','GB','JP','BR','IN'])[1 + g % 6])
from generate_series(1, 1500000) g;
create index on events(user_id, at);
create index on events(kind);
create table documents(id serial primary key, user_id int, title text, body text, updated_at timestamptz);
create index on documents(user_id);
`);
// documents: natural-ish prose from the word list (done in JS for speed)
const words = (await pg.query(`select w from words`)).rows.map((r) => r.w);
const sentence = () => { const n = 6 + Math.floor(Math.random() * 14); let s = []; for (let i = 0; i < n; i++) s.push(words[Math.floor(Math.random() * words.length)]); s[0] = s[0][0].toUpperCase() + s[0].slice(1); return s.join(" ") + "."; };
for (let b = 0; b < 40; b++) {
  const vals = [];
  for (let i = 0; i < 1000; i++) {
    let body = ""; const n = 8 + Math.floor(Math.random() * 30); for (let j = 0; j < n; j++) body += sentence() + " ";
    vals.push(`(${1 + Math.floor(Math.random() * 99999)}, '${sentence().replace(/'/g, "''")}', '${body.replace(/'/g, "''")}', now())`);
  }
  await pg.exec(`insert into documents(user_id, title, body, updated_at) values ${vals.join(",")}`);
}
await pg.exec(`create table embeddings(id serial primary key, doc_id int, emb vector(384));`);
for (let b = 0; b < 20; b++) {
  const vals = [];
  for (let i = 0; i < 1000; i++) vals.push(`(${b * 1000 + i + 1}, '[${Array.from({ length: 384 }, () => (Math.random() * 2 - 1).toFixed(6)).join(",")}]')`);
  await pg.exec(`insert into embeddings(doc_id, emb) values ${vals.join(",")}`);
}
await pg.exec(`vacuum analyze`); await pg.exec(`checkpoint`);
const sizes = (await pg.query(`select relname, pg_size_pretty(pg_total_relation_size(oid)) s from pg_class where relkind='r' and relnamespace='public'::regnamespace order by pg_total_relation_size(oid) desc`)).rows;
console.log(sizes, (await pg.query(`select pg_size_pretty(pg_database_size(current_database())) s`)).rows[0].s, `${((Date.now()-t0)/1000).toFixed(0)}s`);
await pg.close();
