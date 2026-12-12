// The Unending Cemetery — memorial feed builder.
// Runs on GitHub Actions (Node 20+, no dependencies). It reads the public UCDP
// download centre, aggregates every UCDP GED event since 1989 plus the newest
// monthly Candidate releases into country-month and conflict-month totals, and
// writes cemetery-data.json and manifest.json for the artwork to read.
// It never deletes the last good data: if a release looks broken, it keeps the old files.

import fs from 'node:fs';
import { createInflateRaw } from 'node:zlib';
import { Readable } from 'node:stream';
import { createHash } from 'node:crypto';
import { execFileSync } from 'node:child_process';

const BASE = 'https://ucdp.uu.se/downloads/';
const GAZA = 'https://data.techforpalestine.org/api/v2/casualties_daily.min.json';
const WEST_BANK = 'https://data.techforpalestine.org/api/v2/west_bank_daily.min.json';
const SCHEMA = 'unending-cemetery/4';
const PLACE_RULE = 'palestine-by-region-2';
const LOCAL = process.env.FEED_LOCAL_DIR || ''; // for testing: map URLs to files in this folder
const HEADERS = { 'user-agent': 'unending-cemetery-feed (artwork data mirror; CC BY 4.0 attribution kept)' };

function localPath(url) { return LOCAL + '/' + url.replace(/^https?:\/\//, '').replace(/[^\w.-]+/g, '_'); }
// Node's built-in fetch first; if the connection fails (for example a server that does not send
// its full certificate chain), fall back to curl, which the GitHub runner provides.
async function get(url) {
  try {
    const r = await fetch(url, { headers: HEADERS }); if (!r.ok) throw Error(url + ' → HTTP ' + r.status);
    return Buffer.from(await r.arrayBuffer());
  } catch (e) {
    if (/HTTP \d/.test(e.message)) throw e;
    console.warn('fetch failed for', url, '(' + (e.cause?.code || e.cause?.message || e.message) + '); trying curl');
    return execFileSync('curl', ['-fsSL', '--connect-timeout', '20', '--retry', '1', '--max-time', '900', '-A', HEADERS['user-agent'], url], { maxBuffer: 1 << 30 });
  }
}
async function fetchText(url) { return LOCAL ? fs.readFileSync(localPath(url), 'utf8') : (await get(url)).toString('utf8'); }
async function fetchBuffer(url) { return LOCAL ? fs.readFileSync(localPath(url)) : get(url); }

// ---------- discover releases ----------
function links(html) {
  const out = new Set();
  for (const m of html.matchAll(/href\s*=\s*["']([^"']+)["']/gi)) { try { out.add(new URL(m[1], BASE).href); } catch {} }
  return [...out].filter(u => u.startsWith(BASE));
}
function plan(hrefs) {
  let ged = null;
  for (const u of hrefs) { const m = u.match(/\/ged\/ged(\d\d)(\d)-csv\.zip$/i); if (m) { const v = +m[1] * 10 + +m[2]; if (!ged || v > ged.v) ged = { v, url: u, label: m[1] + '.' + m[2] }; } }
  const cand = new Map();
  for (const u of hrefs) {
    const m = u.match(/\/candidateged\/GEDEvent_v(\d+)_(?:01_\d+_(\d+)|0_(\d+))\.csv$/i); if (!m) continue;
    let y = +m[1]; if (y < 1000) y += 2000; const month = +(m[2] || m[3]); if (month < 1 || month > 12) continue;
    const rs = cand.get(y) || new Map(); rs.set(u, { url: u, month, cumulative: !!m[2] }); cand.set(y, rs);
  }
  const years = new Map();
  for (const [y, rs] of cand) {
    const all = [...rs.values()], cum = all.filter(r => r.cumulative).sort((a, b) => b.month - a.month)[0];
    const monthly = all.filter(r => !r.cumulative && r.month > (cum ? cum.month : 0)).sort((a, b) => a.month - b.month);
    const urls = [...(cum ? [cum.url] : []), ...monthly.map(r => r.url)];
    if (urls.length) years.set(y, urls);
  }
  return { ged, candidates: years };
}

// ---------- zip + CSV streaming ----------
function zipCsvStream(buf) {
  let e = buf.length - 22; while (e > 0 && buf.readUInt32LE(e) !== 0x06054b50) e--;
  if (e <= 0) throw Error('Not a zip file');
  let p = buf.readUInt32LE(e + 16); const n = buf.readUInt16LE(e + 10); let best = null;
  for (let i = 0; i < n; i++) {
    const method = buf.readUInt16LE(p + 10), csize = buf.readUInt32LE(p + 20), fl = buf.readUInt16LE(p + 28), xl = buf.readUInt16LE(p + 30), cl = buf.readUInt16LE(p + 32), lo = buf.readUInt32LE(p + 42);
    const name = buf.toString('utf8', p + 46, p + 46 + fl);
    if (/\.csv$/i.test(name) && (!best || csize > best.csize)) best = { name, method, csize, lo };
    p += 46 + fl + xl + cl;
  }
  if (!best) throw Error('No CSV inside zip');
  const start = best.lo + 30 + buf.readUInt16LE(best.lo + 26) + buf.readUInt16LE(best.lo + 28);
  const body = Readable.from([buf.subarray(start, start + best.csize)]);
  return best.method === 8 ? body.pipe(createInflateRaw()) : body;
}
async function eachCsvRow(stream, onRow) {
  const dec = new TextDecoder('utf-8'); let field = '', row = [], q = false, pendingQuote = false, header = null;
  const endRow = () => {
    row.push(field); field = '';
    if (!header) header = row.map(h => h.replace(/^﻿/, '').trim());
    else if (row.length === header.length) { const o = {}; for (let i = 0; i < header.length; i++) o[header[i]] = row[i]; onRow(o); }
    row = [];
  };
  const feed = s => {
    for (let i = 0; i < s.length; i++) {
      const c = s[i];
      if (pendingQuote) { pendingQuote = false; if (c === '"') { field += '"'; continue; } q = false; }
      if (q) { if (c === '"') pendingQuote = true; else field += c; continue; }
      if (c === '"') q = true; else if (c === ',') { row.push(field); field = ''; }
      else if (c === '\n') { if (field.endsWith('\r')) field = field.slice(0, -1); endRow(); }
      else field += c;
    }
  };
  for await (const chunk of stream) feed(typeof chunk === 'string' ? chunk : dec.decode(chunk, { stream: true }));
  feed(dec.decode());
  if (field || row.length) endRow();
}

// ---------- place ----------
// UCDP files events in Gaza and the West Bank under the country "Israel" because its
// country list has no Palestine. This memorial files them by where they happened,
// using UCDP's own region field. Events in Jerusalem stay as UCDP files them, because
// its regions there do not separate East from West Jerusalem.
const PALESTINE_REGIONS = { 'gaza strip': 'Gaza, Palestine', 'west bank': 'West Bank, Palestine' };
function placeOf(r) { return PALESTINE_REGIONS[(r.adm_1 || '').trim().toLowerCase()] || r.country; }

// ---------- aggregation (identical to the artwork's bundled records) ----------
function makeAggregator() {
  const cm = new Map(), conf = new Map(), seen = new Set(); let events = 0;
  function add(r, minYear, maxYear) {
    if (!r.id || seen.has(r.id)) return;
    const ds = (r.date_start || '').slice(0, 10); if (!/^\d{4}-\d\d-\d\d$/.test(ds)) return;
    const y = +ds.slice(0, 4); if (y < minYear || y > maxYear) return;
    const low = +r.low, best = +r.best, high = +r.high; if (![low, best, high].every(Number.isFinite)) return;
    seen.add(r.id); events++;
    const m = ds.slice(0, 7); let de = (r.date_end || '').slice(0, 10); if (!/^\d{4}-\d\d-\d\d$/.test(de)) de = ds;
    const country = placeOf(r);
    const k = country + '|' + m; let a = cm.get(k);
    if (!a) { a = { c: country, m, lo: 0, b: 0, h: 0, civ: 0, com: 0, unk: 0, ok: true, last: '' }; cm.set(k, a); }
    a.lo += low; a.b += best; a.h += high;
    const da = +r.deaths_a, db = +r.deaths_b, dc = +r.deaths_civilians, du = +r.deaths_unknown;
    if ([da, db, dc, du].every(Number.isFinite) && da + db + dc + du === best) { a.civ += dc; a.com += da + db; a.unk += du; } else a.ok = false;
    if (de > a.last) a.last = de;
    const t = String(r.type_of_violence), id = String(r.conflict_new_id || r.conflict_id || '').trim();
    if (!/^[123]$/.test(t) || !id || id === '0') return;
    const ck = t + ':' + id; let e = conf.get(ck);
    if (!e) { e = { t, id, name: '', last: '', rows: new Map(), cty: new Map(), sa: '', sb: '' }; conf.set(ck, e); }
    const row = e.rows.get(m) || [0, 0, 0]; row[0] += low; row[1] += best; row[2] += high; e.rows.set(m, row);
    e.cty.set(country, (e.cty.get(country) || 0) + best);
    if (m >= e.last) { e.last = m; e.name = (r.conflict_name || r.dyad_name || '').trim(); e.sa = (r.side_a || '').trim(); e.sb = (r.side_b || '').trim(); }
  }
  function result() {
    const groups = [...cm.values()].map(a => [a.c, a.m, a.lo, a.b, a.h, a.ok ? a.civ : -1, a.ok ? a.com : -1, a.ok ? a.unk : -1, a.last])
      .sort((x, y) => x[1].localeCompare(y[1]) || x[0].localeCompare(y[0]));
    const conflicts = [...conf.values()].map(e => ({ t: +e.t, id: e.id, name: e.name, sa: e.sa, sb: e.sb,
      country: [...e.cty.entries()].sort((x, y) => y[1] - x[1])[0][0], rows: [...e.rows.entries()].sort().map(([m, r]) => [m, ...r]) }))
      .sort((x, y) => x.t - y.t || x.id.localeCompare(y.id, 'en', { numeric: true }));
    return { groups, conflicts, events };
  }
  return { add, result };
}

// ---------- Gaza and West Bank daily reports ----------
// Tech for Palestine publishes the Gaza Ministry of Health daily figures (with gaps filled,
// in its ext_ fields) and West Bank figures. The feed keeps a compact copy of the full
// daily series, so the artwork can replay it and still update if that site is unreachable.
const DAY = /^\d{4}-\d\d-\d\d$/;
function series(rows, wbRows) {
  rows = rows.filter(r => r && DAY.test(r.report_date)).sort((a, b) => a.report_date.localeCompare(b.report_date));
  if (!rows.length) return null;
  const wb = new Map((wbRows || []).filter(r => r && DAY.test(r.report_date)).map(r => [r.report_date, r]));
  const start = rows[0].report_date, n = Math.round((Date.parse(rows.at(-1).report_date) - Date.parse(start)) / 864e5) + 1;
  const byDay = new Map(rows.map(r => [r.report_date, r]));
  const out = { schema: 'gaza-daily/1', start, end: rows.at(-1).report_date, killed: [], children: [], women: [], famine: [], aid_seekers: [], west_bank: [] };
  const keys = [['killed', 'ext_killed_cum', 'killed_cum'], ['children', 'ext_killed_children_cum', 'killed_children_cum'], ['women', 'ext_killed_women_cum', 'killed_women_cum'],
    ['famine', 'famine_cum'], ['aid_seekers', 'aid_seeker_killed_cum']];
  const last = {};
  for (let i = 0; i < n; i++) {
    const d = new Date(Date.parse(start) + i * 864e5).toISOString().slice(0, 10), r = byDay.get(d) || {}, w = wb.get(d) || {};
    for (const [name, ...fields] of keys) { const v = fields.map(f => r[f]).find(Number.isSafeInteger); if (v !== undefined && v >= (last[name] || 0) * 0.98) last[name] = v; out[name].push(last[name] || 0); }
    if (Number.isSafeInteger(w.killed_cum)) last.wb = w.killed_cum; out.west_bank.push(last.wb || 0);
  }
  return out;
}
async function gazaReports() {
  try {
    const rows = JSON.parse(await fetchText(GAZA)); let wb = [];
    try { wb = JSON.parse(await fetchText(WEST_BANK)); } catch (e) { console.warn('West Bank report unavailable:', e.message); }
    const s = series(rows, wb); if (!s || s.killed.at(-1) < 1000) throw Error('Gaza series looks incomplete');
    const ok = rows.filter(r => r && DAY.test(r.report_date) && Number.isSafeInteger(r.killed_cum) && r.killed_cum >= 0 && r.report_source !== 'missing');
    const r = ok.sort((a, b) => a.report_date.localeCompare(b.report_date)).at(-1);
    return { latest: r ? { report_date: r.report_date, killed_cum: r.killed_cum, report_source: r.report_source } : null, series: s };
  } catch (e) { console.warn('Gaza report unavailable:', e.message); return null; }
}

// ---------- main ----------
const readJSON = f => { try { return JSON.parse(fs.readFileSync(f, 'utf8')); } catch { return null; } };
const prevData = readJSON('cemetery-data.json'), prevMan = readJSON('manifest.json');
let data = prevData, changed = false;
try {
  let html = await fetchText(BASE), older = '';
  try { older = await fetchText(BASE + 'olddw.html'); } catch {}
  const { ged, candidates } = plan([...links(html), ...links(older)]);
  if (!ged) throw Error('No UCDP GED release link found');
  console.log('GED', ged.label, ged.url);
  const agg = makeAggregator(); let gedMaxYear = 0;
  await eachCsvRow(zipCsvStream(await fetchBuffer(ged.url)), r => { const y = +(r.date_start || '').slice(0, 4); if (y > gedMaxYear && y < 2200) gedMaxYear = y; agg.add(r, 1989, 9999); });
  const sources = [ged.url]; const candYears = [...candidates.keys()].filter(y => y > gedMaxYear).sort();
  for (const y of candYears) {
    // newest release first, so a corrected event replaces its earlier version
    for (const url of [...candidates.get(y)].reverse()) {
      console.log('Candidate', y, url);
      const text = await fetchText(url);
      await eachCsvRow(Readable.from([text]), r => agg.add(r, y, y));
      sources.push(url);
    }
  }
  const { groups, conflicts, events } = agg.result();
  const months = groups.map(g => g[1]).sort();
  const sourceLabel = 'UCDP GED ' + ged.label + ' (1989–' + gedMaxYear + ')' + (candYears.length ? ' + UCDP Candidate releases (' + candYears.join(', ') + ')' : '');
  const next = { schema: SCHEMA, place: PLACE_RULE, built: new Date().toISOString(), source: sourceLabel, coverage: { from: months[0], to: months.at(-1) }, sources, groups, conflicts };
  console.log('events', events, 'groups', groups.length, 'conflicts', conflicts.length, 'coverage', next.coverage);
  // safety checks: never replace good data with a broken or shrunken release
  if (prevData) {
    if (next.coverage.to < prevData.coverage.to) throw Error('New release ends earlier than the current feed (' + next.coverage.to + ' < ' + prevData.coverage.to + ')');
    if (groups.length < prevData.groups.length * 0.8) throw Error('New release has far fewer records than the current feed');
  }
  if (groups.length < 1000 || months[0] > '1990-01') throw Error('Release looks incomplete');
  const hash = o => createHash('sha256').update(JSON.stringify([o.groups, o.conflicts])).digest('hex');
  if (!prevData || prevData.place !== PLACE_RULE || hash(prevData) !== hash(next)) { data = next; changed = true; fs.writeFileSync('cemetery-data.json', JSON.stringify(next)); console.log('Records updated.'); }
  else console.log('No change in UCDP records.');
} catch (e) {
  console.warn('UCDP update skipped, keeping previous records:', e.message);
}
if (!data) console.warn('No UCDP records available yet; publishing the Gaza report only.');
const reports = await gazaReports();
if (reports) {
  const prevSeries = readJSON('gaza-daily.json');
  if (!prevSeries || reports.series.end >= prevSeries.end) {
    if (JSON.stringify(prevSeries) !== JSON.stringify(reports.series)) { fs.writeFileSync('gaza-daily.json', JSON.stringify(reports.series)); console.log('Gaza series updated through', reports.series.end); }
  } else console.warn('Gaza series is older than the saved copy; keeping the saved copy.');
}
const gaza = reports?.latest || prevMan?.gaza || null;
const gazaSeries = fs.existsSync('gaza-daily.json') ? 'gaza-daily.json' : undefined;
const manifest = { schema: SCHEMA, place: PLACE_RULE, version: data?.built || '', coverage: data?.coverage || null, data: data ? 'cemetery-data.json' : undefined, source: data?.source || '', gaza, gaza_series: gazaSeries, gaza_end: readJSON('gaza-daily.json')?.end, checked: new Date().toISOString().slice(0, 10) };
const old = prevMan ? JSON.stringify({ ...prevMan, checked: '' }) : '', now = JSON.stringify({ ...manifest, checked: '' });
if (changed || old !== now) { fs.writeFileSync('manifest.json', JSON.stringify(manifest, null, 1)); console.log('Manifest written.'); }
else console.log('Manifest unchanged.');
