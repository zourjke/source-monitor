#!/usr/bin/env node
/**
 * source-monitor — drpy-node 源可用性检测 + 监控面板
 * 融合 drpy-node 全引擎 T4 接口 与 tvbox-lan 可播性分级，
 * 补服务端定时调度 / SQLite 历史 / 变化对比。零第三方依赖。
 *
 * 数据源：drpy-node 本地 index.json（在架源清单，含 ext 与 pwd，仅内存使用，永不外泄）
 * 检测通道：http://127.0.0.1:5757/api/<module>（本机回环）
 */
import http from 'node:http';
import fs from 'node:fs';
import path from 'node:path';
import crypto from 'node:crypto';
import { fileURLToPath } from 'node:url';
import { DatabaseSync } from 'node:sqlite';

const ROOT = path.dirname(fileURLToPath(import.meta.url));
const PORT = Number(process.env.PORT || 5780);
const DRPY_BASE = process.env.DRPY_BASE || 'http://127.0.0.1:5757';
const INDEX_JSON = process.env.INDEX_JSON || '/root/drpy-node/index.json';
const SPIDER_DIR = process.env.SPIDER_DIR || '/root/drpy-node/spider';
const DATA_DIR = process.env.DATA_DIR || path.join(ROOT, 'data');
const CONCURRENCY = Number(process.env.CONCURRENCY || 3);
const STEP_TIMEOUT = Number(process.env.STEP_TIMEOUT_MS || 25000);
const RETRY_TIMEOUT = Number(process.env.RETRY_TIMEOUT_MS || 45000);
const QUICK_INTERVAL_H = Number(process.env.QUICK_INTERVAL_H || 0); // 0=关闭定时快速检测，仅每日全量
const FULL_HOUR = Number(process.env.FULL_HOUR || 3);      // 每日全量检测时刻（本地时间）
const FULL_MINUTE = Number(process.env.FULL_MINUTE || 30);

fs.mkdirSync(DATA_DIR, { recursive: true });

// ---------- 访问令牌（首次生成，存 data/token.txt 600） ----------
const TOKEN_FILE = path.join(DATA_DIR, 'token.txt');
let TOKEN = process.env.MONITOR_TOKEN || '';
if (!TOKEN) {
  if (fs.existsSync(TOKEN_FILE)) TOKEN = fs.readFileSync(TOKEN_FILE, 'utf8').trim();
  else {
    TOKEN = crypto.randomBytes(12).toString('hex');
    fs.writeFileSync(TOKEN_FILE, TOKEN, { mode: 0o600 });
  }
}

// ---------- 数据库 ----------
const db = new DatabaseSync(path.join(DATA_DIR, 'monitor.db'));
db.exec(`
CREATE TABLE IF NOT EXISTS runs(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  mode TEXT NOT NULL, trigger TEXT NOT NULL,
  started_at INTEGER NOT NULL, finished_at INTEGER,
  total INTEGER DEFAULT 0, done INTEGER DEFAULT 0,
  status TEXT DEFAULT 'running', summary TEXT
);
CREATE TABLE IF NOT EXISTS results(
  run_id INTEGER NOT NULL, site_key TEXT NOT NULL,
  name TEXT, lang TEXT, verdict TEXT, score INTEGER,
  steps TEXT, cost_ms INTEGER, checked_at INTEGER,
  PRIMARY KEY(run_id, site_key)
);
CREATE TABLE IF NOT EXISTS sources(
  site_key TEXT PRIMARY KEY, name TEXT, lang TEXT, kind TEXT,
  searchable INTEGER, verdict TEXT, score INTEGER, steps TEXT,
  last_checked INTEGER, last_ok INTEGER, consec_fail INTEGER DEFAULT 0,
  prev_verdict TEXT, cost_ms INTEGER
);
CREATE INDEX IF NOT EXISTS idx_results_key ON results(site_key, run_id DESC);
CREATE TABLE IF NOT EXISTS recycle_log(
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  action TEXT NOT NULL, site_key TEXT, name TEXT, lang TEXT,
  file TEXT, from_dir TEXT, to_dir TEXT, at INTEGER NOT NULL
);
`);

// ---------- 回收站：各引擎源文件目录 <-> 回收站目录 ----------
const ENGINE_DIRS = {
  hipy: { dir: 'py', bad: 'py_bad', exts: ['.py'] },
  ds: { dir: 'js', bad: 'js_bad', exts: ['.js', '.cjs', '.jss'] },
  php: { dir: 'php', bad: 'php_bad', exts: ['.php'] },
  cat: { dir: 'catvod', bad: 'cat_bad', exts: ['.js'] },
  dr2: { dir: 'js_dr2', bad: 'js_dr2_old', exts: ['.js'] },
};
// 由源的 api/ext 推导它在 spider 下的脚本文件（与 drpy-node 生成配置的对应关系一致）
function siteFile(site) {
  const conf = ENGINE_DIRS[site.lang];
  if (!conf) return null;
  let name = null;
  if (site.lang === 'dr2') {
    const m = String(site.ext || '').match(/\/js\/([^?]+)/);
    if (m) name = decodeURIComponent(m[1]).replace(/\.js$/, '');
  } else {
    const m = new URL(site.api).pathname.match(/\/(?:api|cat)\/(.+)$/);
    if (m) name = decodeURIComponent(m[1]).replace(/\.js$/, '');
  }
  if (!name || name.includes('/') || name.includes('..')) return null;
  for (const ext of conf.exts) {
    const file = name + ext;
    if (fs.existsSync(path.join(SPIDER_DIR, conf.dir, file))) return { ...conf, file };
  }
  return { ...conf, file: name + conf.exts[0], missing: true };
}

// ---------- 源清单 ----------
function loadSites() {
  const raw = JSON.parse(fs.readFileSync(INDEX_JSON, 'utf8'));
  const seen = new Set();
  const sites = [];
  for (const s of raw.sites || []) {
    if (!s.api || !s.key) continue;
    let api;
    try { api = new URL(s.api); } catch { continue; }
    const dedupe = s.key + '|' + api.pathname + '|' + (api.searchParams.get('do') || '');
    if (seen.has(dedupe)) continue;
    seen.add(dedupe);
    // 改走本机回环，保留 path 与 query（含 pwd，仅内存）
    const base = new URL(DRPY_BASE);
    api.protocol = base.protocol; api.hostname = base.hostname; api.port = base.port;
    // catvod 源在配置里是壳端 JS 文件地址(/cat/xxx.js)，服务端检测须改走 /api/xxx?do=cat
    if (api.pathname.startsWith('/cat/') && api.pathname.endsWith('.js')) {
      const name = decodeURIComponent(api.pathname.split('/').pop().replace(/\.js$/, ''));
      const pwd = api.searchParams.get('pwd');
      api.pathname = '/api/' + encodeURIComponent(name);
      api.search = '';
      api.searchParams.set('do', 'cat');
      if (pwd) api.searchParams.set('pwd', pwd);
    }
    // lang 缺失时按 api 路径/ key 前缀推断（catvod 壳端文件、drpyS 模板源）
    let lang = s.lang || 'unknown';
    if (lang === 'unknown') {
      if (api.searchParams.get('do') === 'cat' || String(s.key).startsWith('catvod_')) lang = 'cat';
      else if (String(s.key).startsWith('drpyS_')) lang = 'ds';
      else if (String(s.key).startsWith('drpy2_')) lang = 'dr2';
    }
    const site = {
      key: s.key, name: s.name || s.key, lang,
      kind: s['类型'] || '', searchable: s.searchable ? 1 : 0,
      ext: s.ext || '', api: api.toString(),
    };
    // 已移入回收站的源：index.json 可能还没刷新，先按文件实际位置过滤，面板立即反映
    const sf = siteFile(site);
    if (sf && sf.missing && fs.existsSync(path.join(SPIDER_DIR, sf.bad, sf.file))) continue;
    sites.push(site);
  }
  return sites;
}

function spiderInventory() {
  const out = {};
  try {
    for (const d of fs.readdirSync(SPIDER_DIR)) {
      const p = path.join(SPIDER_DIR, d);
      if (!fs.statSync(p).isDirectory()) continue;
      out[d] = fs.readdirSync(p).filter(f => fs.statSync(path.join(p, f)).isFile()).length;
    }
  } catch { /* ignore */ }
  return out;
}

// ---------- 检测引擎 ----------
const SEARCH_WORD = { '漫画': '海贼王', '小说': '修仙', '短剧': '离婚', '音乐': '故事', '音频': '故事' };

function buildUrl(site, params) {
  const u = new URL(site.api);
  if (site.ext) u.searchParams.set('extend', typeof site.ext === 'string' ? site.ext : JSON.stringify(site.ext));
  for (const [k, v] of Object.entries(params || {})) u.searchParams.set(k, String(v));
  return u.toString();
}

async function fetchJson(url, timeout = STEP_TIMEOUT) {
  const t0 = Date.now();
  try {
    const r = await fetch(url, { signal: AbortSignal.timeout(timeout), headers: { 'User-Agent': 'source-monitor/1.0' } });
    const text = await r.text();
    let j = null; try { j = JSON.parse(text); } catch { /* 非 JSON */ }
    return { ok: r.ok && !!j, status: r.status, json: j, costMs: Date.now() - t0, error: r.ok ? (j ? '' : '响应非JSON') : `HTTP ${r.status}` };
  } catch (e) {
    const timeoutErr = e.name === 'TimeoutError' || e.name === 'AbortError';
    return { ok: false, status: 0, json: null, costMs: Date.now() - t0, error: timeoutErr ? `超时(${timeout}ms)` : (e.cause?.code || e.message) };
  }
}

function validItems(list) {
  if (!Array.isArray(list)) return [];
  return list.filter(it => it && it.vod_id && it.vod_id !== 'no_data' && it.vod_name !== '无数据,防无限请求');
}

async function checkPlayMedia(playJson) {
  // 播放接口已出地址时，再验媒体本身：m3u8 拉清单头，分片/直链做 Range 探活
  const url = playJson?.url;
  if (!url || typeof url !== 'string' || !/^https?:\/\//.test(url)) return { mediaOk: null, note: '无直链(需嗅探/解析)' };
  const headers = { 'User-Agent': 'Mozilla/5.0 (Linux; Android 12) AppleWebKit/537.36' };
  if (playJson.header && typeof playJson.header === 'object') Object.assign(headers, playJson.header);
  try {
    const r = await fetch(url, { signal: AbortSignal.timeout(8000), headers: { ...headers, Range: 'bytes=0-4095' }, redirect: 'follow' });
    const buf = Buffer.from(await r.arrayBuffer());
    const head = buf.toString('utf8', 0, Math.min(buf.length, 512));
    if (url.includes('.m3u8') || head.includes('#EXTM3U')) {
      return { mediaOk: head.includes('#EXTM3U'), note: head.includes('#EXTM3U') ? 'm3u8清单正常' : 'm3u8清单异常' };
    }
    return { mediaOk: r.ok || r.status === 206, note: `媒体HTTP ${r.status}` };
  } catch (e) {
    return { mediaOk: false, note: '媒体拉取失败:' + (e.cause?.code || e.message) };
  }
}

// 搜索判定：依次试 分类真实片名 / 类型词 / 通用词，任一命中即通过。
// 实测单固定词（如斗罗大陆）会误判动漫、盘搜、短剧等源搜索不可用。
function cleanTitle(t) {
  return String(t || '')
    .replace(/\[.*?\]/g, '').replace(/\(.*?\)/g, '').replace(/（.*?）/g, '').replace(/【.*?】/g, '')
    .split(/[：:·\-—]/)[0].replace(/第.+?[集季部]/g, '').trim().slice(0, 8);
}
async function checkSearch(site, cateItems, firstTimeout = STEP_TIMEOUT) {
  const candidates = [];
  const title = cleanTitle(cateItems?.[0]?.vod_name);
  if (title.length >= 2) candidates.push(title);
  candidates.push(SEARCH_WORD[site.kind] || '斗罗大陆', '海贼王', '爱');
  const words = [...new Set(candidates)].slice(0, 3);
  let last = null, totalCost = 0;
  for (let i = 0; i < words.length; i++) {
    const sea = await fetchJson(buildUrl(site, { wd: words[i] }), i === 0 ? firstTimeout : 12000);
    totalCost += sea.costMs;
    const items = validItems(sea.json?.list);
    last = { ok: sea.ok && items.length > 0, costMs: totalCost, items: items.length, wd: words[i], error: sea.ok ? (items.length ? '' : '搜索无结果') : sea.error };
    if (last.ok) return last;
  }
  // 上游搜索本身抖动（同一词一会儿 0 条一会儿有结果），全失败后再隔一会儿重试首选词
  await new Promise(r => setTimeout(r, 1500));
  const retry = await fetchJson(buildUrl(site, { wd: words[0] }), firstTimeout);
  const items = validItems(retry.json?.list);
  if (retry.ok && items.length) return { ok: true, costMs: totalCost + retry.costMs, items: items.length, wd: words[0], error: '' };
  last.error = `试了${words.length}个词(${words.join('/')})均无结果`;
  return last;
}

async function checkSource(site, mode) {
  const t0 = Date.now();
  const steps = {};
  const full = mode === 'full';

  // dr2 源是壳端引擎文件，服务端无 T4 接口，标不支持而非不可播
  if (site.lang === 'dr2') {
    steps.home = { ok: null, costMs: 0, items: 0, error: 'dr2 为壳端引擎，服务端无法检测' };
    return { verdict: 'unsupported', score: 0, steps, costMs: 0 };
  }

  // 1 首页（失败后以更长超时重试一次：慢源≠死源，播放器实际等待远超 12s）
  let home = await fetchJson(buildUrl(site));
  if (!home.ok || !(home.json?.class?.length)) {
    await new Promise(r => setTimeout(r, 800));
    const retry = await fetchJson(buildUrl(site), RETRY_TIMEOUT);
    if (retry.ok && retry.json?.class?.length) home = retry;
    else if (retry.ok && !home.ok) home = retry;
  }
  const classes = (home.json?.class || []).filter(c => c && c.type_id);
  steps.home = { ok: home.ok && classes.length > 0, costMs: home.costMs, items: classes.length, error: home.ok ? (classes.length ? '' : '无分类数据') : home.error };

  // 2 分类（用首页真实 type_id，逐个试前两个容错）
  let cateItems = [];
  if (classes.length) {
    for (const c of classes.slice(0, 2)) {
      const cate = await fetchJson(buildUrl(site, { ac: 'list', t: c.type_id, pg: 1 }));
      cateItems = validItems(cate.json?.list);
      steps.category = { ok: cate.ok && cateItems.length > 0, costMs: cate.costMs, items: cateItems.length, error: cate.ok ? (cateItems.length ? '' : '分类无数据') : cate.error };
      if (steps.category.ok) break;
    }
  } else {
    steps.category = { ok: false, costMs: 0, items: 0, error: '首页无分类,跳过' };
  }

  let detail = null;
  if (full) {
    // 3 详情（用分类真实 vod_id）
    if (cateItems.length) {
      const det = await fetchJson(buildUrl(site, { ac: 'detail', ids: cateItems[0].vod_id }));
      detail = det.json?.list?.[0] || null;
      steps.detail = {
        ok: det.ok && !!detail, costMs: det.costMs, items: det.json?.list?.length || 0,
        playable: !!(detail?.vod_play_url), error: det.ok ? (detail ? '' : '详情为空') : det.error,
      };
    } else steps.detail = { ok: false, costMs: 0, items: 0, playable: false, error: '分类无数据,跳过' };

    // 4 搜索（多关键词链：分类真实片名→类型词→通用词，任一命中即通过；
    // 单关键词无结果≠搜索不可用，动漫/盘搜等源常搜不到固定词）
    if (site.searchable) {
      steps.search = await checkSearch(site, cateItems);
    } else steps.search = { ok: null, costMs: 0, items: 0, error: '源不支持搜索' };

    // 5 播放（detail 第一集，play+flag 协议；再验媒体）
    if (detail?.vod_play_url) {
      const flag = (detail.vod_play_from || '').split('$$$')[0];
      const ep = detail.vod_play_url.split('$$$')[0].split('#')[0];
      const playUrl = ep.includes('$') ? ep.split('$').slice(1).join('$') : ep;
      const play = await fetchJson(buildUrl(site, { play: playUrl, flag }), 30000);
      const pj = play.json || {};
      const hasPlayInfo = !!(pj.url || pj.jx || pj.parse !== undefined);
      let media = { mediaOk: null, note: '' };
      if (hasPlayInfo && pj.url) media = await checkPlayMedia(pj);
      steps.play = {
        ok: play.ok && hasPlayInfo && media.mediaOk !== false,
        costMs: play.costMs, parse: pj.parse ?? null, mediaOk: media.mediaOk,
        error: !play.ok ? play.error : !hasPlayInfo ? '播放接口无地址' : (media.mediaOk === false ? media.note : ''),
        note: media.note,
      };
    } else steps.play = { ok: false, costMs: 0, error: '详情无播放地址,跳过' };
  }

  // 评分与分级（借 tvbox-lan：可播 / 半残 / 不可播）
  const W = full ? { home: 20, category: 25, detail: 25, search: 15, play: 15 } : { home: 45, category: 55 };
  let score = 0, maxScore = 0;
  for (const [k, w] of Object.entries(W)) {
    if (steps[k]?.ok === null) continue; // 不支持搜索不扣分
    maxScore += w;
    if (steps[k]?.ok) score += w;
  }
  score = maxScore ? Math.round(score / maxScore * 100) : 0;

  // 快速模式下首页+分类都失败时，用搜索做最后的存活探针（首页挂但搜索活≠死源）
  if (!full && !steps.home.ok && !steps.category.ok && site.searchable) {
    steps.search = await checkSearch(site, cateItems, RETRY_TIMEOUT);
  }

  let verdict;
  if (!steps.home.ok && !steps.category.ok && !steps.search?.ok) verdict = 'dead';
  else if (full && steps.detail?.ok && steps.play?.ok) verdict = 'playable';
  else if (!full && steps.home.ok && steps.category.ok) verdict = 'playable';
  else verdict = 'partial';

  return { verdict, score, steps, costMs: Date.now() - t0 };
}

// ---------- 检测任务 ----------
let activeRun = null; // {id, mode, total, done, startedAt}

const stmtInsertResult = db.prepare(`INSERT OR REPLACE INTO results(run_id,site_key,name,lang,verdict,score,steps,cost_ms,checked_at) VALUES(?,?,?,?,?,?,?,?,?)`);
const stmtUpsertSource = db.prepare(`
INSERT INTO sources(site_key,name,lang,kind,searchable,verdict,score,steps,last_checked,last_ok,consec_fail,prev_verdict,cost_ms)
VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)
ON CONFLICT(site_key) DO UPDATE SET
  name=excluded.name, lang=excluded.lang, kind=excluded.kind, searchable=excluded.searchable,
  prev_verdict=sources.verdict, verdict=excluded.verdict, score=excluded.score, steps=excluded.steps,
  last_checked=excluded.last_checked,
  last_ok=CASE WHEN excluded.verdict='playable' THEN excluded.last_checked ELSE sources.last_ok END,
  consec_fail=CASE WHEN excluded.verdict='dead' THEN sources.consec_fail+1 ELSE 0 END,
  cost_ms=excluded.cost_ms`);

async function runCheck(mode, trigger, opts = {}) {
  if (activeRun) return { error: '已有检测在运行', run: activeRun };
  let sites = loadSites();
  if (opts.keys?.length) sites = sites.filter(s => opts.keys.includes(s.key));
  if (opts.limit) sites = sites.slice(0, opts.limit);
  const info = db.prepare(`INSERT INTO runs(mode,trigger,started_at,total) VALUES(?,?,?,?)`)
    .run(mode, trigger, Date.now(), sites.length);
  const runId = Number(info.lastInsertRowid);
  activeRun = { id: runId, mode, trigger, total: sites.length, done: 0, startedAt: Date.now() };
  console.log(`[run ${runId}] ${mode}/${trigger} 开始，共 ${sites.length} 个源，并发 ${CONCURRENCY}`);

  const queue = [...sites];
  const counts = { playable: 0, partial: 0, dead: 0, unsupported: 0 };
  async function worker() {
    while (queue.length) {
      const site = queue.shift();
      try {
        const r = await checkSource(site, mode);
        counts[r.verdict]++;
        const now = Date.now();
        stmtInsertResult.run(runId, site.key, site.name, site.lang, r.verdict, r.score, JSON.stringify(r.steps), r.costMs, now);
        stmtUpsertSource.run(site.key, site.name, site.lang, site.kind, site.searchable, r.verdict, r.score,
          JSON.stringify(r.steps), now, r.verdict === 'playable' ? now : null, r.verdict === 'dead' ? 1 : 0, null, r.costMs);
      } catch (e) {
        console.error(`[run ${runId}] ${site.name} 检测异常:`, e.message);
      }
      activeRun.done++;
      if (activeRun.done % 20 === 0) {
        db.prepare(`UPDATE runs SET done=? WHERE id=?`).run(activeRun.done, runId);
        console.log(`[run ${runId}] 进度 ${activeRun.done}/${activeRun.total}`);
      }
    }
  }
  try {
    await Promise.all(Array.from({ length: Math.min(CONCURRENCY, sites.length) }, worker));
    const checkedN = counts.playable + counts.partial + counts.dead;
    const summary = { ...counts, total: sites.length, health: checkedN ? Math.round((counts.playable + counts.partial * 0.5) / checkedN * 100) : 0 };
    db.prepare(`UPDATE runs SET finished_at=?, done=?, status='done', summary=? WHERE id=?`)
      .run(Date.now(), activeRun.done, JSON.stringify(summary), runId);
    console.log(`[run ${runId}] 完成`, summary);
    return { runId, summary };
  } finally {
    activeRun = null;
  }
}

// ---------- 调度：用户在面板自由设置（开关/多个时刻/周几），存 data/schedule.json ----------
const SCHEDULE_FILE = path.join(DATA_DIR, 'schedule.json');
const DEFAULT_SCHEDULE = {
  enabled: true,
  times: [`${String(FULL_HOUR).padStart(2, '0')}:${String(FULL_MINUTE).padStart(2, '0')}`],
  days: [0, 1, 2, 3, 4, 5, 6], // 0=周日 … 6=周六，全选=每天
};
function validSchedule(s) {
  if (!s || typeof s !== 'object') return null;
  const times = [...new Set((Array.isArray(s.times) ? s.times : [])
    .filter(t => typeof t === 'string' && /^([01]\d|2[0-3]):[0-5]\d$/.test(t)))].sort().slice(0, 8);
  const days = [...new Set((Array.isArray(s.days) ? s.days : [])
    .map(Number).filter(d => Number.isInteger(d) && d >= 0 && d <= 6))].sort();
  if (s.enabled && (!times.length || !days.length)) return null;
  return { enabled: !!s.enabled, times, days };
}
function loadSchedule() {
  try {
    const raw = JSON.parse(fs.readFileSync(SCHEDULE_FILE, 'utf8'));
    const s = validSchedule(raw);
    if (s) return { ...s, lastFired: raw.lastFired || {} };
  } catch { /* 无文件用默认 */ }
  return { ...DEFAULT_SCHEDULE, lastFired: {} };
}
function saveSchedule(s) {
  const cur = loadSchedule();
  const next = { ...s, lastFired: cur.lastFired || {} };
  fs.writeFileSync(SCHEDULE_FILE, JSON.stringify(next, null, 2));
  return next;
}
function lastRunAt(mode) {
  const row = db.prepare(`SELECT MAX(started_at) AS t FROM runs WHERE mode=? AND status='done'`).get(mode);
  return row?.t || 0;
}
setInterval(() => {
  if (activeRun) return;
  const sched = loadSchedule();
  const now = new Date();
  if (sched.enabled && sched.days.includes(now.getDay())) {
    const today = `${now.getFullYear()}-${now.getMonth() + 1}-${now.getDate()}`;
    for (const t of sched.times) {
      const [h, m] = t.split(':').map(Number);
      const slot = new Date(now); slot.setHours(h, m, 0, 0);
      const diffMin = (now - slot) / 60e3;
      const key = `${today} ${t}`;
      // 到点后 10 分钟窗口内触发一次（服务重启/忙碌错过整点也能补上），同一时刻当天只跑一次
      if (diffMin >= 0 && diffMin < 10 && !sched.lastFired[key]) {
        sched.lastFired = { [key]: Date.now() };
        fs.writeFileSync(SCHEDULE_FILE, JSON.stringify(sched, null, 2));
        runCheck('full', 'schedule').catch(e => console.error(e));
        return;
      }
    }
  }
  if (QUICK_INTERVAL_H > 0 && Date.now() - lastRunAt('quick') > QUICK_INTERVAL_H * 3600e3 && Date.now() - lastRunAt('full') > QUICK_INTERVAL_H * 3600e3) {
    runCheck('quick', 'schedule').catch(e => console.error(e));
  }
}, 30e3);

// ---------- 回收站操作 ----------
function recycleList() {
  const out = [];
  for (const [lang, conf] of Object.entries(ENGINE_DIRS)) {
    const badPath = path.join(SPIDER_DIR, conf.bad);
    let files = [];
    try { files = fs.readdirSync(badPath); } catch { continue; }
    for (const file of files) {
      const p = path.join(badPath, file);
      let st; try { st = fs.statSync(p); } catch { continue; }
      if (!st.isFile()) continue;
      out.push({ lang, file, dir: conf.dir, bad: conf.bad, size: st.size, mtime: Math.round(st.mtimeMs) });
    }
  }
  out.sort((a, b) => b.mtime - a.mtime);
  return out;
}

function moveFile(src, dst) {
  // 同名冲突时加时间戳后缀，绝不覆盖已有文件
  let target = dst;
  if (fs.existsSync(target)) {
    const ext = path.extname(dst);
    target = dst.slice(0, -ext.length) + '.' + new Date().toISOString().replace(/[:.]/g, '-') + ext;
  }
  fs.renameSync(src, target);
  return path.basename(target);
}

// 移入回收站：只允许当前判定为不可用(dead)的源，由用户在面板勾选决定
function recycleMove(keys) {
  const sites = loadSites();
  const byKey = new Map(sites.map(s => [s.key, s]));
  // 同一脚本文件被多个源共用（如模板源）时禁止移动，避免误伤其它源
  const fileUsers = new Map();
  for (const s of sites) {
    const sf = siteFile(s);
    if (sf) { const id = sf.dir + '/' + sf.file; fileUsers.set(id, (fileUsers.get(id) || 0) + 1); }
  }
  const results = [];
  for (const key of keys) {
    const site = byKey.get(key);
    if (!site) { results.push({ key, ok: false, error: '源不在在架清单' }); continue; }
    const row = db.prepare(`SELECT verdict FROM sources WHERE site_key=?`).get(key);
    if (row?.verdict !== 'dead') { results.push({ key, name: site.name, ok: false, error: '当前判定不是不可用，未移动' }); continue; }
    const sf = siteFile(site);
    if (!sf || sf.missing) { results.push({ key, name: site.name, ok: false, error: '找不到对应脚本文件' }); continue; }
    if (fileUsers.get(sf.dir + '/' + sf.file) > 1) { results.push({ key, name: site.name, ok: false, error: '该脚本被多个源共用（模板），未移动' }); continue; }
    try {
      fs.mkdirSync(path.join(SPIDER_DIR, sf.bad), { recursive: true });
      const landed = moveFile(path.join(SPIDER_DIR, sf.dir, sf.file), path.join(SPIDER_DIR, sf.bad, sf.file));
      db.prepare(`INSERT INTO recycle_log(action,site_key,name,lang,file,from_dir,to_dir,at) VALUES('recycle',?,?,?,?,?,?,?)`)
        .run(key, site.name, site.lang, landed, sf.dir, sf.bad, Date.now());
      results.push({ key, name: site.name, lang: site.lang, ok: true, file: landed, to: sf.bad });
    } catch (e) { results.push({ key, name: site.name, ok: false, error: e.message }); }
  }
  return results;
}

function recycleRestore(items) {
  const results = [];
  for (const { lang, file } of items) {
    const conf = ENGINE_DIRS[lang];
    const base = path.basename(String(file || ''));
    if (!conf || !base || base !== file) { results.push({ lang, file, ok: false, error: '参数不合法' }); continue; }
    const src = path.join(SPIDER_DIR, conf.bad, base);
    if (!fs.existsSync(src)) { results.push({ lang, file: base, ok: false, error: '回收站里没有这个文件' }); continue; }
    try {
      const landed = moveFile(src, path.join(SPIDER_DIR, conf.dir, base));
      db.prepare(`INSERT INTO recycle_log(action,site_key,name,lang,file,from_dir,to_dir,at) VALUES('restore',NULL,NULL,?,?,?,?,?)`)
        .run(lang, landed, conf.bad, conf.dir, Date.now());
      results.push({ lang, file: landed, ok: true, to: conf.dir });
    } catch (e) { results.push({ lang, file: base, ok: false, error: e.message }); }
  }
  return results;
}

// 移动后请 drpy-node 重新生成配置（index.json），播放器订阅随之更新；失败不阻塞，面板按文件位置过滤兜底
async function refreshDrpyConfig() {
  try {
    const raw = JSON.parse(fs.readFileSync(INDEX_JSON, 'utf8'));
    let pwd = '';
    for (const s of raw.sites || []) {
      try { pwd = new URL(s.api).searchParams.get('pwd') || pwd; } catch { /* ignore */ }
      if (pwd) break;
    }
    const u = new URL('/config/1', DRPY_BASE);
    // 与用户订阅一致用 healthy=1 生成 index.json；healthy=0 是全源检测模式，
    // 会把被健康过滤掉的源也写进 index.json（实测 424→497），不要用
    u.searchParams.set('sub', 'all'); u.searchParams.set('healthy', '1');
    if (pwd) u.searchParams.set('pwd', pwd);
    const r = await fetch(u, { signal: AbortSignal.timeout(30000) });
    await r.text();
    return r.ok;
  } catch { return false; }
}

// ---------- HTTP 服务 ----------
function authed(req, url) {
  if (url.searchParams.get('token') === TOKEN) return true;
  if (req.headers['x-monitor-token'] === TOKEN) return true;
  const cookie = req.headers.cookie || '';
  return cookie.split(';').some(c => c.trim() === `mt=${TOKEN}`);
}

function sendJson(res, obj, code = 200) {
  const body = JSON.stringify(obj);
  res.writeHead(code, { 'Content-Type': 'application/json; charset=utf-8', 'Cache-Control': 'no-store' });
  res.end(body);
}

function statusPayload() {
  let sources = db.prepare(`SELECT * FROM sources`).all();
  // 已移入回收站的源不再计入在架统计（index.json 未刷新时 loadSites 已按文件位置过滤）
  try {
    const liveKeys = new Set(loadSites().map(s => s.key));
    sources = sources.filter(s => liveKeys.has(s.site_key));
  } catch { /* index.json 暂不可读时用全量 */ }
  const counts = { playable: 0, partial: 0, dead: 0, unsupported: 0, unchecked: 0 };
  const engines = {};
  for (const s of sources) {
    counts[s.verdict || 'unchecked'] = (counts[s.verdict || 'unchecked'] || 0) + 1;
    engines[s.lang] = engines[s.lang] || { total: 0, playable: 0, partial: 0, dead: 0 };
    engines[s.lang].total++;
    if (engines[s.lang][s.verdict] !== undefined) engines[s.lang][s.verdict]++;
  }
  let siteTotal = sources.length;
  try { siteTotal = loadSites().length; } catch { /* index.json 暂不可读 */ }
  counts.unchecked = Math.max(0, siteTotal - sources.length);
  const checked = counts.playable + counts.partial + counts.dead;
  const health = checked ? Math.round((counts.playable + counts.partial * 0.5) / checked * 100) : null;

  const trend = db.prepare(`SELECT id,mode,trigger,started_at,finished_at,total,summary FROM runs WHERE status='done' AND total>50 ORDER BY id DESC LIMIT 14`).all()
    .reverse().map(r => ({ ...r, summary: r.summary ? JSON.parse(r.summary) : null }));

  // 与上一轮对比：新死 / 复活
  const lastTwo = db.prepare(`SELECT id FROM runs WHERE status='done' AND total>50 ORDER BY id DESC LIMIT 2`).all();
  let changes = { newlyDead: [], recovered: [] };
  if (lastTwo.length === 2) {
    const [cur, prev] = lastTwo;
    changes.newlyDead = db.prepare(`
      SELECT c.name, c.lang FROM results c JOIN results p ON c.site_key=p.site_key
      WHERE c.run_id=? AND p.run_id=? AND c.verdict='dead' AND p.verdict!='dead' LIMIT 50`).all(cur.id, prev.id);
    changes.recovered = db.prepare(`
      SELECT c.name, c.lang FROM results c JOIN results p ON c.site_key=p.site_key
      WHERE c.run_id=? AND p.run_id=? AND c.verdict='playable' AND p.verdict='dead' LIMIT 50`).all(cur.id, prev.id);
  }

  return {
    activeRun, counts, engines, health, siteTotal,
    inventory: spiderInventory(), trend, changes,
    schedule: (() => { const s = loadSchedule(); return { quickIntervalH: QUICK_INTERVAL_H, enabled: s.enabled, times: s.times, days: s.days, fullAt: s.times[0] || '' }; })(),
    serverTime: Date.now(),
  };
}

const server = http.createServer(async (req, res) => {
  const url = new URL(req.url, `http://${req.headers.host}`);
  try {
    if (url.pathname === '/healthz') return sendJson(res, { ok: true, activeRun: !!activeRun });
    if (!authed(req, url)) {
      res.writeHead(401, { 'Content-Type': 'text/html; charset=utf-8' });
      return res.end('<h2>需要访问令牌</h2><p>请使用带 ?token= 的完整地址打开面板。</p>');
    }
    if (url.searchParams.get('token') === TOKEN) {
      res.setHeader('Set-Cookie', `mt=${TOKEN}; Path=/; Max-Age=${86400 * 90}; HttpOnly; SameSite=Lax`);
    }

    if (url.pathname === '/' || url.pathname === '/index.html') {
      const html = fs.readFileSync(path.join(ROOT, 'public', 'index.html'));
      res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8', 'Cache-Control': 'no-store' });
      return res.end(html);
    }
    if (url.pathname === '/api/status') return sendJson(res, statusPayload());
    if (url.pathname === '/api/sources') {
      const verdict = url.searchParams.get('verdict') || '';
      const lang = url.searchParams.get('lang') || '';
      const q = (url.searchParams.get('q') || '').toLowerCase();
      let rows = db.prepare(`SELECT site_key,name,lang,kind,searchable,verdict,score,steps,last_checked,last_ok,consec_fail,prev_verdict,cost_ms FROM sources`).all();
      try {
        const liveKeys = new Set(loadSites().map(s => s.key));
        rows = rows.filter(r => liveKeys.has(r.site_key));
      } catch { /* ignore */ }
      if (verdict) rows = rows.filter(r => r.verdict === verdict);
      if (lang) rows = rows.filter(r => r.lang === lang);
      if (q) rows = rows.filter(r => r.name.toLowerCase().includes(q));
      const order = { dead: 0, partial: 1, playable: 2, unsupported: 3 };
      rows.sort((a, b) => (order[a.verdict] - order[b.verdict]) || (a.score - b.score) || a.name.localeCompare(b.name, 'zh'));
      // 附带脚本文件与回收站目录，面板据此显示「移入回收站」
      let fileByKey = new Map();
      try {
        for (const s of loadSites()) { const sf = siteFile(s); if (sf && !sf.missing) fileByKey.set(s.key, { file: sf.file, dir: sf.dir, bad: sf.bad }); }
      } catch { /* index.json 暂不可读 */ }
      return sendJson(res, { sources: rows.map(r => ({ ...r, steps: r.steps ? JSON.parse(r.steps) : null, ...(fileByKey.get(r.site_key) || {}) })) });
    }
    if (url.pathname.startsWith('/api/source/') && url.pathname.endsWith('/history')) {
      const key = decodeURIComponent(url.pathname.slice('/api/source/'.length, -'/history'.length));
      const rows = db.prepare(`SELECT r.run_id,r.verdict,r.score,r.cost_ms,r.checked_at,ru.mode FROM results r JOIN runs ru ON ru.id=r.run_id WHERE r.site_key=? ORDER BY r.run_id DESC LIMIT 30`).all(key);
      return sendJson(res, { history: rows });
    }
    if (url.pathname === '/api/recycle' && req.method === 'GET') {
      return sendJson(res, { items: recycleList(), dirs: ENGINE_DIRS });
    }
    if ((url.pathname === '/api/recycle' || url.pathname === '/api/recycle/restore') && req.method === 'POST') {
      let body = '';
      for await (const chunk of req) body += chunk;
      const opts = body ? JSON.parse(body) : {};
      if (activeRun) return sendJson(res, { error: '检测运行中，稍后再移动文件' }, 409);
      const results = url.pathname.endsWith('/restore')
        ? recycleRestore(Array.isArray(opts.items) ? opts.items.slice(0, 200) : [])
        : recycleMove(Array.isArray(opts.keys) ? opts.keys.slice(0, 200) : []);
      const moved = results.filter(r => r.ok).length;
      const configRefreshed = moved ? await refreshDrpyConfig() : false;
      return sendJson(res, { results, moved, configRefreshed });
    }
    if (url.pathname === '/api/schedule' && req.method === 'GET') {
      const s = loadSchedule();
      return sendJson(res, { enabled: s.enabled, times: s.times, days: s.days });
    }
    if (url.pathname === '/api/schedule' && req.method === 'POST') {
      let body = '';
      for await (const chunk of req) body += chunk;
      const s = validSchedule(body ? JSON.parse(body) : null);
      if (!s) return sendJson(res, { error: '参数不合法：开启时至少选一个时间点和一天' }, 400);
      saveSchedule(s);
      return sendJson(res, { ok: true, ...s });
    }
    if (url.pathname === '/api/run' && req.method === 'POST') {
      let body = '';
      for await (const chunk of req) body += chunk;
      const opts = body ? JSON.parse(body) : {};
      const mode = opts.mode === 'full' ? 'full' : 'quick';
      if (activeRun) return sendJson(res, { error: '已有检测在运行', run: activeRun }, 409);
      runCheck(mode, 'manual', { keys: opts.keys, limit: opts.limit }).catch(e => console.error(e));
      return sendJson(res, { started: true, mode });
    }
    res.writeHead(404); res.end('not found');
  } catch (e) {
    console.error(e);
    sendJson(res, { error: e.message }, 500);
  }
});

server.listen(PORT, '0.0.0.0', () => {
  console.log(`source-monitor 监听 :${PORT}，drpy=${DRPY_BASE}，源清单=${INDEX_JSON}`);
  try { console.log(`在架源 ${loadSites().length} 个`); } catch (e) { console.error('源清单读取失败:', e.message); }
});
