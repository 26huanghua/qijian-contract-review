/**
 * 契鉴 · 合同审查 —— 静态托管 + 法条联网检索代理
 *
 * 为什么需要这一层：
 *   国家法律法规数据库（flk.npc.gov.cn）的检索接口没有开放跨域头，
 *   浏览器页面无法直接调用。这里做一个同源代理 + 短时缓存，
 *   让页面能实时检索权威法规库，同时不给对方服务器添压力。
 *
 * 只用 Node 内置模块，无第三方依赖。
 * 启动：PORT=3000 node server.js
 */
'use strict';

const http = require('node:http');
const fs = require('node:fs');
const os = require('node:os');
const path = require('node:path');
const { URL } = require('node:url');
const { execFile } = require('node:child_process');

const PORT = Number(process.env.PORT || 3000);
const HOST = '0.0.0.0';
const ROOT = __dirname;
const HOME = os.homedir();

/* 「导出后保存到本机目录」只在浏览器和服务在同一台机器时才成立。
   部署到云端时服务跑在容器里，写进去的路径用户根本拿不到，
   所以按请求的来源地址判断，远端访问一律关掉这个能力，让前端退回浏览器下载。 */
function isLocalClient(req) {
  /* 云端部署时由启动命令显式关闭；反向代理会改写 Host，单看 Host 不可靠 */
  if (process.env.QIJIAN_LOCAL === '0') return false;
  const fwd = req.headers['x-forwarded-for'] || req.headers['x-forwarded-host'] ||
    req.headers['x-real-ip'] || req.headers['forwarded'];
  if (fwd) return false;
  const raw = String(req.headers.host || '').toLowerCase();
  const host = raw.replace(/^\[|\]$/g, '').split(':')[0];
  if (!host) return false;
  if (host === 'localhost' || host === '::1' || host === '0.0.0.0') return true;
  if (/^127\./.test(host)) return true;
  if (/^10\./.test(host)) return true;
  if (/^192\.168\./.test(host)) return true;
  if (/^172\.(1[6-9]|2\d|3[01])\./.test(host)) return true;
  if (host.endsWith('.local')) return true;
  return false;
}

/* 长时间挂着跑：任何单次请求的异常都不该把整个服务带走。
   沙盒文件代理有时会在同步阶段抛错（broker 过期），流式读文件一旦崩就是进程退出，
   这里兜住一层，只记一行日志，服务继续在。 */
process.on('uncaughtException', (e) => {
  console.error('[uncaught]', (e && e.message) || e);
});
process.on('unhandledRejection', (e) => {
  console.error('[unhandled]', (e && e.message) || e);
});

const UPSTREAM = 'https://flk.npc.gov.cn';
const UA =
  'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36';

/* 时效性代码（由权威库实测得出） */
const SXX_TEXT = {
  1: '已废止',
  2: '已修改',
  3: '现行有效',
  4: '尚未生效',
};

/* ---------------- 缓存 ---------------- */
const cache = new Map();
const TTL_SEARCH = 10 * 60 * 1000; // 检索结果 10 分钟
const TTL_DETAIL = 12 * 60 * 60 * 1000; // 法规详情 12 小时

function cacheGet(key) {
  const hit = cache.get(key);
  if (!hit) return null;
  if (Date.now() > hit.exp) {
    cache.delete(key);
    return null;
  }
  return hit.value;
}
function cacheSet(key, value, ttl) {
  if (cache.size > 400) {
    const now = Date.now();
    for (const [k, v] of cache) if (now > v.exp) cache.delete(k);
    if (cache.size > 400) cache.clear();
  }
  cache.set(key, { value, exp: Date.now() + ttl });
}

/* ---------------- 上游请求 ---------------- */
async function upstream(pathname, init, timeout = 12000) {
  const ctl = new AbortController();
  const timer = setTimeout(() => ctl.abort(), timeout);
  try {
    const res = await fetch(UPSTREAM + pathname, {
      ...init,
      signal: ctl.signal,
      headers: {
        'User-Agent': UA,
        Referer: UPSTREAM + '/',
        Accept: 'application/json, text/plain, */*',
        ...(init && init.headers),
      },
    });
    const text = await res.text();
    let json = null;
    try {
      json = JSON.parse(text);
    } catch (e) {
      json = null;
    }
    return { status: res.status, json, text };
  } finally {
    clearTimeout(timer);
  }
}

function stripEm(s) {
  return String(s || '')
    .replace(/<em[^>]*>/g, '')
    .replace(/<\/em>/g, '')
    .trim();
}

/* ---------------- 接口：检索 ---------------- */
async function lawSearch(q, page, size, scope) {
  const key = `s|${scope}|${page}|${size}|${q}`;
  const hit = cacheGet(key);
  if (hit) return { ...hit, cached: true };

  const body = {
    searchRange: scope, // 1 = 标题，2 = 全文
    sxrq: [],
    gbrq: [],
    searchType: 2, // 模糊匹配，命中率更高
    sxx: [],
    gbrqYear: [],
    flfgCodeId: [],
    zdjgCodeId: [],
    searchContent: q,
    orderByParam: { order: '-1', sort: '' },
    pageNum: page,
    pageSize: size,
  };

  const r = await upstream('/law-search/search/list', {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(body),
  });

  if (!r.json || r.json.code !== 200) {
    throw new Error(r.json && r.json.msg ? r.json.msg : `上游返回 ${r.status}`);
  }

  const rows = (r.json.rows || []).map((x) => ({
    id: x.bbbs,
    title: stripEm(x.title),
    publish: x.gbrq || '',
    effect: x.sxrq || '',
    status: SXX_TEXT[x.sxx] || '',
    statusCode: x.sxx || 0,
    org: x.zdjgName || '',
    kind: x.flxz || '',
  }));

  const out = { total: r.json.total || 0, page, size, rows, source: 'flk.npc.gov.cn' };
  cacheSet(key, out, TTL_SEARCH);
  return out;
}

/* ---------------- 接口：详情 + 条文目录 ---------------- */
function flattenToc(node, out, lv) {
  if (!node) return out;
  const title = String(node.title || '').trim();
  const isArticle = /^第[〇零一二三四五六七八九十百千0-9]+条/.test(title);
  const isChapter = /^第[〇零一二三四五六七八九十百千0-9]+[编章节分]/.test(title);
  if (title && (isArticle || isChapter) && !/^目\s*录$/.test(title) && title !== '题注') {
    out.push({ t: title, lv: isChapter ? 1 : 2 });
  } else if (title && lv === 0 && title.length < 80) {
    // 顶层标题（法律名称）不重复收录
  }
  (node.children || []).forEach((c) => flattenToc(c, out, lv + 1));
  return out;
}

async function lawDetail(id) {
  const key = `d|${id}`;
  const hit = cacheGet(key);
  if (hit) return { ...hit, cached: true };

  // 对方 WAF 对 GET 会间歇性下发 JS 校验页，这里做有限重试
  let last = null;
  for (let i = 0; i < 3; i++) {
    try {
      const r = await upstream(
        '/law-search/search/flfgDetails?bbbs=' + encodeURIComponent(id),
        { method: 'GET', headers: { Accept: 'application/json, text/plain, */*' } },
        10000
      );
      if (r.json && r.json.code === 200 && r.json.data) {
        last = r.json.data;
        break;
      }
      last = null;
    } catch (e) {
      last = null;
    }
    await new Promise((r) => setTimeout(r, 350 + i * 400));
  }

  if (!last) {
    const err = new Error('官方库详情接口暂时不可用');
    err.code = 'DETAIL_UNAVAILABLE';
    throw err;
  }

  const d = last;
  const toc = flattenToc(d.content, [], 0);
  const out = {
    id: d.bbbs,
    title: d.title || '',
    publish: d.gbrq || '',
    effect: d.sxrq || '',
    status: SXX_TEXT[d.sxx] || '',
    statusCode: d.sxx || 0,
    org: d.zdjgName || '',
    kind: d.flxz || '',
    toc,
    hasFile: !!(d.ossFile && (d.ossFile.ossWordPath || d.ossFile.ossPdfPath)),
    source: 'flk.npc.gov.cn',
  };
  cacheSet(key, out, TTL_DETAIL);
  return out;
}

/* ---------------- 导出文件：落盘 ----------------
 * 浏览器在预览浮层 / 跨域 iframe 里会静默拦掉下载，
 * 用户点完导出既拿不到文件也看不到任何提示。
 * 这里由页面把文件内容 POST 过来，服务端直接写进磁盘，
 * 再把「完整绝对路径」回给页面显示——用户一眼就知道文件在哪。
 */
const SAVE_DIRS = [
  { key: 'downloads', label: '下载', path: path.join(HOME, 'Downloads') },
  { key: 'desktop', label: '桌面', path: path.join(HOME, 'Desktop') },
  { key: 'documents', label: '文稿', path: path.join(HOME, 'Documents') },
  { key: 'contract', label: '合同导出', path: path.join(HOME, 'Downloads', '契鉴导出') },
];

function resolveDir(dirKey, dirPath) {
  // 1) 明确给了绝对路径：必须落在用户主目录内，防止越权写系统位置
  if (dirPath && typeof dirPath === 'string') {
    const p = path.resolve(dirPath);
    if (p === HOME || p.startsWith(HOME + path.sep)) return p;
    return null;
  }
  const hit = SAVE_DIRS.find((d) => d.key === dirKey);
  return hit ? hit.path : SAVE_DIRS[0].path;
}

function safeFileName(input) {
  let s = String(input || '')
    .replace(/[/\\:*?"<>|\u0000-\u001f]/g, '_')
    .trim();
  if (!s) s = '导出文件';
  if (!/\.(docx|pdf)$/i.test(s)) s += '.docx';
  if (s.length > 120) {
    const ext = path.extname(s);
    s = s.slice(0, 120 - ext.length) + ext;
  }
  return s;
}

function uniquePath(dir, name) {
  const ext = path.extname(name);
  const base = name.slice(0, name.length - ext.length);
  let p = path.join(dir, name);
  let i = 2;
  while (fs.existsSync(p)) {
    p = path.join(dir, `${base}-${i}${ext}`);
    i += 1;
  }
  return p;
}

function humanSize(n) {
  if (n < 1024) return n + ' B';
  if (n < 1024 * 1024) return (n / 1024).toFixed(0) + ' KB';
  return (n / 1024 / 1024).toFixed(2) + ' MB';
}

function readBody(req, limit = 80 * 1024 * 1024) {
  return new Promise((resolve, reject) => {
    const chunks = [];
    let size = 0;
    let done = false;
    req.on('data', (c) => {
      if (done) return;
      size += c.length;
      if (size > limit) {
        done = true;
        reject(new Error('文件超过 80MB，无法保存'));
        req.destroy();
        return;
      }
      chunks.push(c);
    });
    req.on('end', () => {
      if (!done) resolve(Buffer.concat(chunks));
    });
    req.on('error', (e) => {
      if (!done) reject(e);
    });
  });
}

/* macOS 原生「选择文件夹」对话框：让用户挑任意位置 */
function pickFolder() {
  return new Promise((resolve) => {
    if (process.platform !== 'darwin') {
      resolve({ ok: false, unsupported: true });
      return;
    }
    const script = [
      'try',
      '  set f to choose folder with prompt "选择导出文件夹" default location (POSIX file "' + SAVE_DIRS[0].path + '")',
      '  return POSIX path of f',
      'on error number -128',
      '  return "__CANCELED__"',
      'end try',
    ].join('\n');
    execFile('/usr/bin/osascript', ['-e', script], { timeout: 180000 }, (err, stdout) => {
      if (err) {
        resolve({ ok: false, error: String(err.message || err) });
        return;
      }
      const out = String(stdout || '').trim().replace(/\/+$/, '');
      if (!out || out === '__CANCELED__') {
        resolve({ ok: false, canceled: true });
        return;
      }
      resolve({ ok: true, dir: out });
    });
  });
}

/* ---------------- 静态文件 ---------------- */
const MIME = {
  '.html': 'text/html; charset=utf-8',
  '.js': 'text/javascript; charset=utf-8',
  '.css': 'text/css; charset=utf-8',
  '.json': 'application/json; charset=utf-8',
  '.svg': 'image/svg+xml',
  '.png': 'image/png',
  '.jpg': 'image/jpeg',
  '.ico': 'image/x-icon',
  '.woff2': 'font/woff2',
};

function serveStatic(req, res, pathname) {
  let rel = decodeURIComponent(pathname);
  if (rel === '/' || rel === '') rel = '/index.html';
  const file = path.normalize(path.join(ROOT, rel));
  if (!file.startsWith(ROOT)) {
    res.writeHead(403).end('Forbidden');
    return;
  }
  fs.stat(file, (err, st) => {
    if (err || !st.isFile()) {
      res.writeHead(404, { 'Content-Type': 'text/plain; charset=utf-8' }).end('Not Found');
      return;
    }
    const ext = path.extname(file).toLowerCase();
    /* 用 readFile 一次读完再回，避免流在文件代理抖动时把管道丢在半路；
       调用本身也用 try 包住，因为沙盒 shim 可能在同步阶段就抛错。 */
    try {
      fs.readFile(file, (e2, buf) => {
        if (e2) {
          if (!res.headersSent) {
            res.writeHead(500, { 'Content-Type': 'text/plain; charset=utf-8' }).end('Read Failed');
          } else {
            res.destroy();
          }
          return;
        }
        res.writeHead(200, {
          'Content-Type': MIME[ext] || 'application/octet-stream',
          'Content-Length': buf.length,
          'Cache-Control': ext === '.html' ? 'no-cache' : 'public, max-age=3600',
        });
        res.end(buf);
      });
    } catch (e) {
      if (!res.headersSent) {
        res.writeHead(500, { 'Content-Type': 'text/plain; charset=utf-8' }).end('Read Failed');
      } else {
        res.destroy();
      }
    }
  });
}

/* ---------------- 接口：大模型转发 ----------------
   浏览器直连很多服务商会被 CORS 拦，同源转发一层即可。
   密钥只在这一次请求里经过，不写盘、不记日志、不回显。 */
async function aiForward(payload) {
  const base = String(payload.base || '').trim().replace(/\/+$/, '');
  if (!/^https?:\/\//i.test(base)) throw new Error('接口地址需以 http:// 或 https:// 开头');
  const key = String(payload.key || '').trim();
  if (!key) throw new Error('缺少 API Key');
  const model = String(payload.model || '').trim();
  if (!model) throw new Error('缺少模型名');
  const msgs = Array.isArray(payload.messages) ? payload.messages : [];
  if (!msgs.length) throw new Error('缺少对话内容');

  const url = base.replace(/\/chat\/completions$/, '') + '/chat/completions';
  const ctl = new AbortController();
  const timer = setTimeout(() => ctl.abort(), 180000);
  try {
    const r = await fetch(url, {
      method: 'POST',
      signal: ctl.signal,
      headers: { 'Content-Type': 'application/json', Authorization: 'Bearer ' + key },
      body: JSON.stringify({
        model,
        messages: msgs,
        temperature: payload.temperature == null ? 0.2 : Number(payload.temperature),
        max_tokens: Number(payload.maxTokens) || 3000,
      }),
    });
    const text = await r.text();
    let json = null;
    try {
      json = JSON.parse(text);
    } catch (e) {
      json = null;
    }
    if (!r.ok) {
      const m =
        (json && json.error && (json.error.message || json.error.code)) ||
        (json && json.message) ||
        text.slice(0, 300) ||
        'HTTP ' + r.status;
      return { ok: false, status: r.status, error: '服务商返回 ' + r.status + '：' + m };
    }
    if (!json) return { ok: false, error: '服务商返回的不是 JSON，可能被网关或代理拦截' };
    return { ok: true, data: json };
  } catch (e) {
    const m = String((e && e.message) || e);
    return { ok: false, error: e && e.name === 'AbortError' ? '请求超时（180 秒）' : '转发失败：' + m };
  } finally {
    clearTimeout(timer);
  }
}

/* ---------------- 路由 ---------------- */
function sendJson(res, code, obj) {
  const body = JSON.stringify(obj);
  res.writeHead(code, {
    'Content-Type': 'application/json; charset=utf-8',
    'Cache-Control': 'no-store',
  });
  res.end(body);
}

const server = http.createServer(async (req, res) => {
  let u;
  try {
    u = new URL(req.url, 'http://localhost');
  } catch (e) {
    res.writeHead(400).end('Bad Request');
    return;
  }
  const p = u.pathname;

  try {
    if (p === '/api/ai/health') {
      return sendJson(res, 200, { ok: true, proxy: true });
    }

    if (p === '/api/ai' && req.method === 'POST') {
      let payload;
      try {
        const raw = await readBody(req, 8 * 1024 * 1024);
        payload = JSON.parse(raw.toString('utf8') || '{}');
      } catch (e) {
        return sendJson(res, 200, { ok: false, error: '请求内容无法解析' });
      }
      const out = await aiForward(payload);
      return sendJson(res, 200, out);
    }

    if (p === '/api/law/search') {
      const q = (u.searchParams.get('q') || '').trim();
      const page = Math.max(1, Math.min(50, Number(u.searchParams.get('page')) || 1));
      const size = Math.max(1, Math.min(30, Number(u.searchParams.get('size')) || 12));
      const scope = Number(u.searchParams.get('scope')) === 2 ? 2 : 1;
      if (!q) return sendJson(res, 200, { ok: true, total: 0, rows: [], empty: true });
      const out = await lawSearch(q, page, size, scope);
      return sendJson(res, 200, { ok: true, ...out });
    }

    if (p === '/api/law/detail') {
      const id = (u.searchParams.get('id') || '').trim();
      if (!/^[a-zA-Z0-9]{16,64}$/.test(id)) return sendJson(res, 400, { ok: false, error: '无效的法规编号' });
      const out = await lawDetail(id);
      return sendJson(res, 200, { ok: true, ...out });
    }

    if (p === '/api/health' || p === '/api/law/health') {
      const t0 = Date.now();
      try {
        // 用一个最小检索请求探活：GET 枚举接口会被对方 WAF 拦，POST 检索稳定
        const r = await upstream(
          '/law-search/search/list',
          {
            method: 'POST',
            headers: { 'Content-Type': 'application/json' },
            body: JSON.stringify({
              searchRange: 1,
              sxrq: [],
              gbrq: [],
              searchType: 2,
              sxx: [],
              gbrqYear: [],
              flfgCodeId: [],
              zdjgCodeId: [],
              searchContent: '民法典',
              orderByParam: { order: '-1', sort: '' },
              pageNum: 1,
              pageSize: 1,
            }),
          },
          9000
        );
        const ok = !!(r.json && r.json.code === 200);
        return sendJson(res, 200, {
          ok,
          upstream: 'flk.npc.gov.cn',
          ms: Date.now() - t0,
          cache: cache.size,
          time: new Date().toISOString(),
        });
      } catch (e) {
        return sendJson(res, 200, { ok: false, upstream: 'flk.npc.gov.cn', error: String(e.message || e) });
      }
    }

    if (p === '/api/save/cap') {
      /* 远端访问：容器里的目录用户拿不到，据实关闭，前端会退回浏览器下载 */
      if (!isLocalClient(req)) {
        return sendJson(res, 200, { ok: true, cap: false, reason: 'remote' });
      }
      const dirs = SAVE_DIRS.map((d) => ({
        key: d.key,
        label: d.label,
        path: d.path,
        exists: fs.existsSync(d.path),
      }));
      return sendJson(res, 200, {
        ok: true,
        cap: true,
        platform: process.platform,
        home: HOME,
        dirs,
      });
    }

    /* 直接写入指定目录，返回完整绝对路径 */
    if (p === '/api/save' && req.method === 'POST') {
      if (!isLocalClient(req)) {
        return sendJson(res, 200, { ok: false, error: '当前为在线部署，服务端写盘不可用，请用浏览器下载' });
      }
      let payload;
      try {
        const raw = await readBody(req);
        payload = JSON.parse(raw.toString('utf8'));
      } catch (e) {
        return sendJson(res, 200, { ok: false, error: '请求内容无法解析：' + String(e.message || e) });
      }
      const dir = resolveDir(payload.dirKey, payload.dirPath);
      if (!dir) return sendJson(res, 200, { ok: false, error: '目标目录不在允许范围内' });
      const b64 = String(payload.data || '');
      if (!b64) return sendJson(res, 200, { ok: false, error: '没有收到文件内容' });
      let buf;
      try {
        buf = Buffer.from(b64, 'base64');
      } catch (e) {
        return sendJson(res, 200, { ok: false, error: '文件内容解码失败' });
      }
      if (!buf.length) return sendJson(res, 200, { ok: false, error: '文件内容为空' });
      const name = safeFileName(payload.name);
      try {
        fs.mkdirSync(dir, { recursive: true });
        const target = uniquePath(dir, name);
        fs.writeFileSync(target, buf);
        return sendJson(res, 200, {
          ok: true,
          path: target,
          name: path.basename(target),
          dir,
          size: buf.length,
          sizeText: humanSize(buf.length),
        });
      } catch (e) {
        return sendJson(res, 200, { ok: false, error: '写入失败：' + String(e.message || e) });
      }
    }

    /* 弹系统「选择文件夹」对话框，返回用户挑的目录 */
    if (p === '/api/save/pick' && req.method === 'POST') {
      if (!isLocalClient(req)) {
        return sendJson(res, 200, { ok: false, error: '在线部署环境下不能调起本机文件夹选择器' });
      }
      const picked = await pickFolder();
      return sendJson(res, 200, picked);
    }

    if (p.startsWith('/api/')) return sendJson(res, 404, { ok: false, error: '未知接口' });

    serveStatic(req, res, p);
  } catch (e) {
    sendJson(res, 200, { ok: false, error: String((e && e.message) || e) });
  }
});

server.listen(PORT, HOST, () => {
  console.log(`契鉴 · 合同审查 已启动 http://${HOST}:${PORT}`);
});
