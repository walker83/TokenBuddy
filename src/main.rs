use anyhow::Result;
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tiny_http::{Header, Response, Server};
use tokenbuddy::context::{self, ContextHandle};
use tokenbuddy::fleet;
use tokenbuddy::store::{Store, TimelineMode};

// Dashboard asset, zstd-compressed at build time (see build.rs). Served
// as-is to zstd-capable clients; decompressed once for everyone else.
const HTML_ZSTD: &[u8] = include_bytes!(concat!(env!("OUT_DIR"), "/dashboard.html.zstd"));
static HTML: std::sync::OnceLock<String> = std::sync::OnceLock::new();

fn dashboard_html() -> &'static str {
    HTML.get_or_init(|| {
        String::from_utf8(zstd::decode_all(HTML_ZSTD).expect("embedded asset decompresses"))
            .expect("dashboard asset is utf8")
    })
}

/// True when the request's Accept-Encoding includes zstd.
fn client_accepts_zstd(headers: &[Header]) -> bool {
    header_value(headers, "Accept-Encoding")
        .map(|v| {
            v.split(',')
                .any(|part| part.trim().to_ascii_lowercase().starts_with("zstd"))
        })
        .unwrap_or(false)
}

/// Every response body this server writes is a `String`, so the tiny_http
/// response type is the same everywhere and handlers can share helpers.
type JsonResponse = Response<std::io::Cursor<Vec<u8>>>;

/// Upper bound for JSON request bodies. fleet.toml is well under 1 KiB; the
/// cap exists so a request with a huge body is refused (413) instead of being
/// read into resident memory.
const MAX_CONFIG_BODY_BYTES: usize = 1024 * 1024;

/// Read at most `cap` bytes of the request body as UTF-8. Returns `Err` when
/// the body exceeds the cap — the remaining bytes are never read, so the
/// caller answers with a 413 and the request's memory never materializes.
fn read_capped_body(request: &mut tiny_http::Request, cap: usize) -> std::io::Result<String> {
    use std::io::Read;
    let mut buf = Vec::new();
    let mut reader = request.as_reader().take((cap + 1) as u64);
    reader.read_to_end(&mut buf)?;
    if buf.len() > cap {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "body exceeds cap",
        ));
    }
    String::from_utf8(buf).map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))
}

fn json_response(body: String) -> JsonResponse {
    Response::from_string(body).with_header(
        Header::from_bytes("Content-Type", "application/json")
            .expect("hardcoded header should be valid"),
    )
}

/// Extra Host values accepted beside the loopback names, read once at
/// startup. This exists for reverse-proxy deployments (the Fleet aggregator
/// box serves the dashboard behind the homelab console proxy) — a proxy that
/// rewrites `Host` names itself in `TOKENBUDDY_ALLOWED_HOSTS`, comma
/// separated. Loopback names are always allowed; this list only ever widens.
fn extra_allowed_hosts() -> Vec<String> {
    std::env::var("TOKENBUDDY_ALLOWED_HOSTS")
        .map(|v| {
            v.split(',')
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(|s| s.to_ascii_lowercase())
                .collect()
        })
        .unwrap_or_default()
}

/// Split a `Host`/`Origin` authority into (host, port). Bracketed IPv6 is
/// unwrapped; a bare IPv6 literal without brackets cannot appear in a Host
/// header, so `rsplit_once` on ':' is safe for everything else.
fn split_host_port(authority: &str) -> (&str, Option<u16>) {
    if let Some(rest) = authority.strip_prefix('[') {
        if let Some(end) = rest.find(']') {
            let after = &rest[end + 1..];
            let port = after.strip_prefix(':').and_then(|p| p.parse().ok());
            return (&rest[..end], port);
        }
    }
    match authority.rsplit_once(':') {
        Some((h, p)) if !p.is_empty() && p.chars().all(|c| c.is_ascii_digit()) => {
            (h, p.parse().ok())
        }
        _ => (authority, None),
    }
}

/// Is this host[:port] one the server answers on? The loopback names are
/// always allowed; a port must match the listener's when present (absent
/// port = default-port style, HTTP/1.0 clients).
fn host_allowed(hostport: &str, port: u16, extra: &[String]) -> bool {
    let lowered = hostport.trim().to_ascii_lowercase();
    if lowered.is_empty() {
        return false;
    }
    let (host, hport) = split_host_port(&lowered);
    if let Some(p) = hport {
        if p != port {
            return false;
        }
    }
    matches!(host, "127.0.0.1" | "localhost" | "::1") || extra.iter().any(|e| e == host)
}

/// Browsers attach `Origin` to every cross-site POST; `null` is what a
/// sandboxed or redirected context sends. Only our own http loopback origin
/// (or an explicitly allowed host) may mutate state.
fn origin_allowed(origin: &str, port: u16, extra: &[String]) -> bool {
    match origin.strip_prefix("http://") {
        Some(rest) => host_allowed(rest, port, extra),
        None => false,
    }
}

/// Case-insensitive header lookup (tiny_http's `equiv` only takes
/// `&'static str`, so the comparison is done by hand).
fn header_value<'a>(headers: &'a [Header], name: &str) -> Option<&'a str> {
    headers
        .iter()
        .find(|h| h.field.as_str().as_str().eq_ignore_ascii_case(name))
        .map(|h| h.value.as_str())
}

/// F1/F2 of the 2026-09-28 security audit. Two independent defenses:
///
/// * `Host` (every method) must be a loopback name on this port. A rebinding
///   attack resolves its own domain to 127.0.0.1, so the browser's Host
///   header carries the attacker's domain and is refused here — the response
///   stays unreadable to any other origin.
/// * `Origin`/`Sec-Fetch-Site` (POST only) kills drive-by CSRF: any web page
///   can *send* POSTs at 127.0.0.1 (WICG LNA: responses are blocked, the
///   request still lands), so the server itself must reject cross-origin
///   writes. Non-browser clients (curl, statusline scripts) send neither
///   header and pass untouched.
fn cross_origin_check(
    method: &str,
    headers: &[Header],
    port: u16,
    extra: &[String],
) -> Result<(), &'static str> {
    if let Some(h) = header_value(headers, "Host") {
        if !host_allowed(h, port, extra) {
            return Err("Host 不在允许列表（rebinding 防护）");
        }
    }
    if method != "POST" {
        return Ok(());
    }
    if let Some(o) = header_value(headers, "Origin") {
        if !origin_allowed(o, port, extra) {
            return Err("Origin 跨源（CSRF 防护）");
        }
        return Ok(());
    }
    if let Some(s) = header_value(headers, "Sec-Fetch-Site") {
        let s = s.trim().to_ascii_lowercase();
        if s == "cross-site" || s == "same-site" {
            return Err("Sec-Fetch-Site 跨站（CSRF 防护）");
        }
    }
    Ok(())
}

/// Constant-time-enough token comparison for a LAN tool: reject length
/// mismatch, then XOR-fold the bytes so timing does not leak the prefix.
fn tokens_equal(a: &str, b: &str) -> bool {
    let (a, b) = (a.as_bytes(), b.as_bytes());
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (x, y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
}

/// R3 (audit F2): when `TOKENBUDDY_TOKEN` is set, every request must present
/// it — `Authorization: Bearer …` for scripts, or `?token=…` for a browser
/// navigating to the page (a top-level navigation cannot carry headers; the
/// dashboard then propagates the token into its own API calls).
fn request_has_token(headers: &[Header], url: &str, expected: &str) -> bool {
    if let Some(auth) = header_value(headers, "Authorization") {
        let bearer = auth
            .strip_prefix("Bearer ")
            .or_else(|| auth.strip_prefix("bearer "));
        if let Some(bearer) = bearer {
            return tokens_equal(bearer.trim(), expected);
        }
    }
    if let Some(query) = url.split('?').nth(1) {
        for pair in query.split('&') {
            let mut kv = pair.splitn(2, '=');
            if kv.next() == Some("token") {
                if let Some(v) = kv.next() {
                    return tokens_equal(&percent_decode(v), expected);
                }
            }
        }
    }
    false
}

/// Resolve the listen address: `--addr` / `TOKENBUDDY_ADDR` (`ip:port`, the
/// port optional), default loopback on `port`. Opening the port to the
/// network requires `TOKENBUDDY_TOKEN` — the refusal happens here, at
/// startup, so a remote bind without a lock never comes up at all.
fn resolve_bind_addr(
    addr_flag: Option<&str>,
    port: u16,
    token_set: bool,
) -> Result<(std::net::IpAddr, u16)> {
    let text = match addr_flag {
        Some(a) => Some(a.to_string()),
        None => std::env::var("TOKENBUDDY_ADDR").ok(),
    };
    let (ip, p) = match text {
        Some(t) => {
            let trimmed = t.trim();
            // A bare IPv6 literal ("::1") parses directly; only fall back to
            // host:port splitting (which cannot handle a bracketless "::1")
            // when that fails.
            match trimmed.parse::<std::net::IpAddr>() {
                Ok(ip) => (ip, port),
                Err(_) => {
                    let (host, hport) = split_host_port(trimmed);
                    let ip: std::net::IpAddr = host.parse().map_err(|_| {
                        anyhow::anyhow!(
                            "无法解析监听地址「{t}」——形如 127.0.0.1:8080、0.0.0.0 或 ::1"
                        )
                    })?;
                    (ip, hport.unwrap_or(port))
                }
            }
        }
        None => (std::net::IpAddr::from([127, 0, 0, 1]), port),
    };
    if !ip.is_loopback() && !token_set {
        anyhow::bail!(
            "绑定非环回地址 {ip} 会把仪表盘开放到网络——必须先设置 \
             TOKENBUDDY_TOKEN(访问令牌)再启动"
        );
    }
    Ok((ip, p))
}

/// Every response carries the baseline hardening headers: no sniffing, no
/// referrer leak to whatever a page links out to. Framing is governed by CSP
/// `frame-ancestors` alone (X-Frame-Options has no allow-list form and would
/// veto the CSP): loopback origins may frame the dashboard — the DeepSeek
/// Harness plugin panel embeds it from its own localhost port — while any
/// non-loopback origin is still denied, so the clickjacking guard survives
/// for remote (0.0.0.0 + token) deployments.
fn with_security_headers(mut response: JsonResponse) -> JsonResponse {
    for (name, value) in [
        ("X-Content-Type-Options", "nosniff"),
        ("Referrer-Policy", "no-referrer"),
        (
            "Content-Security-Policy",
            "frame-ancestors 'self' http://127.0.0.1:* http://localhost:* http://[::1]:* dsh-app:",
        ),
    ] {
        response
            .add_header(Header::from_bytes(name, value).expect("static header should be valid"));
    }
    response
}

/// Errors go through serde rather than `format!` — DuckDB and IO messages
/// routinely contain double quotes, and interpolating one into a JSON string
/// literal produces a malformed body that the client reports as an opaque
/// parse failure, hiding the real cause.
fn error_response(e: &anyhow::Error) -> JsonResponse {
    // A caller mistake (bad params) is a 400 — a 500 there reads as "our
    // server broke", which is wrong and unactionable for API consumers
    // building watchdogs and bots (issue #1). Param helpers tag their errors
    // with `BadRequest` in the context chain.
    let code = if e.chain().any(|c| c.downcast_ref::<BadRequest>().is_some()) {
        400
    } else {
        500
    };
    let body = serde_json::json!({ "error": e.to_string() }).to_string();
    Response::from_string(body)
        .with_header(
            Header::from_bytes("Content-Type", "application/json")
                .expect("hardcoded header should be valid"),
        )
        .with_status_code(code)
}

/// `BadRequest` / `client_error` live in the lib so library-side validation
/// (artifact paths) can produce the same 400-vs-500 distinction. Re-exported
/// here so every existing `client_error(...)` call site keeps compiling.
use tokenbuddy::{client_error, BadRequest};

/// Endpoints that ignore `days`, each with the *actual* way to filter time
/// there (issue #46): one shared advice line used to point every endpoint at
/// `timeRange`, but 6 of these never read it — the 400 sent clients from one
/// invalid parameter straight into another silent no-op. The router turns
/// any `?days=` on these into a 400 before dispatch.
const DAYS_UNSUPPORTED: &[(&str, &str)] = &[
    (
        "/api/summary",
        "请用 timeRange（all|today|Nd，N 为 1–365 整数）",
    ),
    (
        "/api/timeline",
        "请用 timeRange（all|today|Nd，N 为 1–365 整数）",
    ),
    (
        "/api/metrics",
        "请用 timeRange（all|today|Nd，N 为 1–365 整数）",
    ),
    (
        "/api/heatmap",
        "请用 timeRange（all|today|Nd，N 为 1–365 整数）",
    ),
    (
        "/api/insights",
        "请用 timeRange（all|today|Nd，N 为 1–365 整数）",
    ),
    (
        "/api/models",
        "请用 timeRange（all|today|Nd，N 为 1–365 整数）",
    ),
    (
        "/api/pivot",
        "本端点的时间过滤是 start/end（epoch 秒），不支持 days/timeRange",
    ),
    (
        "/api/anomalies",
        "本端点不接受任何时间过滤参数（审计窗固定）",
    ),
    (
        "/api/windows",
        "本端点不接受任何时间过滤参数（固定 5h 窗口 + 28 天参考）",
    ),
    (
        "/api/forecast",
        "本端点不接受任何时间过滤参数（固定本周 + 前 28 天）",
    ),
    (
        "/api/brief",
        "本端点不接受任何时间过滤参数（固定今日 + 近 7 天）",
    ),
    ("/api/context-health", "本端点不接受任何时间过滤参数"),
    (
        "/api/fleet/summary",
        "请用 timeRange（all|today|Nd，N 为 1–365 整数）",
    ),
    (
        "/api/fleet/metrics",
        "请用 timeRange（all|today|Nd，N 为 1–365 整数）",
    ),
    (
        "/api/fleet/models",
        "请用 timeRange（all|today|Nd，N 为 1–365 整数）",
    ),
    ("/api/fleet/hosts", "本端点不接受时间过滤参数"),
    ("/api/fleet/quota", "本端点不接受时间过滤参数"),
    (
        "/api/reviews",
        "本端点不接受 days——复盘按已封口的日/周/月成篇，请用 kind（daily|weekly|monthly）+ limit（1–52，默认 7）",
    ),
];

/// Route-arm matching for fixed endpoints: the path segment must equal
/// `endpoint` exactly; a query string (`?a=b`) still counts. Prefix arms
/// (`starts_with`) used to let `/api/status/extra` fall into the status
/// handler and answer 200 with the full body — a typo'd URL looked like
/// real data, proxies cached it, and debugging by 4xx was impossible
/// (issue #30 Bug 4).
/// Issue #43: a session with no activity for this many days and no
/// `ended_at` is a zombie — counted in `/api/insights.stale_sessions` and
/// listed by `tokenbuddy sessions --stale`.
const STALE_IDLE_DAYS: i64 = 14;

fn route_is(path: &str, endpoint: &str) -> bool {
    match path.split_once('?') {
        Some((segment, _)) => segment == endpoint,
        None => path == endpoint,
    }
}

/// The one 404 every unmatched path gets. Points at `/api/docs` — the
/// machine-readable index — rather than `/api/`, which returns JSON a
/// human skimming for "what did I mistype" can't read (issue #30 Bug 6).
fn not_found_message(path: &str) -> String {
    format!("端点不存在：{path}（GET /api/docs 查看全部端点）")
}

fn not_found_response(path: &str) -> JsonResponse {
    let body = serde_json::json!({ "error": not_found_message(path) }).to_string();
    Response::from_string(body)
        .with_header(
            Header::from_bytes("Content-Type", "application/json")
                .expect("hardcoded header should be valid"),
        )
        .with_status_code(404)
}

/// Endpoints documented as timeRange-only (summary, timeline) refuse a
/// passed `days` outright with a 400 instead of silently ignoring it — a
/// silent no-op reads as "this IS the days-filtered result" (issue #12
/// Bug 1, a regression of the issue #1 family).
/// 三张时间参数表共用一条判定（#96）：**键存在即拒绝**，400 + 指路文案。
/// `fallback` 是端点不在表里时的兜底文案；`None` 表示「不在表里 = 放行」
/// （timeRange 两族只在表内端点上生效，免得误伤没进表的路径）。
fn reject_time_param(
    path: &str,
    key: &str,
    table: &[(&str, &str)],
    fallback: Option<&str>,
) -> Result<()> {
    reject_time_param_disp(path, key, key, table, fallback)
}

/// `display` 是报错文案里的参数名(保留 timeRange 的驼峰原样);`key` 是
/// 归一小写后的查找键(#135)。
fn reject_time_param_disp(
    path: &str,
    key: &str,
    display: &str,
    table: &[(&str, &str)],
    fallback: Option<&str>,
) -> Result<()> {
    if !parse_params(path).contains_key(key) {
        return Ok(());
    }
    let segment = path.split('?').next().unwrap_or(path);
    let advice = table
        .iter()
        .find(|(p, _)| *p == segment)
        .map(|(_, a)| *a)
        .or(fallback);
    match advice {
        Some(a) => Err(client_error(format!("该端点不接受 {display} 参数，{a}"))),
        None => Ok(()),
    }
}

fn reject_unsupported_days(path: &str) -> Result<()> {
    reject_time_param(
        path,
        "days",
        DAYS_UNSUPPORTED,
        Some("请用 timeRange（all|today|Nd，N 为 1–365 整数）"),
    )
}

/// 审计/固定窗端点(#83):400 文案亲口承诺「不接受任何时间过滤参数」,
/// 代码里却没有任何 timeRange 闸门,传什么都 200 且与不带参逐字节相同
/// ——比 #46 更硬的新问题:#46 只改了文案没补闸门。这 8 个端点对
/// timeRange 的 4 种形态(合法值/空串/空白/非法值)一律 400。
const TIME_UNSUPPORTED: &[(&str, &str)] = &[
    ("/api/anomalies", "审计窗固定"),
    ("/api/windows", "固定 5h 窗口 + 28 天参考"),
    ("/api/forecast", "固定本周 + 前 28 天"),
    ("/api/brief", "固定今日 + 近 7 天"),
    ("/api/context-health", "只看最近一次上报"),
    ("/api/fleet/hosts", "无时间维度"),
    ("/api/fleet/quota", "无时间维度"),
    (
        "/api/pivot",
        "本端点的时间过滤是 start/end（epoch 秒），不支持 days/timeRange",
    ),
    (
        "/api/reviews",
        "复盘按已封口的日/周/月成篇，窗口由 kind（daily|weekly|monthly）决定",
    ),
];

fn reject_unsupported_timerange(path: &str) -> Result<()> {
    reject_time_param_disp(path, "timerange", "timeRange", TIME_UNSUPPORTED, None)
}

/// issue #96：第三类端点——**有时间维度，但旋钮叫 days**。
/// #83/#87/#88 治的两族是「没有时间维度」（TIME_UNSUPPORTED）与「旋钮叫
/// timeRange」（DAYS_UNSUPPORTED）；这一族从一开始就不在任何表里：传
/// timeRange 不报错，按默认值作答——问 30 天答 7 天，200 且无任何提示
/// （digest 两种写法相差 18.6 倍 token）。
/// 触发路径是 API 自己教的：每个拒收 days 的地方都让客户端改用 timeRange，
/// 客户端把这条规则推广过来，就拿到静默错误的结果。显式 400 + 指路，
/// 比静默失真便宜（#86 的同款结论：宁可让拼错被发现）。
const DAYS_NATIVE: &[(&str, &str)] = &[
    ("/api/digest", "本端点的时间窗口用 days（1–365）"),
    ("/api/active-time", "本端点的时间窗口用 days（1–365）"),
    ("/api/artifacts", "本端点的时间窗口用 days（1–365）"),
    ("/api/artifact", "本端点的时间窗口用 days（1–365）"),
    ("/api/artifact/open", "本端点的时间窗口用 days（1–365）"),
    ("/api/work-receipts", "本端点的时间窗口用 days（1–365）"),
    (
        "/api/context/search",
        "本端点的时间窗口用 days（1–365），URL 参数与 q 内联 days: 同义",
    ),
];

fn reject_unsupported_timerange_days_native(path: &str) -> Result<()> {
    reject_time_param_disp(path, "timerange", "timeRange", DAYS_NATIVE, None)
}

/// #36/#51/#66/#78 共用的空值纪律:`key=` 与缺参同形曾让「拼错参数名」
/// 静默退化为默认值;纯空白值(`project=%20`)是同一病——曾被当成字面量
/// 真去过滤,静默返回空结果集,调用方无法区分「没说过」与「拼错」。
/// handlers 不走 `filters_from` 时用这个挡住各自的字符串键。
fn reject_empty_str_params(params: &HashMap<String, String>, keys: &[&str]) -> Result<()> {
    for key in keys {
        let blank = params
            .get(*key)
            .map(|v| v.trim().is_empty())
            .unwrap_or(false);
        if blank {
            return Err(client_error(format!(
                "参数 {key} 的值不能为空或纯空白：省略该参数即为不过滤"
            )));
        }
    }
    Ok(())
}

/// Parse a request's query string into decoded key/value pairs.
///
/// The dashboard builds queries with `URLSearchParams`, so a model name like
/// `Qwen/Qwen3-Coder-480B` arrives as `Qwen%2FQwen3-Coder-480B` and a
/// WorkBuddy composite `a+b` as `a%2Bb`. Handing the raw text to the
/// `model LIKE` filter would match nothing for exactly the names users paste
/// into the box, so values are decoded here.
/// `GET /api/docs` — the machine-readable API index (issue #1 bug 3: the
/// endpoint list used to live only in this file's match arms). Keep in step
/// with the routes below; params shown are the documented ones.
fn api_endpoints() -> serde_json::Value {
    let e = |method: &str, path: &str, desc: &str| serde_json::json!({ "method": method, "path": path, "desc": desc });
    serde_json::json!([
        e("GET", "/", "仪表盘（单个内嵌 HTML）"),
        e("GET", "/api/health", "存活探针：不触数据层，看门狗用"),
        e("GET", "/api/docs", "本索引"),
        e("GET", "/api/sources", &format!("全部合法 source id（所有 ?source= 端点的白名单）：{}", tokenbuddy::SOURCE_NAMES.join("|"))),
        e("GET", "/api/skill", "内嵌 tokenbuddy-analyze SKILL.md(markdown + 安装位置),仪表盘 Skills 面板用"),
        e("GET", "/api/artifacts?days=30", "近 N 天 agent 收据证明编辑过的 md/html 产物清单(days: 1–365,默认 30)。#59:行带 project/project_raw(账本「会话→工程」join,取最后触碰会话的工程),facets(projects/kinds/total/missing)在封顶前全窗口上算,列表仍 300 封顶,missing 沉底；不收 timeRange(#96)"),
        e("GET", "/api/artifact?path=<whitelisted_path>&days=30", "读一个产物做页内预览(注:带 <…> 占位符的行需替换真实值,不可逐字执行)。只接受清单内的路径;html 只返回 renderable=false,内容不经服务端；不收 timeRange(#96)"),
        e("POST", "/api/artifact/open?path=<whitelisted_path>&days=30", "用系统默认程序打开一个产物(html 的唯一查看路径;argv 传参,不拼 shell);不收 timeRange(#96)"),
        e("POST", "/api/sync?mode=incremental", "导入新日志记录，刷新统计（mode 另有 full=全量重推导）"),
        e("GET", "/api/summary?timeRange=30d", "总量 + 按来源/模型汇总（可选 source=/model= 精确名；timeRange: all|today|Nd，N 为 1–365；传 days 返 400）"),
        e("GET", "/api/timeline?timeRange=30d&mode=daily", "分桶用量（mode: daily|hourly|weekly|monthly；可选 source=/model=；timeRange: all|today|Nd；days 参数不接受，返 400）"),
        e("GET", "/api/metrics?timeRange=30d", "逐请求指标聚合（耗时/缓存/TTFT；可选 source=/model=）"),
        e("GET", "/api/heatmap?mode=model_x_source&metric=requests&timeRange=30d", "热力图矩阵（mode: model_x_source|model_x_day；metric: total_tokens|requests|avg_duration_ms）"),
        e("GET", "/api/models?timeRange=30d", "模型对比表（可选 source=/model=）"),
        e("GET", "/api/digest?days=7", "本期 vs 上期（days: 1–365；不收 timeRange(#96)）"),
        e("GET", "/api/insights?limit=20&timeRange=30d", "深度分析（limit: 1–100；可选 source=/model=）"),
        e("GET", "/api/brief", "statusline 用：今日 + 近 7 天一行小 JSON"),
        e("GET", "/api/reviews?kind=daily&limit=7", "复盘收件箱：已封口周期的复盘按期倒序（kind: daily|weekly|monthly，limit 1–52，默认 7）。固定模板、规则算出、零模型调用；产物 ~/.tokenbuddy/reviews/<kind>/<key>.md，后台 5 分钟巡检跨 CN 午夜自动补齐（日=昨天，周=上一个完整周/月），只读不渲染不采集；gaps 如实报出没有复盘的期数"),
        e("GET", "/api/windows", "5 小时窗口分段事实 + 28 天 P90 自参考"),
        e("GET", "/api/quota", "套餐余量快照(Codex rollout 零外呼实时读 + 命令采集器最近一次结果)"),
        e("GET", "/api/quota/config", "读 quota.json 配置(parsers + sources 名册 + disabled_sources 停用开关)"),
        e("POST", "/api/quota/config", "校验并原子写 quota.json(0600;disabled_sources 停用源,下次 sync 生效)"),
        e("POST", "/api/quota/refresh", "显式运行 quota.json 里的命令采集器并落盘(不配置则无进程可跑)"),
        e("GET", "/api/update", "自升级状态:当前版本/部署方式(github|git)/配置/最近一次检查结果(纯本地读,零网络)"),
        e("POST", "/api/update/check", "立即检查更新(GitHub release 或 git fetch;默认关闭,须 update.json enabled=true)"),
        e("POST", "/api/update/install", "一键升级:下载+校验+换二进制+重启,失败自动回滚 .bak;仅显式触发,没有后台自动装(github 静默升级须显式开 auto_install)"),
        e("POST", "/api/update/config", "写 update.json(0600):enabled/auto_install/interval_hours(1–168)/mode(auto|github|git)"),
        e("GET", "/api/anomalies", "日用量异常（审计窗内建 56 天，不接受参数）"),
        e("GET", "/api/pivot", "项目 × 模型透视（可选 start/end: epoch 秒）"),
        e("GET", "/api/active-time?days=7", "投入时长:按日活跃小时+按来源/项目拆分(days: 1–365;15 分钟间隔会话化,日合计为真实墙钟时间;不收 timeRange(#96))"),
        e("GET", "/api/context-health", "各来源最近一次上下文水位(>75% 建议收尾或重启会话);仅统计来源上报了水位的请求"),
        e("GET", "/api/forecast", "周终外推:本自然周(周一起,UTC+8)至今用量,按前 28 天中位日节奏与本期实际日均两种口径预计周末总量"),
        e("GET", "/api/work-receipts?days=7", "工作收据(三源):每会话改动的文件/命令数/测试数,来自 ZCode part 表/Claude transcript/OpenCode session_message 的 tool 块;rework_top 为跨会话返工热点(≥2 会话编辑同一文件);不收 timeRange(#96)"),
        e("GET", "/api/context/search?q=TokenBuddy&limit=10&days=30", "全文搜索（limit: 1–100，offset: 0–10000，days: 1–365；q 另支持 source: project: session: role: days: exclude_session: -排除 \"短语\" 语法）。#60:语料含 source=artifact 的产物正文(收据白名单内 md/html,单文件 2MiB 上限);artifact 命中的 days 语义=文件 mtime,其余=对话时间戳;不收 timeRange(#96)"),
        e("GET", "/api/context/session?doc_id=<indexed_doc_id>&around=10", "命中处的上下文会话(注:带 <…> 占位符的行需替换真实值,不可逐字执行)（doc_id，或 source+session_id 二选一；offset+limit 显式翻页，页带 has_more/next_offset/has_prev/prev_offset）"),
        e("GET", "/api/context/stats", "索引构建状态 + 语料规模"),
        e("POST", "/api/context/click?doc_id=<indexed_doc_id>", "记录搜索结果点击（排序反馈;<…> 占位需替换真实值,不可逐字执行）"),
        e("GET", "/api/context/quality", "搜索质量报告"),
        e("POST", "/api/context/rebuild", "强制全量重建索引"),
        e("GET", "/api/status", "行数/上次同步/各采集器状态"),
        e("GET", "/api/fleet/config", "读 Fleet 配置（secret_key 掩码）"),
        e("POST", "/api/fleet/config", "写 fleet.toml（0600）"),
        e("POST", "/api/fleet/push", "本地同步后整文件推送到 Fleet bucket"),
        e("POST", "/api/fleet/pull", "拉取全部主机 parquet（etag 增量）"),
        e("GET", "/api/fleet/hosts", "Fleet 可用主机列表"),
        e("GET", "/api/fleet/quota", "Fleet 各主机套餐余量(fleet-sync 拉回的 quota.json;本机未经推送的看不到)"),
        e("GET", "/api/fleet/summary?timeRange=30d", "Fleet 总账 + 各机明细（可选 source=/model=/host=/exclude_hosts=）"),
        e("GET", "/api/fleet/metrics?timeRange=30d", "按主机分维的耗时/缓存面板（旋钮同 /api/metrics：timeRange；可选 host=/exclude_hosts=）"),
        e("GET", "/api/fleet/models?timeRange=30d", "跨主机的模型对比（旋钮同 /api/models：timeRange；可选 host=/exclude_hosts=）"),
        e("GET", "/api/gateway", "网关状态(开关/监听/providers+健康/combos/客户端密钥掩码/实时计数/账本行数/今日与5h窗口用量;config_error 与 start_error 显式带回;密钥明文永不回读)"),
        e("GET", "/api/gateway/models", "网关可接模型目录(按上游列,标注来自配置还是上游实时 /models;显式调用才出网)"),
        e("POST", "/api/gateway/toggle", "启停网关并持久化 {\"enabled\":true|false}(停止=释放监听线程与连接;坏 gateway.json 先隔离再从默认出发)"),
        e("POST", "/api/gateway/provider", "新增或原地替换上游:Provider 字段 + 可选 \"key\" 明文(给了就落 key_file,0600)。如 {\"id\":\"minimax\",\"protocol\":\"openai\",\"base_url\":\"https://api.minimaxi.com/v1\",\"key_file\":\"keys/mm.key\",\"key\":\"sk-..\",\"models\":[\"MiniMax-M3.1-Flash-Preview\"]}"),
        e("POST", "/api/gateway/provider/remove", "删除上游 {\"id\":\"..\"}(被 combo 引用时 400)"),
        e("POST", "/api/gateway/combo", "新增或原地替换回退链 {\"id\":\"default\",\"chain\":[\"p1\",\"p2\"]}(顺序即优先级)"),
        e("POST", "/api/gateway/combo/remove", "删除回退链 {\"id\":\"..\"}"),
        e("POST", "/api/gateway/check", "立即探活全部 provider(GET 各自 /models;401=auth_failed)"),
        e("POST", "/api/gateway/key", "签发网关客户端密钥 {\"label\":\"工具名\"}(明文只返回这一次)"),
        e("POST", "/api/gateway/key/remove", "吊销网关客户端密钥 {\"label\":\"工具名\"}")
    ])
}

fn parse_params(path: &str) -> HashMap<String, String> {
    path.split('?')
        .nth(1)
        .unwrap_or("")
        .split('&')
        .filter(|s| !s.is_empty())
        .filter_map(|s| {
            // splitn keeps an '=' that belongs to the value instead of
            // truncating the pair at the first one.
            let mut parts = s.splitn(2, '=');
            Some((percent_decode(parts.next()?), percent_decode(parts.next()?)))
        })
        // issue #135:键名归一小写——此前键原样入库,?DAYS=7/?SOURCE=bogus/
        // ?LIMIT=999 全部静默绕过 400 闸门、过滤静默丢弃(口径错 2.6×–200×)。
        // 值侧 #30 起就大小写不敏感,键侧同一条纪律;所有取值键统一小写
        // (timeRange 的取值点同步改 "timerange")。
        .map(|(k, v)| (k.to_ascii_lowercase(), v))
        .collect()
}

/// Strict integer params: "absent" and "malformed" must stay distinct — a
/// silently-ignored `days=abc` answers a different question than the caller
/// asked (issue #1) and is invisible from the response. Absent → None;
/// present but unparseable → 400 via the route's error path.
fn param_i64(params: &HashMap<String, String>, name: &str) -> Result<Option<i64>> {
    // issue #51：#36 的空串纪律必须覆盖数值参数链——`days=`/`limit=` 曾与
    // 缺参完全同形地静默退化，调用方拼错参数名拿到的"默认值账单"与真窗口
    // 不可区分。dashboard 已在 filterParams 里省略空值（#36），这里判死
    // 不再伤前端。
    let raw = match params.get(name).map(|s| s.trim()) {
        None => return Ok(None),
        Some("") => {
            return Err(client_error(format!(
                "参数 {name} 的值不能为空串：省略该参数即为缺省"
            )))
        }
        Some(s) => s,
    };
    raw.parse::<i64>()
        .map(Some)
        .map_err(|_| client_error(format!("参数 {name} 必须是整数，得到 “{raw}”")))
}

fn param_usize(params: &HashMap<String, String>, name: &str) -> Result<Option<usize>> {
    let raw = match params.get(name).map(|s| s.trim()) {
        None => return Ok(None),
        Some("") => {
            return Err(client_error(format!(
                "参数 {name} 的值不能为空串：省略该参数即为缺省"
            )))
        }
        Some(s) => s,
    };
    raw.parse::<usize>()
        .map(Some)
        .map_err(|_| client_error(format!("参数 {name} 必须是非负整数，得到 “{raw}”")))
}

/// The common `days` window: 1–365, absent → None. Out of range is a caller
/// mistake (days=0 means "today" in some APIs and "everything" in others),
/// so it fails loudly instead of clamping to a guess.
fn days_param(params: &HashMap<String, String>) -> Result<Option<i64>> {
    match param_i64(params, "days")? {
        None => Ok(None),
        Some(d) if (1..=365).contains(&d) => Ok(Some(d)),
        Some(d) => Err(client_error(format!("参数 days 超出范围（1–365）：{d}"))),
    }
}

fn limit_param(params: &HashMap<String, String>, default: usize, max: usize) -> Result<usize> {
    match param_usize(params, "limit")? {
        None => Ok(default),
        Some(l) if (1..=max).contains(&l) => Ok(l),
        Some(l) => Err(client_error(format!("参数 limit 超出范围（1–{max}）：{l}"))),
    }
}

/// Decode `%XX` escapes and turn `+` back into a space, per
/// `application/x-www-form-urlencoded`. Decoding works on bytes so multi-byte
/// UTF-8 (a `混元` filter, say) survives intact.
fn percent_decode(s: &str) -> String {
    let b = s.as_bytes();
    let mut out: Vec<u8> = Vec::with_capacity(b.len());
    let mut i = 0;
    while i < b.len() {
        match b[i] {
            b'%' if i + 2 < b.len() => match (hex_val(b[i + 1]), hex_val(b[i + 2])) {
                (Some(hi), Some(lo)) => {
                    out.push(hi * 16 + lo);
                    i += 3;
                }
                // A truncated or non-hex escape is passed through verbatim.
                _ => {
                    out.push(b[i]);
                    i += 1;
                }
            },
            b'+' => {
                out.push(b' ');
                i += 1;
            }
            c => {
                out.push(c);
                i += 1;
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn hex_val(c: u8) -> Option<u8> {
    match c {
        b'0'..=b'9' => Some(c - b'0'),
        b'a'..=b'f' => Some(c - b'a' + 10),
        b'A'..=b'F' => Some(c - b'A' + 10),
        _ => None,
    }
}

/// Command-line surface, hand-rolled: a flag parser is not worth a
/// dependency in a binary whose selling point is 4 MB and nothing else.
struct Options {
    port: u16,
    /// Open the dashboard in the default browser once the listener is up.
    open_browser: bool,
}

const DEFAULT_PORT: u16 = 8080;

fn usage() -> String {
    format!(
        "TokenBuddy {} — 本地 AI 编程工具的 token 账单与对话检索\n\
         \n\
         用法：\n\
         \x20 tokenbuddy [serve]        启动本地服务（默认 127.0.0.1:{DEFAULT_PORT}）\n\
         \x20 tokenbuddy status         在终端打印一行当前状态\n\
         \x20 tokenbuddy doctor [--json]  逐源体检:日志在哪/可读吗/为什么没统计到\n\
         \x20 tokenbuddy quota [--refresh] [--json]  套餐余量(--refresh 才会运行 quota.json 里的命令采集器)\n\
         \x20 tokenbuddy statusline        Claude Code statusline:stdin JSON → 一行 enriched 状态\n\\
         \x20 tokenbuddy today            一行今日/7日用量(statusline 用)\n\
         \x20 tokenbuddy sessions [--days N] [--top N] [--json]  最近会话清单(分型/跨度/来源)\n\
         \x20 tokenbuddy catpaw --command <取数命令> --account <账号>  拉妙手 CatPaw 按天总量(只落差量;命令负责取数)\n\
         \x20 tokenbuddy report [--days N] [--json]  markdown 日报/周报(stdout;--json 给脚本)\n\
         \x20 tokenbuddy export [--out 目录]   导出全部数据(带 sha256 清单)\n\
         \x20 tokenbuddy import 目录 [--force] 导入导出目录(覆盖现有账本)\n\
         \x20 tokenbuddy mcp             MCP server(stdio)——让 coding agent 直接查账/搜会话\n\
         \x20 tokenbuddy gateway          网关:status | on | off | detect | provider add/remove/set-key <id> | combo add/remove <id> | probe | key add/list/remove <标签> | setup <工具> | restore <工具>\n\
         \x20 tokenbuddy push           同步本地数据并推送到 Fleet\n\
         \x20 tokenbuddy fleet-sync    拉取全部主机的 Fleet 数据\n\
         \x20 tokenbuddy update [--check|--install]  检查更新/一键升级(默认关闭不外呼;面板 ⬆ 或 update.json 可启用自动检查)\n\
         \n\
         选项：\n\
         \x20 --port <端口>     监听端口，默认 {DEFAULT_PORT}（也可用环境变量 TOKENBUDDY_PORT）\n\
         \x20 --addr <ip:端口>  监听地址（也可用 TOKENBUDDY_ADDR）；非环回地址必须先设 TOKENBUDDY_TOKEN\n\
         \x20 --no-open         启动后不自动打开浏览器（也可用 TOKENBUDDY_NO_OPEN=1）\n\
         \x20 -h, --help        显示本帮助\n\
         \x20 -V, --version     显示版本号",
        env!("CARGO_PKG_VERSION")
    )
}

/// True when stdout is a terminal. A service manager (launchd, systemd)
/// redirects it to a file, and popping a browser window on every restart is
/// exactly the kind of surprise a background service must not spring.
fn stdout_is_terminal() -> bool {
    unsafe { libc::isatty(1) == 1 }
}

/// Environment first, explicit flag wins. Returns `Err` with the offending
/// text so `--port abc` says what is wrong instead of silently using 8080.
fn resolve_port(flag: Option<&str>) -> anyhow::Result<u16> {
    let raw = match flag {
        Some(v) => Some(v.to_string()),
        None => std::env::var("TOKENBUDDY_PORT").ok(),
    };
    match raw {
        None => Ok(DEFAULT_PORT),
        Some(v) => {
            let n: u16 = v
                .trim()
                .parse()
                .map_err(|_| anyhow::anyhow!("端口必须是 1-65535 之间的整数，收到的是「{v}」"))?;
            anyhow::ensure!(n > 0, "端口必须是 1-65535 之间的整数，收到的是「{v}」");
            Ok(n)
        }
    }
}

fn browser_should_open(no_open_flag: bool) -> bool {
    if no_open_flag {
        return false;
    }
    if std::env::var("TOKENBUDDY_NO_OPEN")
        .map(|v| !v.is_empty() && v != "0")
        .unwrap_or(false)
    {
        return false;
    }
    stdout_is_terminal()
}

/// Fire the platform's default browser at `url`, detached. A launcher that
/// is missing or refuses is not worth reporting: the address is on stdout.
fn open_browser(url: String) {
    std::thread::spawn(move || {
        // Long enough for the listener to accept, short enough that the user
        // does not think the launch failed.
        std::thread::sleep(std::time::Duration::from_millis(400));
        let opener = if cfg!(target_os = "macos") {
            "open"
        } else {
            "xdg-open"
        };
        let _ = std::process::Command::new(opener)
            .arg(&url)
            .stdout(std::process::Stdio::null())
            .stderr(std::process::Stdio::null())
            .spawn();
    });
}

fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let mut port_flag: Option<String> = None;
    let mut addr_flag: Option<String> = None;
    let mut no_open = false;
    let mut positional: Vec<String> = Vec::new();
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "-h" | "--help" => {
                println!("{}", usage());
                return Ok(());
            }
            "-V" | "--version" => {
                println!("tokenbuddy {}", env!("CARGO_PKG_VERSION"));
                return Ok(());
            }
            "--port" => {
                i += 1;
                let v = args
                    .get(i)
                    .ok_or_else(|| anyhow::anyhow!("--port 后面需要端口号"))?;
                port_flag = Some(v.clone());
            }
            "--addr" => {
                i += 1;
                let v = args
                    .get(i)
                    .ok_or_else(|| anyhow::anyhow!("--addr 后面需要 ip:端口"))?;
                addr_flag = Some(v.clone());
            }
            "--no-open" => no_open = true,
            other if other.starts_with("--port=") => {
                port_flag = Some(other.trim_start_matches("--port=").to_string());
            }
            other if other.starts_with("--addr=") => {
                addr_flag = Some(other.trim_start_matches("--addr=").to_string());
            }
            other => positional.push(other.to_string()),
        }
        i += 1;
    }

    let options = Options {
        port: resolve_port(port_flag.as_deref())?,
        open_browser: browser_should_open(no_open),
    };

    match positional.first().map(String::as_str) {
        None | Some("serve") => {}
        Some("push") => return cmd_push(),
        Some("fleet-sync") => return cmd_fleet_sync(),
        Some("status") => return cmd_status(),
        Some("today") => return cmd_today(),
        Some("export") => {
            let out = positional
                .iter()
                .position(|a| a == "--out")
                .and_then(|i| positional.get(i + 1))
                .map(PathBuf::from)
                .unwrap_or_else(default_export_dir);
            return cmd_export(&out);
        }
        Some("import") => {
            let dir = positional
                .iter()
                .find(|a| !a.starts_with("--"))
                .map(PathBuf::from)
                .ok_or_else(|| anyhow::anyhow!("import 需要导出目录路径"))?;
            let force = positional.iter().any(|a| a == "--force");
            return cmd_import(&dir, force);
        }
        Some("report") => {
            let mut days = 1i64;
            if let Some(i) = positional.iter().position(|a| a == "--days") {
                let v = positional
                    .get(i + 1)
                    .ok_or_else(|| anyhow::anyhow!("--days 后面需要天数"))?;
                days = v.parse()?;
                // issue #213:与 REST/MCP 同一条 1–365 闸门——CLI 两侧曾不设防,
                // days=500 让日轴在 366 条上限处断裂,days=1000 更出鬼桶。
                if !(1..=365).contains(&days) {
                    return Err(anyhow::anyhow!(
                        "--days 必须在 1–365 内(与 REST/MCP 同闸门),得到 {days}"
                    ));
                }
            }
            let json = positional.iter().any(|a| a == "--json");
            return cmd_report(days, json);
        }
        Some("mcp") => return tokenbuddy::mcp::run(),
        Some("update") => return cmd_update(&positional[1..]),
        Some("gateway") => return cmd_gateway(&positional[1..]),
        Some("doctor") => {
            let json = positional.iter().any(|a| a == "--json");
            return cmd_doctor(json);
        }
        Some("statusline") => return cmd_statusline(),
        Some("sessions") => {
            let mut days = 7i64;
            if let Some(i) = positional.iter().position(|a| a == "--days") {
                let v = positional
                    .get(i + 1)
                    .ok_or_else(|| anyhow::anyhow!("--days 后面需要天数"))?;
                days = v.parse()?;
                // issue #213:同 report,1–365 闸门
                if !(1..=365).contains(&days) {
                    return Err(anyhow::anyhow!(
                        "--days 必须在 1–365 内(与 REST/MCP 同闸门),得到 {days}"
                    ));
                }
            }
            let mut top = 15usize;
            if let Some(i) = positional.iter().position(|a| a == "--top") {
                let v = positional
                    .get(i + 1)
                    .ok_or_else(|| anyhow::anyhow!("--top 后面需要条数"))?;
                top = v.parse()?;
            }
            let json = positional.iter().any(|a| a == "--json");
            let stale = positional.iter().any(|a| a == "--stale");
            let prune = positional.iter().any(|a| a == "--prune-stale");
            let dry_run = positional.iter().any(|a| a == "--dry-run");
            if stale || prune {
                return cmd_sessions_stale(prune, dry_run);
            }
            return cmd_sessions(days, top, json);
        }
        Some("catpaw") => return cmd_catpaw(&positional[1..]),
        Some("quota") => {
            let refresh = positional.iter().any(|a| a == "--refresh");
            let json = positional.iter().any(|a| a == "--json");
            return cmd_quota(refresh, json);
        }
        Some(arg) => {
            eprintln!("未知参数：{arg}\n\n{}", usage());
            std::process::exit(2);
        }
    }

    // R3: a remote bind refuses to come up without a token (audit F2) —
    // the lock is checked before the port ever opens.
    let token = std::env::var("TOKENBUDDY_TOKEN")
        .ok()
        .filter(|t| !t.is_empty());
    let (bind_ip, port) = resolve_bind_addr(addr_flag.as_deref(), options.port, token.is_some())?;
    let bind_is_loopback = bind_ip.is_loopback();

    let store = Arc::new(Store::open()?);
    // Held for the whole of any write: incremental sync, full rebuild and
    // Fleet push all rewrite the same parquet, and two of them at once would
    // interleave read-modify-write over the same rows.
    let write_lock = Arc::new(std::sync::Mutex::new(()));
    let addr = format!("{bind_ip}:{port}");
    let server = Arc::new(Server::http(&addr).map_err(|e| {
        // tiny_http hands back a boxed error, so the errno has to be read off
        // the text: EADDRINUSE is 48 on macOS and 98 on Linux, and the English
        // string is the one spelling both agree on. On this port the cause is
        // almost always a second instance, which is a message worth getting
        // right — it is also the first thing a user hits on a second launch.
        let text = e.to_string();
        let in_use = text.contains("Address already in use")
            || text.contains("os error 48")
            || text.contains("os error 98");
        if in_use {
            anyhow::anyhow!(
                "端口 {} 已被占用——多半是 TokenBuddy 已经在运行，直接打开 \
                 http://127.0.0.1:{} 即可；换端口用 --port <端口>",
                port,
                port
            )
        } else {
            anyhow::anyhow!("无法监听 {addr}：{text}")
        }
    })?);

    // Advertise the bound address so scripts and harness plugins can discover
    // the actual port without assuming the default (the plugin used to hardcode
    // 8080 and go dark on --port instances). Best-effort: its absence only
    // costs auto-discovery, and a stale file is rejected by the /api probe.
    let _ = std::fs::write(
        tokenbuddy::data_dir().join("server.json"),
        format!(
            "{{\"port\":{port},\"pid\":{},\"started_at\":{}}}\n",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::SystemTime::UNIX_EPOCH)
                .map(|d| d.as_secs())
                .unwrap_or_default(),
        ),
    );

    // issue #56:把监听端口交给升级模块(runner 兜底重启按端口找旧进程),
    // 后台检查线程自转——update.json 未启用时它 5 分钟醒一次看配置,零外呼。
    tokenbuddy::update::set_serve_port(port);
    {
        std::thread::spawn(tokenbuddy::update::background_loop);
    }

    // R104: the search index builds itself — once in the background at
    // startup, and again after every successful sync — so opening search is
    // instant instead of "indexing…". The 15-idle-minute unload below still
    // hands the memory back, and the post-sync warm runs detached: a sync
    // made for the numbers never blocks on the corpus.
    let context = Arc::new(ContextHandle::new(
        tokenbuddy::data_dir().join("context.parquet"),
    ));
    context.warm_if_needed();
    {
        let ctx = Arc::clone(&context);
        std::thread::spawn(move || loop {
            std::thread::sleep(std::time::Duration::from_secs(60));
            ctx.unload_if_idle();
        });
    }

    // R109 — the daily review lands on its own, not when someone clicks sync.
    // The ticker wakes every 5 minutes, checks whether yesterday's report is
    // missing (or behind a late sync) and produces it if so; a machine that
    // was asleep catches up on the first tick after it wakes. The work is a
    // stat plus, when it is actually due, one render of aggregates already in
    // the ledger — no collector is spawned, so an idle day costs a sleeping
    // thread and two stat calls, not a walk of twenty log trees.
    {
        let store = Arc::clone(&store);
        std::thread::spawn(move || loop {
            std::thread::sleep(std::time::Duration::from_secs(300));
            tokenbuddy::review::catch_up(&store, tokenbuddy::now_ts());
        });
    }

    // R108:网关随 serve 起。enabled=false(默认)时一个线程都不 spawn——
    // 不用网关的人不为网关付内存;面板开关可在运行中 start/stop。
    #[cfg(feature = "gateway")]
    {
        let rt = Arc::new(tokenbuddy::gateway::server::Runtime::new());
        tokenbuddy::gateway::server::set_global(Arc::clone(&rt));
        if tokenbuddy::gateway::load_config().enabled {
            if let Err(e) = rt.start() {
                eprintln!("[TokenBuddy] 网关启动失败:{e:#}");
            }
        }
    }

    let url = format!("http://{addr}");
    println!("TokenBuddy server running on {url}");
    println!("Press Ctrl+C to stop");
    if options.open_browser {
        open_browser(url.clone());
    }

    // Fleet auto-push: when the config enables it, a background thread
    // sync-then-pushes on a fixed interval (first round right away, so a
    // restarted server leaves a fresh object behind). Failures go to stderr
    // only — Fleet must never disturb local serving.
    if let Ok(Some(cfg)) = fleet::load_config() {
        // The push and pull threads each own a copy of the config.
        if cfg.enabled && cfg.auto_push {
            let cfg = cfg.clone();
            let store = Arc::clone(&store);
            let write_lock = Arc::clone(&write_lock);
            std::thread::spawn(move || {
                let interval = std::time::Duration::from_secs(cfg.push_interval_secs);
                loop {
                    // Fleet rewrites the same parquet the dashboard reads, so
                    // it takes the same write lock a manual sync does.
                    let _guard = write_lock.lock().unwrap_or_else(|e| e.into_inner());
                    match fleet::push_now(&store, &cfg) {
                        Ok((_, out)) => {
                            eprintln!("[TokenBuddy] fleet push: {} ({} bytes)", out.key, out.bytes)
                        }
                        Err(e) => eprintln!("[TokenBuddy] fleet push failed: {e}"),
                    }
                    drop(_guard);
                    std::thread::sleep(interval);
                }
            });
        }
        // Fleet auto-pull: the read-only twin. Brings every host's parquet +
        // quota.json home on the same cadence so the Fleet view answers
        // without a manual fleet-sync. Writes only under ~/.tokenbuddy/fleet
        // (tmp+rename per object), never the live ledger.
        if cfg.enabled && cfg.auto_pull {
            let cfg = cfg.clone();
            std::thread::spawn(move || {
                let interval = std::time::Duration::from_secs(cfg.push_interval_secs);
                loop {
                    match fleet::pull_all(&cfg) {
                        Ok(out) if !out.downloaded.is_empty() => eprintln!(
                            "[TokenBuddy] fleet pull: {} 台主机有更新",
                            out.downloaded.len()
                        ),
                        Ok(_) => {}
                        Err(e) => eprintln!("[TokenBuddy] fleet pull failed: {e}"),
                    }
                    std::thread::sleep(interval);
                }
            });
        }
    }

    // Requests are served by a small pool rather than one loop. A single
    // loop meant any long call froze the whole dashboard — most visibly
    // `POST /api/fleet/pull`, which downloads every host's parquet before it
    // can answer. Writes still serialize on `write_lock`: sync, full rebuild
    // and Fleet push all rewrite the same file.
    // A non-loopback bind IP is its own allowed Host/Origin name: a browser
    // on another machine reaches us as `http://{ip}:{port}` and that origin
    // is "same-origin" for the hardening above.
    let mut host_names = extra_allowed_hosts();
    if !bind_is_loopback {
        host_names.push(bind_ip.to_string());
    }
    let extra_hosts = Arc::new(host_names);
    let mut workers = Vec::new();
    for _ in 0..4 {
        let server = Arc::clone(&server);
        let store = Arc::clone(&store);
        let context = Arc::clone(&context);
        let write_lock = Arc::clone(&write_lock);
        let extra_hosts = Arc::clone(&extra_hosts);
        let token = token.clone();
        workers.push(std::thread::spawn(move || loop {
            // issue #175:请求行含原始非 ASCII 字节时 tiny_http 的 recv 会
            // Err——while let 曾让整个 worker 线程退出(每次非 ASCII 请求
            // 静默烧掉一个 worker,连接零字节断连)。改 match:该连接丢弃,
            // worker 继续服务。
            let request = match server.recv() {
                Ok(r) => r,
                Err(e) => {
                    eprintln!("[TokenBuddy] 丢弃无法解析的请求: {e}");
                    continue;
                }
            };
            serve_one(
                request,
                &store,
                &context,
                &write_lock,
                port,
                &extra_hosts,
                token.as_deref(),
            );
        }));
    }
    for worker in workers {
        let _ = worker.join();
    }

    Ok(())
}

/// Route and answer one request.
fn serve_one(
    mut request: tiny_http::Request,
    store: &Arc<Store>,
    context: &Arc<ContextHandle>,
    write_lock: &Arc<std::sync::Mutex<()>>,
    port: u16,
    extra_hosts: &[String],
    token: Option<&str>,
) {
    let url = request.url().to_string();
    let method = request.method().as_str().to_string();

    // Cross-origin guard first: nothing below may run for a request whose
    // Host is not ours, and nothing state-changing may run cross-origin.
    if let Err(reason) = cross_origin_check(&method, request.headers(), port, extra_hosts) {
        eprintln!("[TokenBuddy] refused {} {}: {}", method, url, reason);
        let response =
            json_response(serde_json::json!({ "error": reason }).to_string()).with_status_code(403);
        let _ = request.respond(with_security_headers(response));
        return;
    }

    // R3: with TOKENBUDDY_TOKEN set, every route — page and API alike —
    // requires the token (Authorization: Bearer … or ?token=…).
    if let Some(expected) = token {
        if !request_has_token(request.headers(), &url, expected) {
            let response = json_response(
                serde_json::json!({ "error": "缺少或错误的访问令牌——用 ?token= 或 Authorization: Bearer 提供" })
                    .to_string(),
            )
            .with_status_code(401)
            .with_header(
                Header::from_bytes("WWW-Authenticate", "Bearer")
                    .expect("hardcoded header should be valid"),
            );
            let _ = request.respond(with_security_headers(response));
            return;
        }
    }

    // timeRange-only endpoints refuse a passed `days` outright (issue #12
    // Bug 1 family): a silent no-op reads as "this IS the days-filtered
    // result". One list here covers every handler that ignores days, so a
    // new endpoint can't quietly grow the old inconsistency.
    if DAYS_UNSUPPORTED
        .iter()
        .any(|(p, _)| route_is(url.as_str(), p))
    {
        // issue #65：这里不得做「空串 = 缺参」归一——那会让 11/13 个端点对
        // `?days=` 静默放行，与 handler 内显式调 reject_unsupported_days 的
        // summary/timeline 形成「同参数同端点族两种语义」。键存在即拒绝，
        // 与 #36 起的空串纪律一致。
        if let Err(e) = reject_unsupported_days(&url) {
            let resp = error_response(&e);
            let _ = request.respond(resp);
            return;
        }
    }
    // #83/#87:固定窗端点对 timeRange 一律 400。独立入口——它自带
    // TIME_UNSUPPORTED 判定,曾嵌在 DAYS_UNSUPPORTED 块内,可达性依赖
    // 「TIME ⊆ DAYS」这个无人守护的隐式子集,往 TIME 加新端点即静默失效。
    if TIME_UNSUPPORTED
        .iter()
        .any(|(p, _)| route_is(url.as_str(), p))
    {
        if let Err(e) = reject_unsupported_timerange(&url) {
            let resp = error_response(&e);
            let _ = request.respond(resp);
            return;
        }
    }
    // issue #96：days 原生端点（有真实时间维度、旋钮却叫 days）对
    // timeRange 一律 400。独立入口——不挂在那两张表的子集关系上
    //（#87 的教训：隐式子集无人守护，往表里加一行即静默失效）。
    if DAYS_NATIVE.iter().any(|(p, _)| route_is(url.as_str(), p)) {
        if let Err(e) = reject_unsupported_timerange_days_native(&url) {
            let resp = error_response(&e);
            let _ = request.respond(resp);
            return;
        }
    }

    let response: JsonResponse = match (method.as_str(), url.as_str()) {
        // The page itself, bare or with a query (?token=… in remote mode).
        ("GET", path) if path == "/" || path.starts_with("/?") => {
            let response = if client_accepts_zstd(request.headers()) {
                Response::from_data(HTML_ZSTD).with_header(
                    Header::from_bytes("Content-Encoding", "zstd")
                        .expect("hardcoded header should be valid"),
                )
            } else {
                Response::from_string(dashboard_html())
            }
            .with_header(
                Header::from_bytes("Content-Type", "text/html; charset=utf-8")
                    .expect("hardcoded header should be valid"),
            )
            // The page is rebuilt into the binary on every change; without
            // this the browser serves a stale page and the change "does not
            // land".
            .with_header(
                Header::from_bytes("Cache-Control", "no-cache")
                    .expect("hardcoded header should be valid"),
            )
            .with_header(
                Header::from_bytes("Vary", "Accept-Encoding")
                    .expect("hardcoded header should be valid"),
            );
            response
        }
        ("GET", path) if route_is(path, "/api/summary") => match handle_summary(store, path) {
            Ok(json) => json_response(json),
            Err(e) => error_response(&e),
        },
        ("POST", path) if route_is(path, "/api/sync") => {
            // issue #164:mode= 白名单——?mode=zzz_garbage 曾静默按 incremental
            // 执行、mode=FULL 大小写翻车,全站 8 个枚举参数里唯一的漏网。
            let mode = parse_params(path)
                .get("mode")
                .map(|s| s.as_str())
                .map(str::trim)
                .map(|s| s.to_ascii_lowercase())
                .unwrap_or_else(|| "incremental".to_string());
            if !matches!(mode.as_str(), "incremental" | "full") {
                error_response(&client_error(format!(
                    "参数 mode 必须是 incremental|full，得到 “{mode}”"
                )))
            } else {
            let _guard = write_lock.lock().unwrap_or_else(|e| e.into_inner());
            let result = if mode == "full" {
                store.sync_full()
            } else {
                store.sync()
            };
            let response = match result.and_then(|r| Ok(serde_json::to_string(&r)?)) {
                Ok(json) => json_response(json),
                Err(e) => error_response(&e),
            };
            // R104: keep the search index warm automatically. The sync just
            // read every source, so the corpus may have moved on: flag the
            // index stale and let the background warm re-collect + rebuild.
            // Detached — the sync response is already gone; the build lock
            // collapses overlapping warms into one.
            {
                let ctx = Arc::clone(context);
                std::thread::spawn(move || {
                    ctx.mark_stale();
                    ctx.warm_if_needed();
                });
            }
            // R76:过午夜后的第一次成功 sync 是「昨日日报」推送铃。
            // detached:webhook 超时不许占着请求线程;store 是 Arc。
            {
                let store = Arc::clone(store);
                std::thread::spawn(move || maybe_daily_digest(&store));
            }
            // R82/R88:推送铃(detached,webhook 超时不占请求线程)——
            // 异常用量(`alert.anomaly`)与会话静默(`alert.session_idle`),
            // 都是 opt-in,fire_once 去重。
            {
                let store = Arc::clone(store);
                std::thread::spawn(move || {
                    let cfg = tokenbuddy::quota::load_config();
                    let Some(alert) = cfg.alert.as_ref() else {
                        return;
                    };
                    if alert.anomaly {
                        if let Ok(report) = store.query_anomalies() {
                            tokenbuddy::quota::maybe_anomaly_alert(&report, &cfg);
                        }
                    }
                    if alert.session_idle {
                        let start = tokenbuddy::cn_midnight(0);
                        if let Ok(ins) =
                            store.query_insights(None, None, Some(start), None, usize::MAX)
                        {
                            tokenbuddy::quota::maybe_session_idle_alert(&ins.sessions, &cfg);
                        }
                    }
                });
            }
            response
            }
        }
        ("GET", path) if route_is(path, "/api/timeline") => match handle_timeline(store, path) {
            Ok(json) => json_response(json),
            Err(e) => error_response(&e),
        },
        ("GET", path) if route_is(path, "/api/metrics") => match handle_metrics(store, path) {
            Ok(json) => json_response(json),
            Err(e) => error_response(&e),
        },
        ("GET", path) if route_is(path, "/api/heatmap") => match handle_heatmap(store, path) {
            Ok(json) => json_response(json),
            Err(e) => error_response(&e),
        },
        ("GET", path) if route_is(path, "/api/insights") => match handle_insights(store, path) {
            Ok(json) => json_response(json),
            Err(e) => error_response(&e),
        },
        ("GET", path) if route_is(path, "/api/models") => match handle_models(store, path) {
            Ok(json) => json_response(json),
            Err(e) => error_response(&e),
        },
        ("GET", path) if route_is(path, "/api/reviews") => {
            match handle_reviews(path) {
                Ok(json) => json_response(json),
                Err(e) => error_response(&e),
            }
        }
        ("GET", path) if route_is(path, "/api/digest") => match handle_digest(store, path) {
            Ok(json) => json_response(json),
            Err(e) => error_response(&e),
        },
        ("GET", path) if route_is(path, "/api/context/search") => {
            match handle_context_search(context, path) {
                Ok(json) => json_response(json),
                Err(e) => error_response(&e),
            }
        }
        ("GET", path) if route_is(path, "/api/context/session") => {
            match handle_context_session(context, path) {
                Ok(json) => json_response(json),
                Err(e) => error_response(&e),
            }
        }
        ("GET", path) if route_is(path, "/api/context/stats") => {
            match handle_context_stats(context) {
                Ok(json) => json_response(json),
                Err(e) => error_response(&e),
            }
        }
        ("GET", path) if route_is(path, "/api/fleet/config") => match handle_fleet_config_get() {
            Ok(json) => json_response(json),
            Err(e) => error_response(&e),
        },
        ("POST", path)
            if route_is(path, "/api/fleet/config")
                | route_is(path, "/api/fleet/config-test") =>
        {
            let is_test = route_is(path, "/api/fleet/config-test");
            match read_capped_body(&mut request, MAX_CONFIG_BODY_BYTES) {
                Ok(body) => {
                    let result = if is_test {
                        handle_fleet_config_test(&body)
                    } else {
                        handle_fleet_config_save(&body)
                    };
                    match result {
                        Ok(json) => json_response(json),
                        Err(e) => error_response(&e),
                    }
                }
                // A body over the cap is refused before it is read, so an
                // oversized request cannot turn into resident memory.
                Err(_) => Response::from_string(
                    serde_json::json!({ "error": "请求体超过 1 MiB 上限" }).to_string(),
                )
                .with_header(
                    Header::from_bytes("Content-Type", "application/json")
                        .expect("hardcoded header should be valid"),
                )
                .with_status_code(413),
            }
        }
        ("POST", path) if route_is(path, "/api/fleet/push") => {
            let _guard = write_lock.lock().unwrap_or_else(|e| e.into_inner());
            match handle_fleet_push(store) {
                Ok(json) => json_response(json),
                Err(e) => error_response(&e),
            }
        }
        ("POST", path) if route_is(path, "/api/fleet/pull") => {
            let _guard = write_lock.lock().unwrap_or_else(|e| e.into_inner());
            match handle_fleet_pull() {
                Ok(json) => json_response(json),
                Err(e) => error_response(&e),
            }
        }
        ("GET", path) if route_is(path, "/api/active-time") => {
            let p = parse_params(path);
            match days_param(&p)
                .map(|days| tokenbuddy::cn_midnight(days.unwrap_or(7) - 1))
                .and_then(|start| {
                    store
                        .query_active_time(Some(start), None)
                        .and_then(|v| {
                            // issue #29:窗口锚点;issue #145:补 window_end
                            // ——#112 后有界窗口封当下,这是全站唯一漏带
                            // window_end 的端点。
                            let mut json = serde_json::to_value(&v)?;
                            json["window"] = serde_json::json!({
                                "window_start": start,
                                "window_end": tokenbuddy::now_ts(),
                                "window_kind": "cn_calendar",
                            });
                            Ok(serde_json::to_string(&json)?)
                        })
                })
            {
                Ok(json) => json_response(json),
                Err(e) => error_response(&e),
            }
        }
        ("GET", path) if route_is(path, "/api/work-receipts") => {
            let p = parse_params(path);
            match days_param(&p).map(|days| tokenbuddy::cn_midnight(days.unwrap_or(7) - 1)) {
                Ok(since) => {
                    // 三源同形合并(ZCode/Claude/OpenCode),展示出口截 200。
                    let mut receipts = tokenbuddy::zcode::merged_receipts(since);
                    receipts.truncate(200);
                    // R92:会话 id 前缀下钻(与 MCP work_receipts 同参)。
                    let session = p
                        .get("session")
                        .map(|s| s.as_str())
                        .filter(|s| !s.is_empty());
                    if let Some(p) = session {
                        receipts.retain(|r| r.session_id.starts_with(p));
                    }
                    // R68:工具构成——原始工具名(各家方言)归一化为六类目。
                    let mut mix: std::collections::BTreeMap<String, u64> = Default::default();
                    for r in &receipts {
                        for (name, n) in &r.tools {
                            *mix.entry(tokenbuddy::tool_category(name).to_string())
                                .or_insert(0) += n;
                        }
                    }
                    // R81:跨会话返工热点——同一文件被 ≥2 个会话编辑。
                    let rework = tokenbuddy::zcode::rework_hotspots(&receipts, 10);
                    match serde_json::to_string(&serde_json::json!({
                        "receipts": receipts,
                        "tool_mix": mix,
                        "rework_top": rework,
                        "since": since,
                    }))
                    .map_err(anyhow::Error::from)
                    {
                        Ok(json) => json_response(json),
                        Err(e) => error_response(&e),
                    }
                }
                Err(e) => error_response(&e),
            }
        }
        ("GET", path) if route_is(path, "/api/forecast") => {
            match store
                .query_week_forecast()
                .and_then(|v| Ok(serde_json::to_string(&v)?))
            {
                Ok(json) => json_response(json),
                Err(e) => error_response(&e),
            }
        }
        ("GET", path) if route_is(path, "/api/context-health") => {
            match store
                .query_context_latest()
                .and_then(|v| Ok(serde_json::to_string(&v)?))
            {
                Ok(json) => json_response(json),
                Err(e) => error_response(&e),
            }
        }
        ("GET", path) if route_is(path, "/api/pivot") => {
            let p = parse_params(path);
            let range = param_i64(&p, "start")
                .and_then(|s| param_i64(&p, "end").map(|e| (s, e)));
            // issue #29:start > end 是把两个变量写反的笔误,返回
            // {"rows":[]} 与「这段时间没用量」无法区分——按客户端错误处理。
            if let Ok((Some(s), Some(e))) = range {
                if s > e {
                    // issue #29:start > end 是把两个变量写反的笔误,返回
                    // {"rows":[]} 与「这段时间没用量」无法区分——按客户端
                    // 错误处理,不产出空表。
                    let resp = error_response(&client_error(format!(
                        "参数 start({s}) 不能大于 end({e})——两个变量写反了?"
                    )));
                    let _ = request.respond(with_security_headers(resp));
                    return;
                }
            }
            match range {
                Ok((start, end)) => match store
                    .query_pivot(start, end)
                    .and_then(|pivot| {
                        let mut v = serde_json::to_value(&pivot)?;
                        v["window"] = serde_json::json!({
                            "window_start": start,
                            "window_end": end,
                            "window_kind": "explicit_epoch",
                        });
                        Ok(serde_json::to_string(&v)?)
                    })
                {
                    Ok(json) => json_response(json),
                    Err(e) => error_response(&e),
                },
                Err(e) => error_response(&e),
            }
        }
        ("GET", path) if route_is(path, "/api/anomalies") => match store
            .query_anomalies()
            .and_then(|report| Ok(serde_json::to_string(&report)?))
        {
            Ok(json) => json_response(json),
            Err(e) => error_response(&e),
        },
        ("GET", path) if route_is(path, "/api/windows") => match store
            .query_windows()
            .and_then(|facts| Ok(serde_json::to_string(&facts)?))
        {
            Ok(json) => json_response(json),
            Err(e) => error_response(&e),
        },
        // Quota snapshots: the read-only view never spawns a process — file
        // readers are live, command collectors report their stored state.
        // Only the explicit refresh endpoint runs configured commands.
        ("GET", path) if route_is(path, "/api/quota/config") => match handle_quota_config_get() {
            Ok(json) => json_response(json),
            Err(e) => error_response(&e),
        },
        ("GET", path) if route_is(path, "/api/quota") => {
            match serde_json::to_string(&tokenbuddy::quota::collect_view(false))
                .map_err(anyhow::Error::from)
            {
                Ok(json) => json_response(json),
                Err(e) => error_response(&e),
            }
        }
        ("POST", path) if route_is(path, "/api/quota/config") => {
            match read_capped_body(&mut request, MAX_CONFIG_BODY_BYTES) {
                Ok(body) => match handle_quota_config_save(&body) {
                    Ok(json) => json_response(json),
                    Err(e) => error_response(&e),
                },
                Err(_) => error_response(&anyhow::anyhow!("请求体过大")),
            }
        }
        // ---- issue #56 自升级(默认零外呼;install 只由显式调用触发) ----
        ("GET", path) if route_is(path, "/api/update") => {
            json_response(tokenbuddy::update::status_json())
        }
        ("POST", path) if route_is(path, "/api/update/check") => {
            match tokenbuddy::update::check_and_record() {
                Ok(_) => json_response(tokenbuddy::update::status_json()),
                Err(e) => error_response(&e),
            }
        }
        ("POST", path) if route_is(path, "/api/update/install") => {
            match tokenbuddy::update::start_install() {
                Ok(target) => {
                    // 回完这句就退位:runner 已经拿走了安装权,服务管理器
                    // (launchd/systemd/runsv)或 runner 裸起会把新二进制拉回。
                    tokenbuddy::update::schedule_self_exit();
                    json_response(
                        serde_json::json!({ "started": true, "target": target }).to_string(),
                    )
                }
                Err(e) => error_response(&e),
            }
        }
        ("POST", path) if route_is(path, "/api/update/config") => {
            match read_capped_body(&mut request, MAX_CONFIG_BODY_BYTES) {
                // issue #81:请求体不合法是调用方错误,走 client_error 的
                // 400 形状——曾用裸 anyhow! 让 5 种手滑输入全部 500,
                // 文案再对,状态码也在教调用方怀疑服务端。
                Ok(body) => match serde_json::from_str::<tokenbuddy::update::UpdateConfig>(&body)
                    .map_err(|e| client_error(format!("配置格式不合法:{e}")))
                    .and_then(|cfg| tokenbuddy::update::save_config(&cfg).map(|_| cfg))
                {
                    Ok(_) => json_response(tokenbuddy::update::status_json()),
                    Err(e) => error_response(&e),
                },
                Err(_) => error_response(&anyhow::anyhow!("请求体过大")),
            }
        }
        // ---- R108 网关管理(仪表盘进程内操作运行时;密钥只签发不回读) ----
        #[cfg(feature = "gateway")]
        ("GET", path) if route_is(path, "/api/gateway") => match handle_gateway_status(store) {
            Ok(json) => json_response(json),
            Err(e) => error_response(&e),
        },
        #[cfg(feature = "gateway")]
        ("GET", path) if route_is(path, "/api/gateway/models") => match handle_gateway_models() {
            Ok(json) => json_response(json),
            Err(e) => error_response(&e),
        },
        #[cfg(feature = "gateway")]
        ("POST", path) if route_is(path, "/api/gateway/toggle") => {
            match read_capped_body(&mut request, MAX_CONFIG_BODY_BYTES) {
                Ok(body) => match handle_gateway_toggle(&body) {
                    Ok(json) => json_response(json),
                    Err(e) => error_response(&e),
                },
                Err(_) => error_response(&anyhow::anyhow!("请求体过大")),
            }
        }
        #[cfg(feature = "gateway")]
        ("POST", path) if route_is(path, "/api/gateway/check") => match gateway_check_now() {
            Ok(json) => json_response(json),
            Err(e) => error_response(&e),
        },
        #[cfg(feature = "gateway")]
        ("POST", path)
            if route_is(path, "/api/gateway/provider")
                | route_is(path, "/api/gateway/provider/remove")
                | route_is(path, "/api/gateway/combo")
                | route_is(path, "/api/gateway/combo/remove") =>
        {
            let handler = if route_is(path, "/api/gateway/provider") {
                handle_gateway_provider_save
            } else if route_is(path, "/api/gateway/provider/remove") {
                handle_gateway_provider_remove
            } else if route_is(path, "/api/gateway/combo") {
                handle_gateway_combo_save
            } else {
                handle_gateway_combo_remove
            };
            match read_capped_body(&mut request, MAX_CONFIG_BODY_BYTES) {
                Ok(body) => match handler(&body) {
                    Ok(json) => json_response(json),
                    Err(e) => error_response(&e),
                },
                Err(_) => error_response(&anyhow::anyhow!("请求体过大")),
            }
        },
        #[cfg(feature = "gateway")]
        ("POST", path) if route_is(path, "/api/gateway/key/remove") => {
            match read_capped_body(&mut request, MAX_CONFIG_BODY_BYTES) {
                Ok(body) => match handle_gateway_key_remove(&body) {
                    Ok(json) => json_response(json),
                    Err(e) => error_response(&e),
                },
                Err(_) => error_response(&anyhow::anyhow!("请求体过大")),
            }
        }
        #[cfg(feature = "gateway")]
        ("POST", path) if route_is(path, "/api/gateway/key") => {
            match read_capped_body(&mut request, MAX_CONFIG_BODY_BYTES) {
                Ok(body) => match handle_gateway_key_add(&body) {
                    Ok(json) => json_response(json),
                    Err(e) => error_response(&e),
                },
                Err(_) => error_response(&anyhow::anyhow!("请求体过大")),
            }
        }
        ("POST", path) if route_is(path, "/api/quota/alert-test") => match tokenbuddy::quota::send_test_alert(
            &tokenbuddy::quota::load_config(),
            tokenbuddy::now_ts(),
        ) {
            Ok(()) => json_response(serde_json::json!({"sent": true, "note": "测试消息已发出——去 webhook 那头确认收到"}).to_string()),
            Err(e) => json_response(serde_json::json!({"sent": false, "error": e}).to_string()),
        },
        ("POST", path) if route_is(path, "/api/quota/refresh") => {
            match serde_json::to_string(&tokenbuddy::quota::collect_view(true))
                .map_err(anyhow::Error::from)
            {
                Ok(json) => json_response(json),
                Err(e) => error_response(&e),
            }
        }
        ("GET", path) if route_is(path, "/api/brief") => match handle_brief(store, path) {
            Ok(json) => json_response(json),
            Err(e) => error_response(&e),
        },
        ("GET", path) if route_is(path, "/api/status") => match handle_status(store, context) {
            Ok(json) => json_response(json),
            Err(e) => error_response(&e),
        },
        // Watchdog heartbeat: touches neither the store nor the index, so a
        // wedged data layer still answers here while /api/status would not.
        ("GET", path) if route_is(path, "/api/health") => json_response(
            serde_json::json!({
                "ok": true,
                "version": env!("CARGO_PKG_VERSION"),
                "ts": tokenbuddy::now_ts()
            })
            .to_string(),
        ),
        ("GET", path) if route_is(path, "/api/docs") || route_is(path, "/api/") => json_response(api_endpoints().to_string()),
        // issue #24:source 过滤器有了白名单，就得有机器可查的白名单本体。
        ("GET", path) if route_is(path, "/api/sources") => json_response(
            serde_json::json!({ "sources": tokenbuddy::SOURCE_NAMES }).to_string(),
        ),
        ("GET", path) if route_is(path, "/api/skill") => match handle_skill() {
            Ok(body) => json_response(body),
            Err(e) => error_response(&e),
        },
        // 产物视图:窗口内 agent 收据证明编辑过的 md/html。读取端点只认白名单
        // 里的路径——这是它与「文件浏览器」的唯一区别,见 artifacts 模块头。
        // issue #59:工程归因走账本「会话 → 工程」join,facets 在封顶前算。
        ("GET", path) if route_is(path, "/api/artifacts") => {
            let p = parse_params(path);
            match days_param(&p).map(|days| tokenbuddy::cn_midnight(days.unwrap_or(30) - 1)) {
                Ok(since) => {
                    let projects = store.session_projects(since);
                    let list = tokenbuddy::artifacts::list(since, &projects);
                    match serde_json::to_string(&serde_json::json!({
                        "artifacts": list.artifacts,
                        "facets": list.facets,
                        "since": since,
                    }))
                    .map_err(anyhow::Error::from)
                    {
                        Ok(json) => json_response(json),
                        Err(e) => error_response(&e),
                    }
                }
                Err(e) => error_response(&e),
            }
        }
        // 预览分支用精确段匹配 `/api/artifact`：`/api/artifact/open` 不会落进
        // 这里(那个动作只认 POST——cross_origin_check 只对 POST 拦
        // Origin/Sec-Fetch-Site;若让 GET 也匹配上,它会静默返回一份预览,
        // 调用方会以为「打开」生效了),排除掉之后 GET 落到 404 分支。
        ("GET", path) if route_is(path, "/api/artifact") => {
            let p = parse_params(path);
            match days_param(&p) {
                Ok(days) => {
                    let since = tokenbuddy::cn_midnight(days.unwrap_or(30) - 1);
                    let file = p.get("path").cloned().unwrap_or_default();
                    match tokenbuddy::artifacts::preview(&file, since) {
                        Ok(v) => match serde_json::to_string(&v).map_err(anyhow::Error::from) {
                            Ok(json) => json_response(json),
                            Err(e) => error_response(&e),
                        },
                        Err(e) => error_response(&e),
                    }
                }
                Err(e) => error_response(&e),
            }
        }
        // 打开走 POST:它是状态外的副作用(在用户机器上拉起 GUI),而且
        // cross_origin_check 只对 POST 做 Origin/Sec-Fetch-Site 拦截,
        // 放GET 就等于把这个能力交给任意跨站页面。
        ("POST", path) if route_is(path, "/api/artifact/open") => {
            let p = parse_params(path);
            match days_param(&p) {
                Ok(days) => {
                    let since = tokenbuddy::cn_midnight(days.unwrap_or(30) - 1);
                    let file = p.get("path").cloned().unwrap_or_default();
                    match tokenbuddy::artifacts::open_in_system(&file, since) {
                        Ok(()) => json_response(
                            serde_json::json!({ "ok": true, "path": file }).to_string(),
                        ),
                        Err(e) => error_response(&e),
                    }
                }
                Err(e) => error_response(&e),
            }
        }
        ("GET", path) if route_is(path, "/api/fleet/hosts") => {
            let hosts = store.fleet_hosts();
            json_response(serde_json::json!({ "hosts": hosts }).to_string())
        }
        ("GET", path) if route_is(path, "/api/fleet/quota") => {
            let quotas = tokenbuddy::fleet::read_fleet_quotas(&tokenbuddy::fleet::fleet_dir());
            match serde_json::to_string(
                &serde_json::json!({ "hosts": quotas, "generated_at": tokenbuddy::now_ts() }),
            )
            .map_err(anyhow::Error::from)
            {
                Ok(json) => json_response(json),
                Err(e) => error_response(&e),
            }
        }
        ("GET", path) if route_is(path, "/api/fleet/summary") => {
            match handle_fleet_summary(store, path) {
                Ok(json) => json_response(json),
                Err(e) => error_response(&e),
            }
        }
        ("GET", path) if route_is(path, "/api/fleet/metrics") => {
            match handle_fleet_metrics(store, path) {
                Ok(json) => json_response(json),
                Err(e) => error_response(&e),
            }
        }
        ("GET", path) if route_is(path, "/api/fleet/models") => {
            match handle_fleet_models(store, path) {
                Ok(json) => json_response(json),
                Err(e) => error_response(&e),
            }
        }
        ("POST", path) if route_is(path, "/api/context/click") => {
            // 缺 doc_id 是客户端错误，走 client_error 的 400 路径而不是 500
            // （issue #22 Bug 3——监控把 5xx 当 outage 告警）。
            match param_i64(&parse_params(path), "doc_id") {
                Ok(Some(id)) => {
                    let n = context.record_click(id);
                    json_response(serde_json::json!({ "doc_id": id, "clicks": n }).to_string())
                }
                Ok(None) => error_response(&client_error("click 需要 doc_id 参数（整数）")),
                Err(e) => error_response(&e),
            }
        }
        ("GET", path) if route_is(path, "/api/context/quality") => {
            json_response(serde_json::to_string(&context.quality()).unwrap_or_default())
        }
        ("POST", path) if route_is(path, "/api/context/activate") => {
            // Opening the search view is explicit intent: start the build now
            // so it is ready by the time a query is typed. Never blocks.
            context.warm_if_needed();
            json_response(serde_json::json!({ "warming": true }).to_string())
        }
        ("POST", path) if route_is(path, "/api/context/rebuild") => {
            let ctx = Arc::clone(context);
            std::thread::spawn(move || {
                if let Err(e) = ctx.sync_and_build(true) {
                    eprintln!("[TokenBuddy] context rebuild failed: {e}");
                }
            });
            json_response(serde_json::json!({ "started": true }).to_string())
        }
        (_, path) => {
            // API consumers parse JSON everywhere else; a plain-text 404 was
            // one more silent parse failure for bots and watchdogs (issue #7).
            not_found_response(path)
        }
    };

    let _ = request.respond(with_security_headers(response));
}

/// `tokenbuddy update [--check|--install]` — issue #56 的 CLI 入口。检查是
/// 唯一默认动作;--install 起 runner 后立刻返回(装与重启是 runner 的事,
/// 日志在 ~/.tokenbuddy/update.log)。命令行显式调用本身就是「用户点头」,
/// 不会偷改任何配置。
fn cmd_update(args: &[String]) -> Result<()> {
    if args.iter().any(|a| a == "--install") {
        let target = tokenbuddy::update::start_install()?;
        println!("升级已在后台开始 → {target}");
        println!(
            "日志:{}/update.log —— 新二进制就位后服务自动重启(失败自动回滚)",
            tokenbuddy::data_dir().display()
        );
        return Ok(());
    }
    let result = tokenbuddy::update::check_and_record()?;
    if !result.error.is_empty() {
        return Err(anyhow::anyhow!("检查失败:{}", result.error));
    }
    println!(
        "部署方式:{} · 当前版本 {}",
        result.mode, result.current_version
    );
    if result.update_available {
        println!(
            "发现新版本 {} —— 运行 `tokenbuddy update --install` 安装,或在面板 ⬆ 里点「一键升级」",
            result.latest_version
        );
    } else {
        println!("已是最新版本");
    }
    Ok(())
}

/// `tokenbuddy push` — sync local collectors, then PutObject the fresh
/// data.parquet to the fleet bucket. Exits non-zero with a readable message
/// when fleet is not configured.
fn cmd_push() -> Result<()> {
    let cfg = fleet::require_config()?;
    let store = Store::open()?;
    let (sync, out) = fleet::push_now(&store, &cfg)?;
    println!(
        "本地同步：新增 {} 条记录（耗时 {:.1}s）",
        tokenbuddy::store::imported_total(&sync),
        sync.duration_ms as f64 / 1000.0
    );
    for e in &sync.errors {
        eprintln!("  ⚠ {} 采集失败：{}", e.source, e.message);
    }
    println!(
        "已推送到 {}/{}（host {}，{} bytes）",
        cfg.endpoint, cfg.bucket, out.host, out.bytes
    );
    Ok(())
}

/// `POST /api/fleet/push` — the dashboard button form of `cmd_push`.
fn handle_fleet_push(store: &Arc<Store>) -> Result<String> {
    let cfg = fleet::require_config()?;
    let (sync, out) = fleet::push_now(store, &cfg)?;
    Ok(serde_json::json!({ "sync": sync, "push": out }).to_string())
}

/// The secret is never sent back to the page: the settings form shows the
/// mask, and an unchanged (masked or empty) field means "keep what's on
/// disk". Two bullets so an actual key can never collide with the mask.
fn mask_secret(secret: &str) -> String {
    if secret.is_empty() {
        String::new()
    } else {
        let tail: String = secret
            .chars()
            .rev()
            .take(4)
            .collect::<Vec<_>>()
            .into_iter()
            .rev()
            .collect();
        format!("••{tail}••")
    }
}

/// Config form fields as sent by the settings page. Missing keys fall back
/// to the same defaults `parse_config` uses, so a partial form still saves
/// a complete file.
/// issue #94:每个字段都是 Option——缺键(None)与显式值可区分。曾用
/// unwrap_or(默认值),导致 `{}` 这种「仪表盘缺字段时真实会发的 body」把
/// access_key/endpoint/bucket 全部清成默认并 200 落盘,凭据不可恢复。
struct ConfigForm {
    enabled: Option<bool>,
    endpoint: Option<String>,
    bucket: Option<String>,
    access_key: Option<String>,
    secret_key: Option<String>,
    region: Option<String>,
    path_style: Option<bool>,
    host_id: Option<String>,
    auto_push: Option<bool>,
    auto_pull: Option<bool>,
    push_interval_secs: Option<u64>,
    encrypt: Option<bool>,
}

impl ConfigForm {
    fn from_json(body: &str) -> Result<Self> {
        let v: serde_json::Value = serde_json::from_str(body)
            .map_err(|e| client_error(format!("请求体不是合法 JSON：{e}")))?;
        if !v.is_object() {
            return Err(client_error(
                "fleet 配置必须是 JSON 对象（对象字段见 GET /api/fleet/config）",
            ));
        }
        // 缺键 = None = 保留现值;显式空串也按「保持原值」处理——与 secret_key
        // 一直以来的语义一致(GET 只掩码 secret,任何字段被掩码式回显时都
        // 不该被空串擦掉)。
        let s = |k: &str| {
            v.get(k)
                .and_then(|x| x.as_str())
                .map(|raw| raw.trim().to_string())
        };
        let b = |k: &str| v.get(k).and_then(|x| x.as_bool());
        Ok(ConfigForm {
            enabled: b("enabled"),
            endpoint: s("endpoint").filter(|x| !x.is_empty()),
            bucket: s("bucket").filter(|x| !x.is_empty()),
            access_key: s("access_key").filter(|x| !x.is_empty()),
            secret_key: s("secret_key"),
            region: s("region").filter(|x| !x.is_empty()),
            path_style: b("path_style"),
            host_id: s("host_id").filter(|x| !x.is_empty()),
            auto_push: b("auto_push"),
            auto_pull: b("auto_pull"),
            encrypt: b("encrypt"),
            push_interval_secs: v.get("push_interval_secs").and_then(|x| x.as_u64()),
        })
    }

    /// Resolve into a full config. An empty secret means "unchanged" — keep
    /// whatever the current file holds (the page never round-trips the real
    /// key). An empty host_id falls back to the machine hostname, matching
    /// the hand-written default.
    fn into_config(self) -> Result<fleet::FleetConfig> {
        let existing = fleet::load_config().ok().flatten();
        // 缺键/空串 → 保留现值;现值也没有才落默认。
        let keep = |new: Option<String>, old: String| new.filter(|s| !s.is_empty()).unwrap_or(old);
        let keep_or = |new: Option<bool>, old: bool| new.unwrap_or(old);
        Ok(fleet::FleetConfig {
            enabled: self
                .enabled
                .unwrap_or_else(|| existing.as_ref().is_some_and(|c| c.enabled)),
            endpoint: keep(
                self.endpoint,
                existing
                    .as_ref()
                    .map(|c| c.endpoint.clone())
                    .unwrap_or_default(),
            ),
            bucket: keep(
                self.bucket,
                existing
                    .as_ref()
                    .map(|c| c.bucket.clone())
                    .unwrap_or_default(),
            ),
            access_key: keep(
                self.access_key,
                existing
                    .as_ref()
                    .map(|c| c.access_key.clone())
                    .unwrap_or_default(),
            ),
            secret_key: keep(
                self.secret_key,
                existing
                    .as_ref()
                    .map(|c| c.secret_key.clone())
                    .unwrap_or_default(),
            ),
            region: {
                let r = keep(
                    self.region,
                    existing
                        .as_ref()
                        .map(|c| c.region.clone())
                        .unwrap_or_default(),
                );
                if r.is_empty() {
                    "us-east-1".to_string()
                } else {
                    r
                }
            },
            path_style: keep_or(
                self.path_style,
                existing.as_ref().map_or(true, |c| c.path_style),
            ),
            host_id: {
                let h = keep(
                    self.host_id,
                    existing
                        .as_ref()
                        .map(|c| c.host_id.clone())
                        .unwrap_or_default(),
                );
                if h.is_empty() {
                    fleet::default_host_id()
                } else {
                    h
                }
            },
            auto_push: keep_or(
                self.auto_push,
                existing.as_ref().map_or(true, |c| c.auto_push),
            ),
            auto_pull: keep_or(
                self.auto_pull,
                existing.as_ref().map_or(true, |c| c.auto_pull),
            ),
            push_interval_secs: self
                .push_interval_secs
                .or_else(|| existing.as_ref().map(|c| c.push_interval_secs))
                .unwrap_or(3600),
            // issue #94 的默认值回归：fleet 解析配置文件时 encrypt 默认
            // false（src/fleet.rs），#94 之前的 API 默认也是 false；改成
            // 「缺键=保原值」时这里错写成 map_or(true)——新装机器上
            // POST {} 会把加密打开，推送对象格式随之改变，且无人测过。
            encrypt: keep_or(self.encrypt, existing.as_ref().is_some_and(|c| c.encrypt)),
        })
    }
}

/// Validate by round-tripping through the same parser the loader uses —
/// one source of truth for what a legal config is.
fn validate_config(cfg: &fleet::FleetConfig) -> Result<fleet::FleetConfig> {
    fleet::parse_config(&fleet::render_config(cfg))
}

/// `GET /api/quota/config` — the collector list as saved, no masking needed
/// (quota.json holds no secrets; commands may embed keys the user inlined,
/// and the panel shows the user their own file).
fn handle_quota_config_get() -> Result<String> {
    // Issue #47: the file's existence must be observable. Without `exists`,
    // an absent quota.json answered with an all-default config that is
    // byte-identical to "file exists and is empty" — and parsers/sources
    // (compile-time rosters) read like file content.
    let path = tokenbuddy::quota::config_path();
    let exists = path.exists();
    let cfg = if exists {
        tokenbuddy::quota::load_config_strict()?
    } else {
        tokenbuddy::quota::QuotaConfig::default()
    };
    Ok(serde_json::json!({
        "path": path.to_string_lossy(),
        "exists": exists,
        "parsers": tokenbuddy::quota::PARSERS,
        // R102: the switchable collector roster, for the panel's toggles.
        "sources": tokenbuddy::SOURCE_NAMES,
        "config": cfg,
    })
    .to_string())
}

/// `POST /api/quota/config` — validate and atomically write quota.json.
/// Effect is immediate: the next read path / refresh picks the file up, no
/// restart, no state to invalidate.
fn handle_quota_config_save(body: &str) -> Result<String> {
    let cfg: tokenbuddy::quota::QuotaConfig =
        serde_json::from_str(body).map_err(|e| client_error(format!("JSON 无效:{e}")))?;
    tokenbuddy::quota::save_config(&cfg)?;
    Ok(serde_json::json!({
        "saved": true,
        "path": tokenbuddy::quota::config_path().to_string_lossy(),
        "collectors": cfg.collectors.len(),
        "disabled": cfg.disabled_sources.len(),
        "note": "已保存。停用源下次 sync 起不再读取;已入账历史保留。",
    })
    .to_string())
}

// ---- R108 网关管理处理器 ----

#[cfg(feature = "gateway")]
fn handle_gateway_status(store: &Store) -> Result<String> {
    use tokenbuddy::gateway;
    let rt = gateway::server::global();
    let running = rt.as_ref().map(|r| r.is_running()).unwrap_or(false);
    let start_error = rt.as_ref().and_then(|r| r.start_error());
    let live = rt.as_ref().map(|r| {
        serde_json::json!({
            "requests": r.live_requests.load(std::sync::atomic::Ordering::Relaxed),
            "errors": r.live_errors.load(std::sync::atomic::Ordering::Relaxed),
        })
    });
    // 坏配置不再让整页 500(#76 家族收尾):降级成 200 + config_error 字段,
    // 面板渲染错误行而不是白屏——「写坏一行 JSON 网关整页失联」曾让用户
    // 连哪里错了都看不到。strict 的当面报错原则不变,只是报进响应体。
    let (cfg_view, config_error) = match gateway::load_config_strict() {
        Ok(cfg) => (
            Some(serde_json::json!({
                "enabled": cfg.enabled,
                "listen": cfg.listen,
                "providers": cfg.providers.iter().map(|p| {
                    let health = rt.as_ref().and_then(|r| {
                        r.health_snapshot().into_iter().find(|h| h.provider == p.id)
                    });
                    serde_json::json!({
                        "id": p.id, "protocol": p.protocol, "base_url": p.base_url,
                        "models": p.models, "dialects": p.dialects,
                        "aliases": p.aliases,
                        "health": health,
                    })
                }).collect::<Vec<_>>(),
                "combos": cfg.combos.iter().map(|c| serde_json::json!({
                    "id": c.id, "chain": c.chain,
                })).collect::<Vec<_>>(),
            })),
            None,
        ),
        Err(e) => (None, Some(e.to_string())),
    };
    let ledger = store
        .query_source_ledger_stats()?
        .into_iter()
        .find(|s| s.source == "gateway")
        .map(|s| serde_json::json!({"rows": s.rows, "latest_ts": s.latest_ts}));
    // R112:面板要的用量事实。meter 现算(不等 sync)+ 5h 窗口事实,
    // 窗口口径与全局 windows 面板一致(store::segment_windows 同一套边界)。
    let usage = gateway::usage_stats(tokenbuddy::now_ts());
    let gateway_windows = store.query_windows_for(Some("gateway"))?;
    let clients = gateway::load_clients().map(|cs| {
        cs.iter()
            .map(|c| {
                serde_json::json!({
                    "label": c.label, "key_masked": gateway::mask_key(&c.key),
                    "created_at": c.created_at,
                })
            })
            .collect::<Vec<_>>()
    });
    Ok(serde_json::json!({
        "enabled": cfg_view.as_ref().map(|c| c["enabled"].clone()).unwrap_or(serde_json::json!(false)),
        "running": running,
        "listen": cfg_view.as_ref().map(|c| c["listen"].clone()).unwrap_or(serde_json::json!(gateway::load_config().listen)),
        "providers": cfg_view.as_ref().map(|c| c["providers"].clone()).unwrap_or(serde_json::json!([])),
        "combos": cfg_view.as_ref().map(|c| c["combos"].clone()).unwrap_or(serde_json::json!([])),
        "config_error": config_error,
        "start_error": start_error,
        "clients": clients.unwrap_or_default(),
        "live": live,
        "ledger": ledger,
        "usage": usage,
        "windows": {
            "p90_5h_tokens": gateway_windows.p90_5h_tokens,
            "max_5h_tokens": gateway_windows.max_5h_tokens,
            "week_tokens": gateway_windows.week_tokens,
        },
    })
    .to_string())
}

/// R112:网关实际能接的模型目录。显式拉取(面板点按钮才出网),不做后台
/// 轮询——GET 永不 spawn/出网是本项目的硬纪律。每个上游单独报,拉不到就
/// 说拉不到,不让一个坏上游把整份目录变成空白。
#[cfg(feature = "gateway")]
fn handle_gateway_models() -> Result<String> {
    use tokenbuddy::gateway;
    let cfg = gateway::load_config_strict()?;
    let agent = gateway::build_agent();
    let mut out = Vec::new();
    for p in &cfg.providers {
        let entry = match gateway::server::fetch_provider_models(p, &agent) {
            Ok(m) => serde_json::json!({
                "provider": p.id, "protocol": p.protocol,
                "models": m.models, "source": m.source, "detail": m.detail,
                "ok": true,
            }),
            Err(e) => serde_json::json!({
                "provider": p.id, "protocol": p.protocol,
                "models": Vec::<String>::new(), "source": "none",
                "detail": format!("{e}"), "ok": false,
            }),
        };
        out.push(entry);
    }
    let total: usize = out
        .iter()
        .map(|e| e["models"].as_array().map(|a| a.len()).unwrap_or(0))
        .sum();
    Ok(serde_json::json!({
        "providers": out,
        "total_models": total,
        "note": "配置里声明了 models 的上游按声明列(那是承诺的服务范围);没声明的实时问上游 /models。",
    })
    .to_string())
}

#[cfg(feature = "gateway")]
fn handle_gateway_toggle(body: &str) -> Result<String> {
    use tokenbuddy::gateway;
    let v: serde_json::Value =
        serde_json::from_str(body).map_err(|e| client_error(format!("JSON 无效:{e}")))?;
    let enabled = v
        .get("enabled")
        .and_then(|b| b.as_bool())
        .ok_or_else(|| client_error("参数需要 {\"enabled\": true|false}"))?;
    // 坏 gateway.json 曾把面板开关一起带走(500,网关永不起):先隔离
    // 坏文件再从默认配置出发,响应里带回隔离路径,证据留着可查。
    let healed = gateway::quarantine_broken_config()?;
    let mut cfg = gateway::load_config_strict()?;
    cfg.enabled = enabled;
    cfg.save()?;
    let rt = match gateway::server::global() {
        Some(rt) => rt,
        None => {
            let rt = std::sync::Arc::new(gateway::server::Runtime::new());
            gateway::server::set_global(std::sync::Arc::clone(&rt));
            rt
        }
    };
    if enabled {
        rt.start()?;
    } else {
        rt.stop();
    }
    Ok(serde_json::json!({
        "enabled": enabled,
        "running": rt.is_running(),
        "listen": cfg.listen,
        "healed_from": healed.map(|p| p.display().to_string()),
        "note": if enabled {
            "网关已启动;工具指向该地址、密钥用 gateway key add 签发"
        } else {
            "网关已停止,监听线程与连接已释放"
        },
    })
    .to_string())
}

/// POST /api/gateway/provider — 新增或原地替换一个上游(按 id)。body 是
/// Provider 本体 + 可选 `key`(明文):给了就把 key_file 落盘(0600),
/// 这是「配上下游不必手编 JSON/手放密钥文件」的最后一环(网关人工配置)。
#[cfg(feature = "gateway")]
fn handle_gateway_provider_save(body: &str) -> Result<String> {
    use tokenbuddy::gateway;
    let mut v: serde_json::Value =
        serde_json::from_str(body).map_err(|e| client_error(format!("JSON 无效:{e}")))?;
    // key 是本端点的伴生载荷,不是 Provider 字段——Provider 上有
    // deny_unknown_fields,先摘出来再反序列化,拼错的字段名照样当面报错。
    let key = v
        .as_object_mut()
        .ok_or_else(|| client_error("body 需要一个 JSON 对象"))?
        .remove("key")
        .and_then(|k| k.as_str().map(str::to_string));
    let mut p: gateway::Provider =
        serde_json::from_value(v).map_err(|e| client_error(format!("provider 字段不合法:{e}")))?;
    if let Some(key) = key {
        gateway::write_key_file(&p.key_file, &key)?;
    } else if gateway::upstream_key(&p.key_file).is_err() {
        // key 没给且文件也不在:当面说清去哪给,而不是等探活报 404。
        return Err(client_error(format!(
            "密钥文件 {} 不存在:body 里带 \"key\":\"<明文>\" 由网关落盘(0600),或自己放一份到 {}/ 下",
            p.key_file,
            tokenbuddy::data_dir().display()
        )));
    }
    p.user_id = p.user_id.trim().to_string();
    let cfg = gateway::upsert_provider(p)?;
    Ok(serde_json::json!({
        "saved": true,
        "providers": cfg.providers.iter().map(|x| x.id.clone()).collect::<Vec<_>>(),
    })
    .to_string())
}

/// POST /api/gateway/provider/remove — {id};被 combo 引用时 400。
#[cfg(feature = "gateway")]
fn handle_gateway_provider_remove(body: &str) -> Result<String> {
    use tokenbuddy::gateway;
    let v: serde_json::Value =
        serde_json::from_str(body).map_err(|e| client_error(format!("JSON 无效:{e}")))?;
    let id = v
        .get("id")
        .and_then(|x| x.as_str())
        .ok_or_else(|| client_error("参数需要 {\"id\": \"<provider id>\"}"))?;
    let cfg = gateway::remove_provider(id)?;
    Ok(serde_json::json!({
        "removed": id,
        "providers": cfg.providers.iter().map(|x| x.id.clone()).collect::<Vec<_>>(),
    })
    .to_string())
}

/// POST /api/gateway/combo — {id, chain:[provider id,...]},upsert。
#[cfg(feature = "gateway")]
fn handle_gateway_combo_save(body: &str) -> Result<String> {
    use tokenbuddy::gateway;
    let v: serde_json::Value =
        serde_json::from_str(body).map_err(|e| client_error(format!("JSON 无效:{e}")))?;
    let c: gateway::Combo = serde_json::from_value(v.clone())
        .map_err(|e| client_error(format!("combo 字段不合法:{e}")))?;
    let cfg = gateway::upsert_combo(c)?;
    Ok(serde_json::json!({
        "saved": true,
        "combos": cfg.combos.iter().map(|x| x.id.clone()).collect::<Vec<_>>(),
    })
    .to_string())
}

/// POST /api/gateway/combo/remove — {id}。
#[cfg(feature = "gateway")]
fn handle_gateway_combo_remove(body: &str) -> Result<String> {
    use tokenbuddy::gateway;
    let v: serde_json::Value =
        serde_json::from_str(body).map_err(|e| client_error(format!("JSON 无效:{e}")))?;
    let id = v
        .get("id")
        .and_then(|x| x.as_str())
        .ok_or_else(|| client_error("参数需要 {\"id\": \"<combo id>\"}"))?;
    let cfg = gateway::remove_combo(id)?;
    Ok(serde_json::json!({
        "removed": id,
        "combos": cfg.combos.iter().map(|x| x.id.clone()).collect::<Vec<_>>(),
    })
    .to_string())
}

#[cfg(feature = "gateway")]
fn gateway_check_now() -> Result<String> {
    use tokenbuddy::gateway;
    let rt = match gateway::server::global() {
        Some(rt) => rt,
        None => {
            let rt = std::sync::Arc::new(gateway::server::Runtime::new());
            gateway::server::set_global(std::sync::Arc::clone(&rt));
            rt
        }
    };
    let reports = rt.check_health();
    Ok(serde_json::json!({ "reports": reports }).to_string())
}

#[cfg(feature = "gateway")]
fn handle_gateway_key_add(body: &str) -> Result<String> {
    use tokenbuddy::gateway;
    let v: serde_json::Value =
        serde_json::from_str(body).map_err(|e| client_error(format!("JSON 无效:{e}")))?;
    let label = v
        .get("label")
        .and_then(|l| l.as_str())
        .ok_or_else(|| client_error("参数需要 {\"label\": \"工具名\"}"))?;
    let ck = gateway::add_client(label)?;
    // 明文只在这一响应里出现一次——面板拿去给用户复制/写进工具配置。
    Ok(serde_json::json!({"label": ck.label, "key": ck.key}).to_string())
}

#[cfg(feature = "gateway")]
fn handle_gateway_key_remove(body: &str) -> Result<String> {
    use tokenbuddy::gateway;
    let v: serde_json::Value =
        serde_json::from_str(body).map_err(|e| client_error(format!("JSON 无效:{e}")))?;
    let label = v
        .get("label")
        .and_then(|l| l.as_str())
        .ok_or_else(|| client_error("参数需要 {\"label\": \"工具名\"}"))?;
    let removed = gateway::remove_client(label)?;
    Ok(serde_json::json!({"removed": removed, "label": label}).to_string())
}

fn handle_fleet_config_get() -> Result<String> {
    let cfg = fleet::load_config()?;
    Ok(serde_json::json!({
        "path": fleet::config_path().to_string_lossy(),
        "config": cfg.map(|c| serde_json::json!({
            "enabled": c.enabled,
            "endpoint": c.endpoint,
            "bucket": c.bucket,
            "access_key": c.access_key,
            "secret_key": mask_secret(&c.secret_key),
            "region": c.region,
            "path_style": c.path_style,
            "host_id": c.host_id,
            "auto_push": c.auto_push,
            "auto_pull": c.auto_pull,
            "push_interval_secs": c.push_interval_secs,
            "encrypt": c.encrypt,
        })),
    })
    .to_string())
}

/// `POST /api/fleet/config` — validate and atomically write fleet.toml.
fn handle_fleet_config_save(body: &str) -> Result<String> {
    let cfg = validate_config(&ConfigForm::from_json(body)?.into_config()?)?;
    fleet::save_config(&cfg)?;
    Ok(serde_json::json!({
        "saved": true,
        "path": fleet::config_path().to_string_lossy(),
        "note": "已保存。手动 ⤓/⤒ 按钮立即生效；auto_push 后台线程需重启服务后生效。",
    })
    .to_string())
}

/// `POST /api/fleet/config-test` — try the form's values against the real
/// endpoint without saving. Same ListObjectsV2 call fleet-sync makes.
fn handle_fleet_config_test(body: &str) -> Result<String> {
    let cfg = validate_config(&ConfigForm::from_json(body)?.into_config()?)?;
    let n = fleet::test_connection(&cfg)?;
    Ok(serde_json::json!({
        "ok": true,
        "detail": format!(
            "连接成功：{} 已可达，bucket「{}」hosts/ 下现有 {} 个对象",
            cfg.endpoint, cfg.bucket, n
        ),
    })
    .to_string())
}

/// China-local wall clock for CLI output. The dashboard buckets days on the
/// same offset, so a timestamp printed here lines up with the labels on
/// screen instead of being eight hours behind them.
fn fmt_ts(ts: i64) -> String {
    let tz = chrono::FixedOffset::east_opt(8 * 3600).expect("UTC+8 is a valid offset");
    chrono::DateTime::from_timestamp(ts, 0)
        .map(|dt| {
            dt.with_timezone(&tz)
                .format("%Y-%m-%d %H:%M:%S")
                .to_string()
        })
        .unwrap_or_else(|| "未知时间".to_string())
}

/// `tokenbuddy today` — one line for the shell prompt / statusline: today's
/// consumption and the trailing week. Reads the local parquet directly (no
/// server needed); costs a couple of column scans, well under 10 ms on a
/// real store. Same numbers as `GET /api/brief`.
fn cmd_today() -> Result<()> {
    let store = Store::open()?;
    let today = store.query_summary(None, None, Some(tokenbuddy::cn_midnight(0)), None)?;
    let week = store.query_summary(None, None, Some(tokenbuddy::cn_midnight(6)), None)?;
    let mut line = format!(
        "今日 {} tokens（入 {} · 出 {} · {} 请求） · 7日 {}",
        tokenbuddy::format_tokens(today.total_tokens),
        tokenbuddy::format_tokens(today.total_input_tokens),
        tokenbuddy::format_tokens(today.total_output_tokens),
        today.total_requests,
        tokenbuddy::format_tokens(week.total_tokens),
    );
    // 投入时长:今天与 AI 实际工作的小时数(R39)。
    if let Ok(active) = store.query_active_time(Some(tokenbuddy::cn_midnight(0)), None) {
        let secs: u64 = active.days.iter().map(|d| d.active_secs).sum();
        if secs > 0 {
            line.push_str(&format!(" · 投入 {:.1}h", secs as f64 / 3600.0));
        }
    }
    // 今日收据:改了几个文件、跑了几次测试(R56 三源)。零值不出,不凑。
    {
        let start = tokenbuddy::cn_midnight(0);
        let receipts = tokenbuddy::zcode::merged_receipts(start);
        let files: usize = receipts.iter().map(|r| r.files.len()).sum();
        let tests: u64 = receipts.iter().map(|r| r.test_count).sum();
        if files > 0 || tests > 0 {
            line.push_str(&format!(" · 改 {files} 文件/{tests} 测试"));
        }
    }
    // 上下文健康:最近一次水位最高的来源——超 75% 该收尾了。
    if let Ok(latest) = store.query_context_latest() {
        if let Some(highest) = latest.iter().max_by(|a, b| {
            a.ratio
                .partial_cmp(&b.ratio)
                .unwrap_or(std::cmp::Ordering::Equal)
        }) {
            if highest.ratio >= 0.75 {
                line.push_str(&format!(
                    " · ⚠ {} 上下文 {:.0}%",
                    highest.source,
                    highest.ratio * 100.0
                ));
            }
        }
    }
    // 套餐余量接进 statusline:每个 (source, plan) 最紧的窗口,cc-switch
    // 同款「5h:34%→3小时5分」形状。同样只读,不 spawn 任何进程。
    let quota_view = tokenbuddy::quota::collect_view(false);
    let now = tokenbuddy::now_ts();
    let binding = tokenbuddy::quota::binding_windows(&quota_view.snapshots);
    if !binding.is_empty() {
        let seg: Vec<String> = binding
            .iter()
            .map(|s| {
                format!(
                    "{} {} {}:{:.0}%→{}",
                    s.source,
                    s.plan,
                    s.window,
                    s.used_percent,
                    tokenbuddy::quota::format_countdown(s.resets_at, now)
                )
            })
            .collect();
        line.push_str(&format!(" · {}", seg.join(" · ")));
    }
    // 机群套餐:各主机(上次 fleet-sync/auto-pull 拉回的 quota.json)最紧
    // 窗口,used 降序最多 3 台——跨主机的余量在终端一眼可见(R93)。
    let fq = tokenbuddy::fleet::read_fleet_quotas(&tokenbuddy::fleet::fleet_dir());
    if let Some(seg) = fleet_today_segment(&fq, now) {
        line.push_str(&seg);
    }
    println!("{line}");
    Ok(())
}

/// 纯函数:机群各主机最紧窗口拼「 · 机群 a 62%→2h b 31%」段。
/// 无主机数据 / 无可用窗口 → None(零值不出,不凑)。
fn fleet_today_segment(fq: &[tokenbuddy::fleet::FleetHostQuota], now: i64) -> Option<String> {
    let mut hosts: Vec<(String, f64, Option<i64>)> = fq
        .iter()
        .filter_map(|h| {
            let bw = tokenbuddy::quota::binding_windows(&h.snapshots);
            bw.iter()
                .max_by(|a, b| a.used_percent.total_cmp(&b.used_percent))
                .map(|w| (h.host.clone(), w.used_percent, w.resets_at))
        })
        .collect();
    hosts.sort_by(|a, b| b.1.total_cmp(&a.1));
    hosts.truncate(3);
    if hosts.is_empty() {
        return None;
    }
    let seg: Vec<String> = hosts
        .iter()
        .map(|(h, used, resets)| {
            let cd = resets
                .map(|_| format!("→{}", tokenbuddy::quota::format_countdown(*resets, now)))
                .unwrap_or_default();
            format!("{h} {used:.0}%{cd}")
        })
        .collect();
    Some(format!(" · 机群 {}", seg.join(" ")))
}

/// `tokenbuddy statusline` — Claude Code statusline provider. Claude Code
/// pipes one JSON document per refresh on stdin (schema per the official
/// statusline docs: model.display_name, workspace.current_dir,
/// rate_limits.five_hour/seven_day{used_percentage,resets_at}); we print a
/// single enriched line: model, directory, today's TokenBuddy total, the
/// claude windows from stdin plus every quota snapshot TokenBuddy read
/// locally. Read-only paths only — a statusline refresh must never spawn a
/// collector command or block on the network.
fn cmd_statusline() -> Result<()> {
    let mut body = String::new();
    {
        use std::io::Read;
        std::io::stdin().read_to_string(&mut body)?;
    }
    let line = statusline_line(&body);
    println!("{line}");
    Ok(())
}

fn statusline_line(stdin_json: &str) -> String {
    let value: serde_json::Value = serde_json::from_str(stdin_json.trim()).unwrap_or_default();
    let model = value
        .get("model")
        .and_then(|m| m.get("display_name"))
        .and_then(|v| v.as_str())
        .unwrap_or("");
    let dir = value
        .get("workspace")
        .and_then(|w| w.get("current_dir"))
        .and_then(|v| v.as_str())
        .map(|d| {
            std::path::Path::new(d)
                .file_name()
                .map(|n| n.to_string_lossy().to_string())
                .unwrap_or_else(|| d.to_string())
        })
        .unwrap_or_default();

    let mut parts: Vec<String> = Vec::new();
    if !model.is_empty() {
        parts.push(model.to_string());
    }
    if !dir.is_empty() {
        parts.push(dir);
    }

    // R99 — 当前会话上下文:stdin 的 context_window(官方 schema)。
    // used_percentage 由上游算好(入侧三项合计),早期会话可能为 null;
    // 回退用 current_usage 的入侧三项 ÷ 窗口大小,再没有就不出段——
    // 两条路都只报 Claude Code 自己说的,不猜。
    if let Some(cw) = value.get("context_window") {
        let mut pct = cw.get("used_percentage").and_then(|v| v.as_f64());
        if pct.is_none() {
            if let (Some(inp), Some(cr), Some(cw2), Some(size)) = (
                cw.pointer("/current_usage/input_tokens")
                    .and_then(|v| v.as_i64()),
                cw.pointer("/current_usage/cache_read_input_tokens")
                    .and_then(|v| v.as_i64()),
                cw.pointer("/current_usage/cache_creation_input_tokens")
                    .and_then(|v| v.as_i64()),
                cw.get("context_window_size").and_then(|v| v.as_i64()),
            ) {
                if size > 0 {
                    pct = Some((inp + cr + cw2) as f64 / size as f64 * 100.0);
                }
            }
        }
        if let Some(p) = pct {
            let warn = if p >= 75.0 { "⚠" } else { "" };
            parts.push(format!("{warn}ctx {p:.0}%"));
        }
    }

    // TokenBuddy 自家数字:今日 tokens + 上下文健康(>75% 该收尾了)。
    if let Ok(store) = Store::open() {
        if let Ok(today) = store.query_summary(None, None, Some(tokenbuddy::cn_midnight(0)), None) {
            if today.total_requests > 0 {
                parts.push(format!(
                    "今日 {}",
                    tokenbuddy::format_tokens(today.total_tokens)
                ));
            }
        }
        if let Ok(latest) = store.query_context_latest() {
            if let Some(highest) = latest.iter().max_by(|a, b| {
                a.ratio
                    .partial_cmp(&b.ratio)
                    .unwrap_or(std::cmp::Ordering::Equal)
            }) {
                if highest.ratio >= 0.75 {
                    parts.push(format!(
                        "⚠{} ctx {:.0}%",
                        highest.source,
                        highest.ratio * 100.0
                    ));
                }
            }
        }
    }

    // 窗口配额:stdin 里的 claude 限流(优先,零成本)+ TokenBuddy 套餐快照。
    let now = tokenbuddy::now_ts();
    let mut snaps: Vec<tokenbuddy::quota::QuotaSnapshot> = Vec::new();
    if let Some(limits) = value.get("rate_limits") {
        for (key, label) in [("five_hour", "5h"), ("seven_day", "7d")] {
            if let Some(w) = limits.get(key) {
                if let Some(used) = w.get("used_percentage").and_then(|v| v.as_f64()) {
                    snaps.push(tokenbuddy::quota::QuotaSnapshot {
                        source: "claude".into(),
                        plan: String::new(),
                        window: label.into(),
                        used_percent: used,
                        resets_at: w.get("resets_at").and_then(|v| v.as_i64()),
                        collected_at: now,
                        origin: "file".into(),
                    });
                }
            }
        }
    }
    let view = tokenbuddy::quota::collect_view(false);
    for s in view.snapshots {
        snaps.push(s);
    }
    for s in tokenbuddy::quota::binding_windows(&snaps) {
        let plan = if s.plan.is_empty() {
            String::new()
        } else {
            format!("{} ", s.plan)
        };
        parts.push(format!(
            "{}{}:{:.0}%→{}",
            plan,
            s.window,
            s.used_percent,
            tokenbuddy::quota::format_countdown_short(s.resets_at, now)
        ));
    }

    if parts.is_empty() {
        return "TokenBuddy".to_string();
    }
    parts.join(" | ")
}

/// `tokenbuddy report [--days N]` — a markdown digest of one window on
/// stdout. Humans skim it; the tokenbuddy-analyze skill reads it instead of
/// raw logs, which is what keeps agent self-review affordable.
/// R86 — `tokenbuddy sessions`:终端里的最近会话清单。与仪表盘
/// insights 同源同口径(分型阶梯/请求数/token 总量),按最近活动排序。
fn cmd_sessions(days: i64, top: usize, json: bool) -> Result<()> {
    let store = Store::open()?;
    // issue #136:标题必须印**生效窗口**而不是请求值——days≤1 归一为今日
    // (与 report 同一条分档),days=0/-1 曾印出「最近 0 天/最近 -1 天」的
    // 自相矛盾窗口。
    let eff = days.max(1);
    let start = if eff <= 1 {
        tokenbuddy::cn_midnight(0)
    } else {
        tokenbuddy::cn_midnight(eff - 1)
    };
    // 全量取回来只为总数;limit 给 usize::MAX,截断由这里的 last_ts 排序决定。
    let insights = store.query_insights(None, None, Some(start), None, usize::MAX)?;
    let mut rows = insights.sessions;
    let total = rows.len();
    rows.sort_by_key(|r| std::cmp::Reverse(r.last_ts));
    rows.truncate(top.max(1));
    let now = tokenbuddy::now_ts();
    if json {
        // issue #136:--json 带窗口回显,脚本可自证覆盖哪段(此前是裸数组,
        // 窗口信息只在人读的标题里)。
        let out = serde_json::json!({
            "window": {
                "window_start": start,
                "window_end": now,
                "window_kind": "cn_calendar",
            },
            "days": eff,
            "total": total,
            "sessions": rows,
        });
        println!("{}", serde_json::to_string_pretty(&out)?);
        return Ok(());
    }
    println!(
        "最近 {eff} 天 · {total} 会话(按最近活动,显示 {} 条)",
        rows.len()
    );
    for r in &rows {
        println!(
            "  {}  {}  {}  {}  {}…  {} 请求  {} tok",
            fmt_ago(r.last_ts, now),
            fmt_span(r.last_ts - r.first_ts),
            r.archetype,
            r.source,
            &r.session_id[..r.session_id.len().min(12)],
            r.requests,
            tokenbuddy::format_tokens(r.total_tokens),
        );
    }
    Ok(())
}

/// `tokenbuddy catpaw --command "<cmd>" --account <name>`（issue #19）
///
/// 妙手 CatPaw 是本仓第一个**无拆分来源**：云端只给按天 token 总量。
/// 取数那一段（HTTPS + 凭据解密）由用户命令负责——本构建无 TLS 栈，且
/// TokenBuddy 永不主动出网；本命令只负责**口径**：解析每日总量 → 算差量
/// → 落账。命令只在显式调用时运行（GET 永不 spawn）。
///
/// 差量：账本里该 (account, date) 已有的合计就是基线，只补增量——云端
/// 当天桶随用随涨，整包重发会被当成新行记两次。
fn cmd_catpaw(args: &[String]) -> Result<()> {
    use std::process::{Command, Stdio};
    use std::time::{Duration, Instant};

    let mut command = String::new();
    let mut account = String::new();
    let mut dry_run = false;
    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--command" => {
                command = args
                    .get(i + 1)
                    .cloned()
                    .ok_or_else(|| anyhow::anyhow!("--command 后面需要命令"))?;
                i += 2;
            }
            "--account" => {
                account = args
                    .get(i + 1)
                    .cloned()
                    .ok_or_else(|| anyhow::anyhow!("--account 后面需要账号名"))?;
                i += 2;
            }
            "--dry-run" => {
                dry_run = true;
                i += 1;
            }
            other => return Err(anyhow::anyhow!("未知参数：{other}")),
        }
    }
    if command.trim().is_empty() {
        return Err(anyhow::anyhow!(
            "用法：tokenbuddy catpaw --command \"<取数命令>\" --account <账号>"
        ));
    }
    if account.trim().is_empty() {
        return Err(anyhow::anyhow!(
            "--account 不能空：差量的键是 <account>_<date>"
        ));
    }

    // 跑命令（走 shell，用户的取数脚本常是一条管道）。管道在各自的线程里
    // 抽干——只 wait 会写满管道缓冲区而卡住，chatty 的子进程尤其。
    let mut child = Command::new("sh")
        .arg("-c")
        .arg(&command)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|e| anyhow::anyhow!("无法启动取数命令：{e}"))?;
    let mut out_pipe = child.stdout.take();
    let mut err_pipe = child.stderr.take();
    let drain = |pipe: &mut Option<std::process::ChildStdout>| {
        use std::io::Read;
        let mut buf = Vec::new();
        if let Some(p) = pipe.as_mut() {
            let _ = p.read_to_end(&mut buf);
        }
        buf
    };
    let out_handle = std::thread::spawn(move || drain(&mut out_pipe));
    let err_handle = std::thread::spawn(move || {
        use std::io::Read;
        let mut buf = Vec::new();
        if let Some(p) = err_pipe.as_mut() {
            let _ = p.read_to_end(&mut buf);
        }
        buf
    });
    let deadline = Instant::now() + Duration::from_secs(120);
    let status = loop {
        match child.try_wait() {
            Ok(Some(status)) => break Some(status),
            Ok(None) => {
                if Instant::now() >= deadline {
                    // 超时：杀掉整棵进程树（shell 起了子进程，只杀 shell 不够）。
                    let pid = child.id();
                    let _ = Command::new("pkill")
                        .arg("-P")
                        .arg(pid.to_string())
                        .status();
                    let _ = child.kill();
                    let _ = child.wait();
                    break None;
                }
                std::thread::sleep(Duration::from_millis(50));
            }
            Err(e) => return Err(anyhow::anyhow!("等待取数命令失败：{e}")),
        }
    };
    let stdout = out_handle.join().unwrap_or_default();
    let stderr = err_handle.join().unwrap_or_default();
    let Some(status) = status else {
        return Err(anyhow::anyhow!("取数命令超时（120s）已终止"));
    };
    if !status.success() {
        let err = String::from_utf8_lossy(&stderr);
        return Err(anyhow::anyhow!(
            "取数命令失败（exit {}）：{}",
            status,
            err.trim()
        ));
    }

    let text = String::from_utf8_lossy(&stdout);
    let points = tokenbuddy::catpaw::parse_daily_json(&text)?;
    let store = Store::open()?;
    let baselines = tokenbuddy::store::unsplit_by_session(store.parquet_path(), "catpaw")?;
    let rows = tokenbuddy::catpaw::plan_rows(&points, &account, &baselines)?;

    if rows.is_empty() {
        println!(
            "妙手 CatPaw：{} 个日期桶，云端合计 {} token，账本已是最新，无新增。",
            points.len(),
            points.iter().map(|p| p.total_tokens).sum::<u64>()
        );
        return Ok(());
    }
    let delta: u64 = rows.iter().map(|(_, r)| r.unsplit_tokens).sum();
    if dry_run {
        for (key, r) in &rows {
            println!(
                "  [dry-run] {key}  +{} token（{}）",
                r.unsplit_tokens,
                tokenbuddy::cn_day_label(r.timestamp)
            );
        }
        println!("dry-run：共 {} 行、+{} token，未落盘。", rows.len(), delta);
        return Ok(());
    }
    let written = tokenbuddy::store::append_records(store.parquet_path(), &rows)?;
    println!(
        "妙手 CatPaw：写入 {written} 行、+{} token（云端 {} 个日期桶，账本只落差量）。",
        delta,
        points.len()
    );
    Ok(())
}

/// `tokenbuddy sessions --stale` / `--prune-stale [--dry-run]` (issue #43):
/// list never-ended sessions idle past the stale line; pruning ARCHIVES
/// (`archived = 1`) — never deletes — and only on an explicit command, with
/// `--dry-run` printing what would happen first.
fn cmd_sessions_stale(prune: bool, dry_run: bool) -> Result<()> {
    let stale = tokenbuddy::hermes::stale_sessions(STALE_IDLE_DAYS)?;
    if stale.is_empty() {
        println!("没有超过 {STALE_IDLE_DAYS} 天未收尾的会话");
        return Ok(());
    }
    let now = tokenbuddy::now_ts();
    println!(
        "{} 个超过 {STALE_IDLE_DAYS} 天未收尾的会话(ended_at 为空且未归档):",
        stale.len()
    );
    for s in &stale {
        println!(
            "  {:>4} 天前  {:<8} {:>3} 条消息  {}…  {}",
            s.idle_days,
            s.source,
            s.message_count,
            &s.session_id[..s.session_id.len().min(16)],
            if s.title.is_empty() { "—" } else { &s.title },
        );
    }
    if !prune {
        println!("归档请运行:tokenbuddy sessions --prune-stale --dry-run(先预览)");
        return Ok(());
    }
    if dry_run {
        println!(
            "--dry-run:以上 {} 个会话将被归档(sessions.archived = 1,不删任何数据)。去掉 --dry-run 执行。",
            stale.len()
        );
        return Ok(());
    }
    let done = tokenbuddy::hermes::archive_stale_sessions(STALE_IDLE_DAYS)?;
    println!(
        "已归档 {} 个会话(archived = 1,数据保留,检索不再计入活跃)",
        done.len()
    );
    let _ = now;
    Ok(())
}

/// "刚刚/Nm前/Nh前/Nd前";0 = 从未活动,占位 —。
fn fmt_ago(ts: i64, now: i64) -> String {
    if ts <= 0 {
        return "—".into();
    }
    let d = (now - ts).max(0);
    if d < 60 {
        "刚刚".into()
    } else if d < 3600 {
        format!("{}m前", d / 60)
    } else if d < 86400 {
        format!("{}h前", d / 3600)
    } else {
        format!("{}d前", d / 86400)
    }
}

/// 会话跨度(墙钟):"<1m" / "45m" / "3h12m" / "2d4h"。
fn fmt_span(secs: i64) -> String {
    if secs < 60 {
        return "<1m".into();
    }
    let d = secs / 86400;
    let h = (secs % 86400) / 3600;
    let m = (secs % 3600) / 60;
    if d > 0 {
        format!("{d}d{h}h")
    } else if h > 0 {
        format!("{h}h{m:02}m")
    } else {
        format!("{m}m")
    }
}

fn cmd_report(days: i64, json: bool) -> Result<()> {
    let store = Store::open()?;
    let start = if days <= 1 {
        tokenbuddy::cn_midnight(0)
    } else {
        tokenbuddy::cn_midnight(days - 1)
    };
    let summary = store.query_summary(None, None, Some(start), None)?;
    let metrics = store.query_metrics(None, None, Some(start), None)?;
    let windows = store.query_windows()?;
    let anomalies = store.query_anomalies()?;
    let pivot = store.query_pivot(Some(start), None)?;
    let active = store.query_active_time(Some(start), None)?;
    let quota = tokenbuddy::quota::collect_view(false);
    let receipts = tokenbuddy::zcode::merged_receipts(start);
    let forecast = store.query_week_forecast()?;
    let input = tokenbuddy::report::ReportInput {
        days,
        summary,
        metrics,
        windows,
        anomalies,
        pivot,
        active,
        quota_snapshots: quota.snapshots,
        receipts,
        forecast,
        period_label: None,
        conclusion: None,
    };
    if json {
        // --json:同一份聚合结构直接序列化给脚本(ccusage 式的全出口
        // --json);markdown 渲染与 JSON 出口共享同一份数字,永不分叉。
        println!("{}", serde_json::to_string_pretty(&input)?);
        return Ok(());
    }
    print!("{}", tokenbuddy::report::render(&input));
    Ok(())
}

fn default_export_dir() -> PathBuf {
    std::env::current_dir()
        .unwrap_or_else(|_| PathBuf::from("."))
        .join(format!("tokenbuddy-export-{}", tokenbuddy::now_ts()))
}

/// `tokenbuddy export [--out DIR]` — copy the local ledger (+ context store
/// and sync bookkeeping) into a portable folder with a sha256 manifest.
fn cmd_export(out: &Path) -> Result<()> {
    let (dir, rows) = tokenbuddy::export::export_to(&tokenbuddy::data_dir(), out)?;
    println!(
        "已导出 {} 条记录到 {}\n迁移到新机器:复制该目录后运行\n  tokenbuddy import <目录> --force",
        rows,
        dir.display()
    );
    Ok(())
}

/// `tokenbuddy import DIR [--force]` — verify an export's manifest hashes,
/// then land its payload over the live store.
fn cmd_import(dir: &Path, force: bool) -> Result<()> {
    let (manifest_rows, rows) =
        tokenbuddy::export::import_from(dir, force, &tokenbuddy::data_dir())?;
    println!("已导入 {manifest_rows} 条记录(manifest 口径),落地后 {rows} 条可读。\n重启服务或重新打开仪表盘即可看到导入的数据。");
    Ok(())
}

/// `tokenbuddy doctor [--json]` — per-source diagnosis. Answers "why is my
/// tool not counted" without a dashboard: paths, readability, newest log
/// entry, expected SQLite tables, rows skipped by the blob bound.
fn cmd_doctor(json: bool) -> Result<()> {
    let report = tokenbuddy::doctor::diagnose()?;
    if json {
        println!("{}", serde_json::to_string_pretty(&report)?);
    } else {
        print!("{}", report.render());
    }
    Ok(())
}

/// R76/R109 — the post-sync catch-up. A successful sync makes sure every
/// cadence that has closed is on disk (`review`, unconditional — daily, weekly
/// and monthly), and if the user configured `alert.daily_digest` the *same*
/// daily text goes to the webhook. The artifacts are the point: they exist
/// with no webhook and without anyone clicking sync, so the dashboard has
/// something to show. The ticker does the same thing every 5 minutes; this is
/// the "I just worked, show me now" path.
fn maybe_daily_digest(store: &Store) {
    let now = tokenbuddy::now_ts();
    tokenbuddy::review::catch_up(store, now);
    let cfg = tokenbuddy::quota::load_config();
    let Some(alert) = cfg.alert else {
        return;
    };
    if !alert.daily_digest {
        return;
    }
    // 推送的是刚落地的日档,不重算——文件和 webhook 必须是同一个数字。
    let period = tokenbuddy::review::last_closed(tokenbuddy::review::Kind::Daily, now);
    push_daily_digest(
        &alert,
        &tokenbuddy::review::path_for(tokenbuddy::review::Kind::Daily, &period.key),
    );
}

/// Send one already-written report to the webhook, keyed by the day it covers
/// so a retry within the same day cannot double-post.
fn push_daily_digest(alert: &tokenbuddy::quota::AlertConfig, path: &std::path::Path) {
    let key = format!("digest|{}", tokenbuddy::cn_day_label(tokenbuddy::now_ts()));
    // 今天已发过(或正在发)就回家:判定键是「今天」,内容是「昨天」。
    // fire_once 的冷却只有 12h(默认),单靠它会让当天的第二次 sync 重复推送。
    let already_sent = std::fs::read_to_string(tokenbuddy::quota::alert_state_path())
        .ok()
        .and_then(|t| serde_json::from_str::<std::collections::BTreeMap<String, i64>>(&t).ok())
        .map(|m| m.contains_key(&key))
        .unwrap_or(false);
    if already_sent {
        return;
    }
    let Ok(text) = std::fs::read_to_string(path) else {
        return;
    };
    if tokenbuddy::quota::fire_once(&key, alert, &text, tokenbuddy::now_ts()) {
        eprintln!("[TokenBuddy] daily digest sent (yesterday)");
    }
}

/// `tokenbuddy quota` — provider-reported plan capacity on the terminal.
/// Read-only unless `--refresh`, which is the only thing that may run the
/// user-configured collector commands. Resets render as a relative countdown
/// (absolute timestamps are timezone territory the CLI refuses to enter).
fn cmd_quota(refresh: bool, json: bool) -> Result<()> {
    let view = tokenbuddy::quota::collect_view(refresh);
    if json {
        println!("{}", serde_json::to_string_pretty(&view)?);
        return Ok(());
    }
    if view.snapshots.is_empty() && view.collectors.is_empty() {
        println!("没有套餐余量可显示。");
        println!(
            "  · Codex 用户:在 Codex CLI 会话产生限流数据后自动出现(零外呼,实时读本地 rollout)"
        );
        println!(
            "  · 其他来源:在 ~/.tokenbuddy/quota.json 配置命令采集器,例如 MiniMax Token Plan:"
        );
        println!("    {{\"collectors\":[{{\"name\":\"minimax\",\"command\":\"mmx quota show --output json\",\"parser\":\"minimax\"}}]}}");
        return Ok(());
    }
    let now = tokenbuddy::now_ts();
    for snap in &view.snapshots {
        let age = (now - snap.collected_at).max(0);
        // 新鲜度按数据的真实年龄说话:文件读取也可能读到一个老缓存,
        // "实时"只属于两分钟内的读数。
        let age_text = if age < 120 {
            "实时读本地日志".to_string()
        } else if age < 3600 {
            format!("{} 分钟前采集", age / 60)
        } else if age < 86400 {
            format!("{} 小时前采集", age / 3600)
        } else {
            format!("{} 天前采集", age / 86400)
        };
        let reset = match snap.resets_at {
            Some(at) if at <= now => "已过重置点".to_string(),
            Some(at) => {
                let left = at - now;
                let text = if left >= 86400 {
                    format!("{}天{}小时", left / 86400, (left % 86400) / 3600)
                } else if left >= 3600 {
                    format!("{}小时{}分", left / 3600, (left % 3600) / 60)
                } else {
                    format!("{}分{}秒", left / 60, left % 60)
                };
                format!("{text}后重置")
            }
            None => "重置时间未知".to_string(),
        };
        println!(
            "[{}] {} · {} 窗口:已用 {:.1}%  ({reset};{age_text})",
            snap.source, snap.plan, snap.window, snap.used_percent
        );
    }
    for c in &view.collectors {
        match (&c.last_error, c.last_ok_at) {
            (Some(err), _) => println!("[{}] ⚠ 最近一次采集失败:{err}", c.name),
            (None, Some(at)) => {
                println!("[{}] 最近采集成功({} 秒前)", c.name, (now - at).max(0))
            }
            (None, None) => println!(
                "[{}] 尚未采集过(用 --refresh 或 POST /api/quota/refresh)",
                c.name
            ),
        }
    }
    Ok(())
}

/// A one-glance consumption snapshot for statuslines, SSH banners and shell
/// prompts. Two windows (today, trailing week), no breakdown tables — the
/// whole point is one small JSON that scripts can read in milliseconds.
/// Same figures as `tokenbuddy today`.
/// R109 — the closed-period reviews already on disk, newest first.
///
/// An inbox, not a renderer: reviews are written by the ticker (and by the
/// post-sync catch-up), so this GET neither renders nor syncs. `kind` selects
/// the cadence; `gaps` rides along so the dashboard can say "2 of the last 8
/// weeks have no review" instead of presenting a gappy history as continuous.
fn handle_reviews(path: &str) -> Result<String> {
    let params = parse_params(path);
    let limit = limit_param(&params, 7, 52)?;
    // 键存在即校验（#65/#66 纪律）：空串不是「用默认」，未知值不静默回落。
    reject_empty_str_params(&params, &["kind"])?;
    let kind = match params.get("kind").map(String::as_str) {
        None => tokenbuddy::review::Kind::Daily,
        Some(raw) => tokenbuddy::review::Kind::parse(raw).ok_or_else(|| {
            client_error(format!(
                "参数 kind 不认识：{raw}（可选 daily|weekly|monthly）"
            ))
        })?,
    };
    let entries = tokenbuddy::review::list(kind, limit);
    let latest = tokenbuddy::review::last_closed(kind, tokenbuddy::now_ts());
    Ok(serde_json::to_string(&serde_json::json!({
        "kind": kind.as_str(),
        "kind_cn": kind.title_cn(),
        "entries": entries,
        "latest": latest.key,
        "latest_title": latest.title,
        "window": limit,
        "gaps": tokenbuddy::review::gaps(kind, &latest.key, limit),
        "cap": kind.cap(),
        "kinds": tokenbuddy::review::Kind::ALL
            .iter()
            .map(|k| serde_json::json!({"kind": k.as_str(), "label": k.title_cn(), "cap": k.cap()}))
            .collect::<Vec<_>>(),
    }))?)
}

fn handle_brief(store: &Store, path: &str) -> Result<String> {
    let params = parse_params(path);
    // issue #231:brief 与兄弟端点 summary 同一条过滤纪律——source=/model=
    // 走 filters_from(空串/未知源 400,all 哨兵),过滤真下推到
    // query_summary;此前两键被当没传,问 zcode 答全量 91M(summary 同值
    // 真值 0),未知值静默 200 全量。
    let f = filters_from(path)?;
    let host = std::env::var("TOKENBUDDY_HOST_ID").unwrap_or_else(|_| whoami_fallback());
    let windows = [
        ("today", tokenbuddy::cn_midnight(0)),
        ("week", tokenbuddy::cn_midnight(6)),
    ];
    let mut out = serde_json::Map::new();
    out.insert(
        "host".into(),
        serde_json::Value::String(
            params
                .get("host")
                .cloned()
                .filter(|h| !h.is_empty())
                .unwrap_or(host),
        ),
    );
    out.insert(
        "generated_at".into(),
        serde_json::json!(tokenbuddy::now_ts()),
    );
    // issue #188:requests 分母的降级信号——brief 与 summary 同源,标志同带。
    out.insert(
        "requests_are_row_counts".into(),
        serde_json::json!(store.requests_are_row_counts()),
    );
    for (name, start) in windows {
        let s = store.query_summary(f.source.as_deref(), f.model.as_deref(), Some(start), None)?;
        out.insert(
            name.into(),
            serde_json::json!({
                // issue #29:窗口锚点——「近 7 天」= cn_midnight(6) 起算的
                // 7 个中国本地自然日,与 summary?timeRange=7d 完全同口径。
                "window_start": start,
                "window_days": if name == "today" { 1 } else { 7 },
                "requests": s.total_requests,
                "input": s.total_input_tokens,
                "output": s.total_output_tokens,
                "cache_read": s.total_cache_read_tokens,
                "cache_creation": s.total_cache_creation_tokens,
                "total": s.total_tokens,
                "credits": s.total_credits,
            }),
        );
    }
    // 套餐余量:每个 (source, plan) 只带最紧的那个窗口——statusline 要的
    // 就是"哪个快用完"。只读路径,一个进程都不 spawn(statusline 对延迟
    // 和副作用都零容忍)。
    let quota_view = tokenbuddy::quota::collect_view(false);
    let binding = tokenbuddy::quota::binding_windows(&quota_view.snapshots);
    if !binding.is_empty() {
        out.insert("quota".into(), serde_json::json!(binding));
    }
    // 投入时长(今日):R39 的墙钟事实,statusline 一并展示。
    if let Ok(active) = store.query_active_time(Some(tokenbuddy::cn_midnight(0)), None) {
        let secs: u64 = active.days.iter().map(|d| d.active_secs).sum();
        if secs > 0 {
            out.insert("active_secs_today".into(), serde_json::json!(secs));
        }
    }
    Ok(serde_json::Value::Object(out).to_string())
}

fn whoami_fallback() -> String {
    std::env::var("USER")
        .or_else(|_| std::env::var("USERNAME"))
        .unwrap_or_else(|_| "local".into())
}

/// `GET /api/status` — the one call that lets the header be honest instead of
/// guessing: how many rows the store holds, when it was last refreshed, how
/// long that took, which collectors can see a log directory, and which ones
/// failed last time. The dashboard's first-run prompt and source-health
/// panel are both driven from here.
fn handle_status(store: &Store, context: &ContextHandle) -> Result<String> {
    // binary_mtime 是进程陈旧的权威证据（issue #17 / PR #21）：macOS 下
    // rename 换 inode，已在跑的进程仍持有旧镜像，version 区分不了它。
    let binary_mtime = std::env::current_exe()
        .ok()
        .and_then(|p| p.metadata().ok())
        .and_then(|m| m.modified().ok())
        .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
        .map(|d| d.as_secs());
    let body = serde_json::json!({
        "version": env!("CARGO_PKG_VERSION"),
        "build_commit": env!("TOKENBUDDY_BUILD_COMMIT"),
        "build_time": env!("TOKENBUDDY_BUILD_TIME").parse::<u64>().unwrap_or(0),
        "binary_mtime": binary_mtime,
        "records": store.record_count().unwrap_or(0),
        "data_file": store.parquet_path().to_string_lossy(),
        "state": store.state(),
        "sources": store.source_status(),
        "index": context.index_stats(),
        "fleet_enabled": fleet::load_config().ok().flatten().is_some_and(|c| c.enabled),
        // issue #102:共享账本被旧实例按旧 schema 重写时,缺列在此可见
        // (按值查零看不到列级丢失)。非空数组即账本降级,需处理旧实例。
        // 注意它读的是「当下」的文件——open 时迁移已把降级愈合,#110 的
        // 三件套补启动路径:迁移前缺列快照、requests-是-行数标志、迁移痕迹。
        "ledger_schema_missing": store.ledger_schema_missing(),
        "ledger_missing_at_open": store.ledger_missing_at_open(),
        "ledger_requests_are_row_counts": store.requests_are_row_counts(),
        "ledger_migrations": store.ledger_migrations(),
    });
    Ok(body.to_string())
}

/// `tokenbuddy status` — the same facts without opening a browser, so the
/// answer to "is it running / has it synced" is available over SSH and in a
/// shell prompt.
/// R108:网关子命令。status 读配置+账本统计;on/off 改配置(运行中的
/// serve 用面板开关即时生效);probe 真探一轮上游;key/setup/restore 见
/// gateway 模块。本构建若未编译网关(--no-default-features),人话拒绝。
#[cfg(feature = "gateway")]
fn cmd_gateway(args: &[String]) -> Result<()> {
    use tokenbuddy::gateway;
    let sub = args.first().map(String::as_str).unwrap_or("status");
    match sub {
        "status" => {
            let cfg = match gateway::load_config_strict() {
                Ok(c) => c,
                Err(e) => {
                    println!(
                        "gateway.json 读不了:{e:#}\n  修它或删掉它,或 `tokenbuddy gateway on`(自动隔离坏文件后重写)"
                    );
                    anyhow::bail!("gateway.json 无法解析");
                }
            };
            println!(
                "网关 {}  监听 {}  providers {}  客户端密钥 {}",
                if cfg.enabled { "已启用" } else { "未启用" },
                cfg.listen,
                cfg.providers.len(),
                gateway::load_clients()?.len()
            );
            for p in &cfg.providers {
                println!(
                    "  · {:<18} {:<9} {}  models {}",
                    p.id,
                    p.protocol,
                    p.base_url,
                    if p.models.is_empty() {
                        "(全部)".to_string()
                    } else {
                        p.models.join(",")
                    }
                );
            }
            for c in &cfg.combos {
                println!("  ⇒ combo {:<12} {}", c.id, c.chain.join(" → "));
            }
            let store = Store::open()?;
            if let Some(stat) = store
                .query_source_ledger_stats()?
                .into_iter()
                .find(|s| s.source == "gateway")
            {
                println!(
                    "  账本 {} 行,最新 {}",
                    stat.rows,
                    crate::fmt_ts(stat.latest_ts)
                );
            } else {
                println!("  账本尚无网关行(经网关发一次请求并 sync 后出现)");
            }
            println!("  运行状态看面板「网关」页或 /api/gateway(独立进程查不到在线状态)");
        }
        "on" | "off" => {
            let enabled = sub == "on";
            // 坏 gateway.json 曾把 on/off 也堵死(裸 serde 错误,enabled 写
            // 不进去,网关起不来):隔离坏文件再从默认配置出发,旧文件留着。
            let healed = gateway::quarantine_broken_config()?;
            let mut cfg = gateway::load_config_strict()?;
            cfg.enabled = enabled;
            cfg.save()?;
            if let Some(broken) = healed {
                println!(
                    "  ⚠ 原 gateway.json 解析失败,已隔离为 {}",
                    broken.display()
                );
            }
            println!(
                "gateway.enabled = {enabled} 已写入 {}\n  {}",
                gateway::config_path().display(),
                if enabled {
                    "重启 serve 或在面板「网关」页开关即时生效"
                } else {
                    "运行中的网关会在面板关闭或 serve 重启后释放内存"
                }
            );
        }
        "detect" => {
            let findings = gateway::detect();
            if findings.is_empty() {
                println!("本机没有找到 Qoder 的任何安装痕迹(~/.qoder-cn、~/.qoder、~/.qoder-cli、桌面版数据目录)。");
                println!("手动接入:`tokenbuddy gateway provider add qoder-sub --protocol qoder --key-file keys/qoder.key --key-stdin`");
            }
            for f in &findings {
                println!("· {}  [{}]", f.label, f.kind);
                println!("    {}", f.path.display());
                println!("    {}", f.detail);
            }
            if findings
                .iter()
                .any(|f| f.kind == "home" || f.kind == "install")
            {
                println!("\n把 Qoder 订阅接成网关上游(三步):");
                println!("  1. PAT 从 qoder.cn/account/integrations 签发(pt-…;本地凭据是系统钥匙串密文,探测拿不到)");
                println!("  2. tokenbuddy gateway provider add qoder-sub --protocol qoder --deployment cn --key-file keys/qoder.key --key-stdin  < pat.txt");
                println!("  3. tokenbuddy gateway probe   # 能列目录即通");
            }
        }
        "provider" => {
            provider_cmd(&args[1..])?;
        }
        "combo" => {
            combo_cmd(&args[1..])?;
        }
        "probe" => {
            let reports = gateway::server::Runtime::new().check_health();
            if reports.is_empty() {
                println!(
                    "gateway.json 里还没有 provider;先配一个:\n  tokenbuddy gateway provider add <id> --protocol openai --base-url https://api.minimaxi.com/v1 --key-file keys/mm.key --key-stdin\n  (Qoder 订阅:--protocol qoder;探测安装:`tokenbuddy gateway detect`)"
                );
            }
            for r in reports {
                println!(
                    "  {:<18} {:<12} {:>5}ms  {}",
                    r.provider,
                    r.state.as_str(),
                    r.latency_ms.unwrap_or(0),
                    r.detail
                );
            }
        }
        "key" => {
            let action = args.get(1).map(String::as_str).unwrap_or("list");
            match action {
                "add" => {
                    let label = args
                        .get(2)
                        .ok_or_else(|| anyhow::anyhow!("用法:gateway key add <标签>"))?;
                    let ck = gateway::add_client(label)?;
                    println!("已签发(只显示这一次,明文只进这一行和你的工具配置):");
                    println!("  {}\n  标签:{}", ck.key, ck.label);
                }
                "list" => {
                    for c in gateway::load_clients()? {
                        println!(
                            "  {:<16} {}  签发于 {}",
                            c.label,
                            gateway::mask_key(&c.key),
                            crate::fmt_ts(c.created_at)
                        );
                    }
                }
                "remove" => {
                    let label = args
                        .get(2)
                        .ok_or_else(|| anyhow::anyhow!("用法:gateway key remove <标签>"))?;
                    if gateway::remove_client(label)? {
                        println!("已移除 {label}(用这把密钥的工具下次请求将 401)");
                    } else {
                        println!("没有标签为 {label} 的密钥");
                    }
                }
                other => anyhow::bail!("gateway key {other}? 支持 add/list/remove"),
            }
        }
        "setup" => {
            let tool = args
                .get(1)
                .ok_or_else(|| anyhow::anyhow!("用法:gateway setup <claude|zcode|codex|opencode>"))?;
            println!("{}", gateway::setup::run(tool)?);
        }
        "restore" => {
            let tool = args
                .get(1)
                .ok_or_else(|| anyhow::anyhow!("用法:gateway restore <claude|zcode|codex>"))?;
            println!("{}", gateway::setup::restore(tool)?);
        }
        other => anyhow::bail!(
            "gateway {other}? 支持:status | on | off | detect | provider add/remove/set-key | combo add/remove | probe | key add/list/remove | setup <工具> | restore <工具>"
        ),
    }
    Ok(())
}

/// `gateway provider …` — 上游逐条配置(网关人工配置)。key 不进命令行
/// 参数(shell history 会留痕):--key-stdin 从管道读,或事后 set-key。
#[cfg(feature = "gateway")]
fn provider_cmd(args: &[String]) -> Result<()> {
    use tokenbuddy::gateway;
    let action = args.first().map(String::as_str).unwrap_or("list");
    let flag = |name: &str| -> Option<String> {
        args.iter()
            .position(|a| a == name)
            .and_then(|i| args.get(i + 1))
            .cloned()
    };
    let has = |name: &str| args.iter().any(|a| a == name);
    match action {
        "add" | "set" => {
            let id = args
                .get(1)
                .filter(|a| !a.starts_with("--"))
                .cloned()
                .ok_or_else(|| {
                    anyhow::anyhow!(
                        "用法:gateway provider add <id> --protocol openai|anthropic|qoder --key-file <相对路径> [--base-url URL] [--models a,b] [--alias k=v]… [--deployment cn|global] [--dialects d1,d2] [--user-id u] [--key-stdin]"
                    )
                })?;
            let protocol = flag("--protocol")
                .ok_or_else(|| anyhow::anyhow!("--protocol 必填(openai|anthropic|qoder)"))?;
            let key_file = flag("--key-file").ok_or_else(|| {
                anyhow::anyhow!("--key-file 必填(data_dir 下相对路径,如 keys/mm.key)")
            })?;
            let aliases: std::collections::HashMap<String, String> = args
                .iter()
                .zip(args.iter().skip(1))
                .filter(|(a, _)| a.as_str() == "--alias")
                .filter_map(|(_, v)| {
                    v.split_once('=')
                        .map(|(k, x)| (k.to_string(), x.to_string()))
                })
                .collect();
            let p = gateway::Provider {
                id: id.clone(),
                protocol,
                base_url: flag("--base-url").unwrap_or_default(),
                key_file,
                models: flag("--models")
                    .map(|m| {
                        m.split(',')
                            .map(|s| s.trim().to_string())
                            .filter(|s| !s.is_empty())
                            .collect()
                    })
                    .unwrap_or_default(),
                aliases,
                user_id: flag("--user-id").unwrap_or_default(),
                deployment: flag("--deployment").unwrap_or_else(|| "cn".to_string()),
                dialects: flag("--dialects")
                    .map(|m| {
                        m.split(',')
                            .map(|s| s.trim().to_string())
                            .filter(|s| !s.is_empty())
                            .collect()
                    })
                    .unwrap_or_default(),
            };
            if has("--key-stdin") {
                use std::io::Read;
                let mut key = String::new();
                std::io::stdin().read_to_string(&mut key)?;
                gateway::write_key_file(&p.key_file, &key)?;
                println!(
                    "密钥已写入 {}/{}(0600)",
                    tokenbuddy::data_dir().display(),
                    p.key_file
                );
            } else if gateway::upstream_key(&p.key_file).is_err() {
                anyhow::bail!(
                    "密钥文件 {}/{} 不存在:加 --key-stdin 从管道喂入,或自己放好再跑",
                    tokenbuddy::data_dir().display(),
                    p.key_file
                );
            }
            gateway::upsert_provider(p)?;
            println!("provider {id} 已写入 {}", gateway::config_path().display());
            println!("  验证:tokenbuddy gateway probe");
        }
        "remove" => {
            let id = args
                .get(1)
                .ok_or_else(|| anyhow::anyhow!("用法:gateway provider remove <id>"))?;
            gateway::remove_provider(id)?;
            println!("provider {id} 已移除(密钥文件保留,需要就手动删)");
        }
        "set-key" => {
            let id = args.get(1).ok_or_else(|| {
                anyhow::anyhow!("用法:gateway provider set-key <id>(密钥从 stdin 读)")
            })?;
            let cfg = gateway::load_config_strict()?;
            let p = cfg
                .providers
                .iter()
                .find(|p| p.id == *id)
                .ok_or_else(|| anyhow::anyhow!("没有 id 为 {id} 的 provider"))?;
            use std::io::Read;
            let mut key = String::new();
            std::io::stdin().read_to_string(&mut key)?;
            gateway::write_key_file(&p.key_file, &key)?;
            println!("provider {id} 的密钥已更新({})", p.key_file);
        }
        "list" => {
            provider_list()?;
        }
        _ => {
            provider_list()?;
        }
    }
    Ok(())
}

#[cfg(feature = "gateway")]
fn provider_list() -> Result<()> {
    use tokenbuddy::gateway;
    let cfg = gateway::load_config_strict()?;
    if cfg.providers.is_empty() {
        println!("还没有 provider。示例:");
        println!(
            "  tokenbuddy gateway provider add minimax --protocol openai --base-url https://api.minimaxi.com/v1 --key-file keys/mm.key --models MiniMax-M3.1-Flash-Preview --dialects include_usage,cached_tokens_in_details --key-stdin"
        );
    }
    for p in &cfg.providers {
        println!(
            "  {:<18} {:<9} {}  models {}",
            p.id,
            p.protocol,
            p.base_url,
            if p.models.is_empty() {
                "(全部)".to_string()
            } else {
                p.models.join(",")
            }
        );
    }
    Ok(())
}

/// `gateway combo …` — 回退链配置。链的顺序即优先级(P1 先取首个可服务者)。
#[cfg(feature = "gateway")]
fn combo_cmd(args: &[String]) -> Result<()> {
    use tokenbuddy::gateway;
    let action = args.first().map(String::as_str).unwrap_or("list");
    match action {
        "add" | "set" => {
            let id = args
                .get(1)
                .filter(|a| !a.starts_with("--"))
                .cloned()
                .ok_or_else(|| {
                    anyhow::anyhow!("用法:gateway combo add <id> <provider1,provider2,…>")
                })?;
            let chain = args
                .get(2)
                .ok_or_else(|| anyhow::anyhow!("chain 必填:逗号分隔的 provider id,顺序即优先级"))?
                .split(',')
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
                .collect();
            gateway::upsert_combo(gateway::Combo {
                id: id.clone(),
                chain,
            })?;
            println!("combo {id} 已写入 {}", gateway::config_path().display());
        }
        "remove" => {
            let id = args
                .get(1)
                .ok_or_else(|| anyhow::anyhow!("用法:gateway combo remove <id>"))?;
            gateway::remove_combo(id)?;
            println!("combo {id} 已移除");
        }
        _ => {
            let cfg = gateway::load_config_strict()?;
            if cfg.combos.is_empty() {
                println!("还没有 combo(无链时网关按模型名单选上游)。示例:");
                println!("  tokenbuddy gateway combo add default p1,p2");
            }
            for c in &cfg.combos {
                println!("  {:<12} {}", c.id, c.chain.join(" → "));
            }
        }
    }
    Ok(())
}

#[cfg(not(feature = "gateway"))]
fn cmd_gateway(_args: &[String]) -> Result<()> {
    anyhow::bail!("本构建未编译网关(--no-default-features);用默认 features 重新构建即可")
}

fn cmd_status() -> Result<()> {
    let store = Store::open()?;
    let state = store.state();
    let records = store.record_count()?;
    println!("TokenBuddy {}", env!("CARGO_PKG_VERSION"));
    println!("  数据文件  {}", store.parquet_path().display());
    println!("  记录数    {records}");
    match state.last_sync_at {
        Some(at) => println!(
            "  上次同步  {}（{} · 新增 {} 条 · {:.1}s）",
            crate::fmt_ts(at),
            state.last_sync_mode.as_deref().unwrap_or("?"),
            state.last_sync_imported.unwrap_or(0),
            state.last_sync_duration_ms.unwrap_or(0) as f64 / 1000.0
        ),
        None => println!("  上次同步  从未同步过"),
    }
    let found: Vec<String> = store
        .source_status()
        .into_iter()
        .filter(|s| s.present)
        .map(|s| s.label)
        .collect();
    println!(
        "  检测到    {}",
        if found.is_empty() {
            "没有找到任何 agent 日志目录".to_string()
        } else {
            found.join(" / ")
        }
    );
    for e in &state.last_sync_errors {
        println!("  ⚠ {} 采集失败：{}", e.source, e.message);
    }
    // 套餐与收据:两条一行式支线,读不到就说没有,永不因它们失败。
    let quota_view = tokenbuddy::quota::collect_view(false);
    if quota_view.snapshots.is_empty() {
        println!("  套餐余量  未配置(Codex/Claude 文件源自动生效,其他见 quota.json)");
    } else {
        println!(
            "  套餐余量  {} 个窗口(quota --refresh 更新)",
            quota_view.snapshots.len()
        );
    }
    let receipts = tokenbuddy::zcode::work_receipts(tokenbuddy::cn_midnight(6))
        .into_iter()
        .chain(tokenbuddy::claude::work_receipts(tokenbuddy::cn_midnight(
            6,
        )))
        .chain(tokenbuddy::opencode::work_receipts(
            tokenbuddy::cn_midnight(6),
        ))
        .count();
    println!("  工作收据  近 7 天 {} 个会话(work-receipts)", receipts);
    Ok(())
}

/// `tokenbuddy fleet-sync` — pull every host's parquet from the bucket.
fn cmd_fleet_sync() -> Result<()> {
    let cfg = fleet::require_config()?;
    let out = fleet::pull_all(&cfg)?;
    if out.downloaded.is_empty() && out.skipped.is_empty() {
        println!("bucket 中还没有任何主机数据");
        return Ok(());
    }
    // Issue #38: the outcome entries already carry host/object labels —
    // stamping every one with "/data.parquet" mislabeled quota.json pulls.
    for item in &out.downloaded {
        println!("下载 {item}");
    }
    for item in &out.skipped {
        println!("跳过 {item}（未变化）");
    }
    Ok(())
}

/// `POST /api/fleet/pull` — the dashboard button form of `cmd_fleet_sync`.
fn handle_fleet_pull() -> Result<String> {
    let cfg = fleet::require_config()?;
    let out = fleet::pull_all(&cfg)?;
    Ok(serde_json::to_string(&out)?)
}

/// `GET /api/fleet/summary?timeRange=&source=&model=&host=` — fleet totals,
/// per-host rows and the host × source matrix in one call.
/// issue #118:#109 给 exclude_hosts 只接了 fleet/summary 一个端点,同族
/// metrics/models 静默忽略同一参数(200+全量,同面板两数字互相矛盾)。
/// 抽成三端点共用的解析:空串/空项按同一条空值纪律判 400。
fn exclude_hosts_param(path: &str) -> Result<Vec<String>> {
    let params = parse_params(path);
    let mut exclude_hosts: Vec<String> = Vec::new();
    if let Some(list) = params.get("exclude_hosts") {
        if list.trim().is_empty() {
            return Err(client_error(
                "参数 exclude_hosts 的值不能为空：省略该参数表示不排除任何主机",
            ));
        }
        for h in list.split(',') {
            let h = h.trim();
            if h.is_empty() {
                return Err(client_error(
                    "参数 exclude_hosts 不能含空项：主机名以逗号分隔，如 mac-air,flip6",
                ));
            }
            exclude_hosts.push(h.to_string());
        }
    }
    Ok(exclude_hosts)
}

fn handle_fleet_summary(store: &Store, path: &str) -> Result<String> {
    let f = filters_from(path)?;
    let exclude_hosts = exclude_hosts_param(path)?;
    let summary = store.query_fleet_summary(
        f.host.as_deref(),
        f.source.as_deref(),
        f.model.as_deref(),
        f.date_start,
        f.date_end,
        &exclude_hosts,
    )?;
    with_window(serde_json::to_string(&summary)?, &f)
}

/// `GET /api/fleet/metrics?...` — latency/cache panel keyed by host.
fn handle_fleet_metrics(store: &Store, path: &str) -> Result<String> {
    let f = filters_from(path)?;
    let exclude_hosts = exclude_hosts_param(path)?;
    let metrics = store.query_fleet_metrics(
        f.host.as_deref(),
        f.source.as_deref(),
        f.model.as_deref(),
        f.date_start,
        f.date_end,
        &exclude_hosts,
    )?;
    with_window(serde_json::to_string(&metrics)?, &f)
}

/// `GET /api/fleet/models?...` — per-model comparison across hosts.
fn handle_fleet_models(store: &Store, path: &str) -> Result<String> {
    let f = filters_from(path)?;
    let exclude_hosts = exclude_hosts_param(path)?;
    let models = store.query_fleet_models(
        f.host.as_deref(),
        f.source.as_deref(),
        f.model.as_deref(),
        f.date_start,
        f.date_end,
        &exclude_hosts,
    )?;
    with_window(serde_json::to_string(&models)?, &f)
}

fn time_range_start(time_range: Option<&str>) -> Option<i64> {
    // issue #162:all/today/Nd 哨兵大小写不敏感——model/host 已被 #147 归一,
    // source/timeRange 落下后,同一字面量与 MCP 通道分叉(7 个字符的差异
    // 就是「全量」与 400 的区别)。
    let time_range = time_range.map(|s| s.trim().to_ascii_lowercase());
    let days_ago = match time_range.as_deref() {
        Some("today") => 0,
        // 7d/30d/90d 是 Nd 的特例；任意 1–365 天的窗口都直接接受（issue #22
        // Bug 4——“近两周”不该被迫绕道 30d）。
        Some(tr) if tr.ends_with('d') => match tr[..tr.len() - 1].parse::<u32>() {
            // Nd = 含今天的 N 个中国本地自然日(1d = 今天),与 /api/brief 的
            // week = cn_midnight(6) 同口径——此前用 cn_midnight(n) 实际覆盖
            // 8 天,正是 #29 里 brief.week 比 summary?7d 少一截的根因。
            Ok(n) if (1..=365).contains(&n) => n as i64 - 1,
            _ => return None,
        },
        _ => return None,
    };
    Some(tokenbuddy::cn_midnight(days_ago))
}

/// The `timeRange` / `source` / `model` triple every report endpoint accepts.
#[derive(Debug)]
struct Filters {
    date_start: Option<i64>,
    date_end: Option<i64>,
    source: Option<String>,
    model: Option<String>,
    /// Fleet-only: narrow to one pulled host; "all"/absent means every host.
    /// Local endpoints ignore it.
    host: Option<String>,
}

/// No endpoint currently accepts an upper bound, but the field keeps the
/// call sites uniform and is what the digest's equal-length windows rely on.
/// An unrecognized non-empty `timeRange` is a client error, not a silent
/// "all time" — callers building watchdogs must be able to tell a typo from
/// a real window (issue #6/#12: 参数校验不一致).
fn filters_from(path: &str) -> Result<Filters> {
    let params = parse_params(path);
    // Issue #36：键存在但值为空串 = 400，不是静默全量。此前 `source=` 与
    // 缺参等价（体谅「序列化器总把可选参数带上」的客户端），但那让任何一处
    // 意外为空的变量把过滤悄悄退化成全量账单；dashboard 已同步改为省略空
    // 参数，调用方要么不传键、要么传显式的 all。未知源名报 400 并列出合法
    // id（issue #24），匹配大小写不敏感（issue #30 Bug 5）。
    for key in ["source", "model", "timeRange", "host"] {
        // #78 把空白值并进同一条空值纪律:%20 曾穿过 is_empty 闸门,
        // model=%20 以精确匹配语义静默滤出 0 行。
        if params
            .get(key)
            .map(|v| v.trim().is_empty())
            .unwrap_or(false)
        {
            return Err(client_error(format!(
                "参数 {key} 的值不能为空或纯空白：省略该参数表示不过滤（显式的无过滤值是 all）"
            )));
        }
    }
    let source = match params.get("source").map(|s| s.as_str()).map(str::trim) {
        None | Some("") => None,
        Some(s) if s.eq_ignore_ascii_case("all") => None,
        Some(s) => {
            let lowered = s.to_ascii_lowercase();
            if tokenbuddy::SOURCE_NAMES.contains(&lowered.as_str()) {
                Some(lowered)
            } else {
                return Err(client_error(format!(
                    "参数 source 必须是 {} 或 all，得到 “{}”",
                    tokenbuddy::SOURCE_NAMES.join("|"),
                    s
                )));
            }
        }
    };
    // issue #75:model 与 source/host 同认 all 哨兵——空串 400 的文案亲口
    // 指定「显式的无过滤值是 all」,但 model 分支没翻译它,"all" 被当成
    // 字面模型名透传给(当时的)子串匹配,账本里没有模型叫 all,整本账
    // 静默归零。三个键现在同一个语义:省略或 all = 不过滤。
    // issue #147:model/host 与 source 同一条哨兵纪律——all 大小写不敏感,
    // host 去首尾空白;值本身的大小写不归一,匹配端(store 行过滤/fleet
    // 主机名)做大小写不敏感比较。
    let model = match params.get("model").map(|s| s.as_str()).map(str::trim) {
        None => None,
        Some(m) if m.eq_ignore_ascii_case("all") => None,
        Some(m) => Some(m.to_string()),
    };
    let host = match params.get("host").map(|s| s.as_str()).map(str::trim) {
        None => None,
        Some(h) if h.eq_ignore_ascii_case("all") => None,
        Some(h) => Some(h.to_string()),
    };
    let date_start = match params
        .get("timerange")
        .map(|s| s.as_str())
        .map(str::trim)
        .map(|s| s.to_ascii_lowercase())
    {
        None => Ok(None),
        other => {
            // 空串/纯空白不在哨兵内——走非法路径 400(#36/#78 的空值纪律)。
            let is_all = other.as_ref().is_some_and(|v| v == "all");
            if is_all {
                Ok(None)
            } else {
                time_range_start(other.as_deref())
                    .map(Some)
                    .ok_or_else(|| {
                        client_error(format!(
                            "参数 timeRange 必须是 all|today|Nd（N 为 1–365 整数，如 7d|14d|30d），得到 “{}”",
                            other.as_deref().unwrap_or_default()
                        ))
                    })
            }
        }
    }?;
    Ok(Filters {
        date_start,
        // issue #108:#104 的写侧(未来日期锚该日 00:00)让账本里重新有了
        // ts > now 的行,而这条统一入口此前只有下界没有上界——summary/
        // brief/timeline/models/metrics 全部放行未来行,digest 却把 now 当
        // 上界,同一笔账两个端点差 900×;with_window 声明的 window_end=墙钟
        // 与实际过滤也不一致(响应自相矛盾)。有界 timeRange 一律封到当下,
        // all 保持真正的全量(与 digest 口径自动一致)。
        date_end: date_start.map(|_| tokenbuddy::now_ts()),
        source,
        model,
        host,
    })
}

fn handle_summary(store: &Store, path: &str) -> Result<String> {
    reject_unsupported_days(path)?;
    let f = filters_from(path)?;
    let summary = store.query_summary(
        f.source.as_deref(),
        f.model.as_deref(),
        f.date_start,
        f.date_end,
    )?;
    with_window(serde_json::to_string(&summary)?, &f)
}

/// issue #29:窗口锚点。所有带窗口的响应带 `window`(start/end/kind),
/// 「7d」到底是哪 7 天不再需要调用方自己猜;brief.week 与
/// summary?timeRange=7d 的口径对齐也因此可核对——两边都是 cn_midnight(6)
/// 起算的同一自然日窗口。
fn with_window(json: String, f: &Filters) -> Result<String> {
    let mut v: serde_json::Value = serde_json::from_str(&json)?;
    // #29 给对象响应补 window 锚点；timeline 的顶层数组做 IndexMut 会直接
    // panic（box 实测 /api/timeline 任意窗口 500）——数组原样返回，window
    // 只由对象响应携带。
    if v.is_object() {
        v["window"] = serde_json::json!({
            "window_start": f.date_start,
            "window_end": f.date_end.unwrap_or(tokenbuddy::now_ts()),
            "window_kind": if f.date_start.is_some() { "cn_calendar" } else { "all_time" },
        });
    }
    Ok(serde_json::to_string(&v)?)
}

/// `GET /api/context/search?q=...&source=&role=&project=&days=&limit=&offset=` —
/// full-text search over the conversation index. `days` snaps to
/// China-local midnights like every other time filter; `project` takes a
/// `project_label` value as listed by `/api/context/stats`; `offset`
/// pages over the final (post top-up) hit list, 0–10000.
/// issue #60:`source=artifact` 是采集源白名单之外的合法值——产物正文是
/// 语料的一个源,但它不是账本采集源,不进 SOURCE_NAMES。
fn handle_context_search(context: &ContextHandle, path: &str) -> Result<String> {
    let params = parse_params(path);
    // issue #172:q 必填非空——与 MCP(必填参数)及 #36 空值纪律一致;曾
    // 静默执行空查询并往持久检索日志写空行,污染 quality 统计。
    let q = params.get("q").cloned().unwrap_or_default();
    if q.trim().is_empty() {
        return Err(client_error(
            "参数 q 的值不能为空或纯空白：省略该参数同样是错误（搜索必须有检索词）",
        ));
    }
    // issue #68/#73：q 内联过滤语法(days:/source:/role:/project:/session:)
    // 与 URL 参数同一条纪律，解析器对非法/空值/越界直接 Err，这里转 400——
    // 任何一个过滤键都不得静默降级成检索词（那会让结果集反而变大）。
    if let Err(e) = context::parse_query_syntax(&q) {
        return Err(client_error(e));
    }
    // issue #66：字符串键空串判 400，与 filters_from（#36）同构——本
    // handler 不走 filters_from，#36/#51 的拦截在此曾全部漏网（source=/
    // role=/project=/session= 与缺参同解，调用方无法区分「拼错」与「没拼」）。
    reject_empty_str_params(
        &params,
        &["source", "role", "project", "session", "exclude_session"],
    )?;
    // issue #86：model=/host= 不被本端点支持——全文检索索引里没有模型与
    // 主机维度，此前任何值（含拼错的）都被当没传，静默返回未过滤全量，
    // 调用方把「全模型的账」读成「该模型的账」。显式拒绝而非实现：
    // 支持它需要索引加列，那是另一个提案；先让拼错可被发现。
    for key in ["model", "host"] {
        if params.contains_key(key) {
            let dim = if key == "model" { "模型" } else { "主机" };
            return Err(client_error(format!(
                "参数 {key} 不被 /api/context/search 支持（全文检索索引没有{dim}维度，{key}= 过滤只在账本端点有效）"
            )));
        }
    }
    // 与账本端点同一条白名单规则（issue #24）：搜索通道静默空结果更
    // 危险——调用方会把「没采」读成「没说过」。大小写不敏感（issue #30
    // Bug 5），归一成小写再过白名单;artifact 是 #60 加的语料源,同等放行。
    let source = match params.get("source").map(|s| s.as_str()).map(str::trim) {
        None | Some("") => None,
        Some(v) if v.eq_ignore_ascii_case("all") => None,
        Some(s) => {
            let lowered = s.to_ascii_lowercase();
            if lowered == "artifact" || tokenbuddy::SOURCE_NAMES.contains(&lowered.as_str()) {
                Some(lowered)
            } else {
                return Err(client_error(format!(
                    "参数 source 必须是 {}|artifact 或 all，得到 “{}”",
                    tokenbuddy::SOURCE_NAMES.join("|"),
                    s
                )));
            }
        }
    };
    // issue #68：role 走白名单 + 大小写归一，与 source 同一条 #24 纪律——
    // 此前 context.rs 的 match 把一切不认识的值兜底成 assistant，拼错的
    // role 静默返回 assistant 账，调用方无法区分「没说过」与「拼错」；
    // session_digest 是真实角色名（会话头提升用），旧兜底让它不可达。
    // issue #131:取值统一 trim——纯空白已被 reject_empty_str_params 拦,
    // 空白包裹的真值曾静默返回 0 条(MCP 同值因 arg_str trim 反而命中,
    // 跨通道两答案)。
    let role = match params.get("role").map(|s| s.as_str()).map(str::trim) {
        None | Some("") => None,
        Some(s) if s.eq_ignore_ascii_case("all") => None,
        Some(s) => {
            let lowered = s.to_ascii_lowercase();
            if matches!(
                lowered.as_str(),
                "user" | "assistant" | "session_digest" | "artifact"
            ) {
                Some(lowered)
            } else {
                return Err(client_error(format!(
                    "参数 role 必须是 user|assistant|session_digest|artifact 或 all，得到 “{s}”"
                )));
            }
        }
    };
    let project = params
        .get("project")
        .map(|s| s.as_str())
        .map(str::trim)
        .filter(|s| !s.eq_ignore_ascii_case("all") && !s.is_empty())
        .map(|s| s.to_string());
    // R91 — 会话 id 前缀过滤(收据/会话表行点击跳转的通道)。
    // issue #210:all 哨兵与 source/role/project 兄弟键同语义——此前被当
    // 字面前缀,静默 0 条。
    let session = params
        .get("session")
        .map(|s| s.as_str())
        .map(str::trim)
        .filter(|s| !s.eq_ignore_ascii_case("all") && !s.is_empty())
        .map(|s| s.to_string());
    let days = days_param(&params)?;
    let limit = limit_param(&params, 30, 100)?;
    // issue #52：offset 真正参与翻页（作用在 top-up 后的最终序列上）。
    // 与 days/limit 同一条 #36 纪律：空串/非法 400；上界防手滑天文数字，
    // 合法范围内的越界（offset ≥ 命中数）返回空 results，不是错。
    let offset = match param_usize(&params, "offset")? {
        None => 0,
        Some(o) if o > 10_000 => {
            return Err(client_error(
                "参数 offset 必须在 0–10000 内（越界翻页请先缩小过滤条件）",
            ))
        }
        Some(o) => o,
    };

    let exclude_sessions: Vec<&str> = params
        .get("exclude_session")
        .map(|s| s.as_str())
        .map(str::trim)
        .filter(|s| !s.eq_ignore_ascii_case("all") && !s.is_empty()) // #210:同语义
        .map(|s| {
            s.split(',')
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .collect()
        })
        .unwrap_or_default();
    let filter = context::SearchFilter {
        source: source.as_deref(),
        role: role.as_deref(),
        project: project.as_deref(),
        session: session.as_deref(),
        // issue #117:days=N 与全产品同口径 = 近 N 个自然日,起点
        // cn_midnight(N-1)=今天 00:00——此前少个 -1,起点落到 N 天前,
        // 「今天」筛出昨天,覆盖 N+1 日(days_param 已限 1–365,无下溢)。
        since: days.map(|d| tokenbuddy::cn_midnight(d - 1)),
        limit,
        offset,
        exclude_sessions: &exclude_sessions,
    };
    let resp = context.search(&q, &filter)?;
    Ok(serde_json::to_string(&resp)?)
}

/// `GET /api/context/session?source=&session_id=&doc_id=&around=&offset=&limit=` —
/// the conversation around one search hit, so a match can be read in place.
/// Two equivalent entry paths, both honored (issue #22 Bug 2 — the error
/// message used to promise source+session_id while the handler demanded
/// doc_id): `doc_id` alone resolves its (source, session) pair, or pass
/// `source` + `session_id` directly without any doc_id. Paging (issue #82):
/// `offset`+`limit` take an explicit slice; without them the page centers on
/// the hit (`around`, clamped 1–50). Every page carries `has_more`/
/// `next_offset`/`has_prev`/`prev_offset` — the response can never be
/// silently clipped again.
fn handle_context_session(context: &ContextHandle, path: &str) -> Result<String> {
    let params = parse_params(path);
    // 与 search/账本同口径：source 大小写不敏感（issue #30 Bug 5）——索引里
    // 的源名全小写，"HERMES" 原样查 session 表会误报「会话不存在」。
    let source = params
        .get("source")
        .map(|s| s.to_ascii_lowercase())
        .unwrap_or_default();
    let session_id = params.get("session_id").cloned().unwrap_or_default();
    let doc_id = param_i64(&params, "doc_id")?;
    let around = param_usize(&params, "around")?.unwrap_or(10);
    let offset = param_usize(&params, "offset")?;
    let limit = param_usize(&params, "limit")?.unwrap_or(51);
    if limit == 0 {
        // issue #91 顺带：limit=0 曾被下游 clamp 成 1 条静默返回，同 #51 家族。
        return Err(client_error("参数 limit 超出范围（1 起）：0"));
    }
    let (source, session_id, anchor) = if !source.is_empty() && !session_id.is_empty() {
        // issue #91：给了 doc_id 就必须真的属于该 (source, session_id)——
        // 曾不校验，context 层定位失败再 unwrap_or(0) 静默落到会话开头，
        // 失败响应与合法 offset=0 读取逐字节相同，调用方无从察觉。
        if let Some(id) = doc_id {
            let known = context.doc_session(id)?;
            match known {
                Some((src, sid)) if src.eq_ignore_ascii_case(&source) && sid == session_id => {}
                _ => {
                    return Err(client_error(format!(
                        "doc_id {id} 不在会话中：source={source} session_id={session_id}"
                    )))
                }
            }
        }
        (source, session_id, doc_id.unwrap_or(0))
    } else {
        let doc_id = doc_id.ok_or_else(|| {
            client_error("参数 doc_id 必填（整数），或同时提供 source 与 session_id")
        })?;
        let (source, session_id) = context.doc_session(doc_id)?.ok_or_else(|| {
            client_error(format!(
                "doc_id {doc_id} 不在索引中：请传索引里存在的 doc_id，或同时提供 source 与 session_id"
            ))
        })?;
        (source, session_id, doc_id)
    };
    let view = context
        .session_view(&source, &session_id, anchor, around, offset, limit)?
        .ok_or_else(|| {
            client_error(format!(
                "会话不存在：source={source} session_id={session_id}"
            ))
        })?;
    Ok(serde_json::to_string(&view)?)
}

/// The agent-facing skill ships inside the binary, so the dashboard can
/// always show the version that matches the running server (R103).
const SKILL_MD: &str = include_str!("../skills/tokenbuddy-analyze/SKILL.md");

/// `GET /api/skill` — the tokenbuddy-analyze SKILL.md as JSON: a dashboard
/// panel renders it and hands out a one-click copy so an agent operator can
/// drop it into `~/.<agent>/skills/` without leaving the console.
fn handle_skill() -> Result<String> {
    let description = SKILL_MD
        .lines()
        .find_map(|l| l.strip_prefix("description: "))
        .unwrap_or("")
        .trim();
    Ok(serde_json::json!({
        "name": "tokenbuddy-analyze",
        "description": description,
        // Where agents of this machine look for skills; the dashboard shows
        // them as copy targets. Server-side guess, client renders.
        "install_hints": ["~/.zcode/skills/tokenbuddy-analyze/SKILL.md",
                          "~/.claude/skills/tokenbuddy-analyze/SKILL.md",
                          "~/.opencode/skills/tokenbuddy-analyze/SKILL.md"],
        "markdown": SKILL_MD,
    })
    .to_string())
}

/// `GET /api/context/stats` — index build phase plus corpus figures, so the
/// dashboard can show "indexing" instead of an empty result list.
fn handle_context_stats(context: &ContextHandle) -> Result<String> {
    // issue #23:「查不到」必须能区分「没说过」与「没采」。coverage 把
    // 每个源标成 indexed / not_supported，搜索端静默空结果时调用方先看这里。
    let coverage: serde_json::Map<String, serde_json::Value> =
        serde_json::Map::from_iter(tokenbuddy::SOURCE_NAMES.iter().map(|s| {
            (
                s.to_string(),
                serde_json::json!(if tokenbuddy::context::DRAINED_SOURCES.contains(s) {
                    "indexed"
                } else {
                    "not_supported"
                }),
            )
        }));
    let body = serde_json::json!({
        "status": context.status(),
        "index": context.index_stats(),
        "coverage": coverage,
    });
    Ok(body.to_string())
}

fn handle_metrics(store: &Store, path: &str) -> Result<String> {
    let f = filters_from(path)?;
    let metrics = store.query_metrics(
        f.source.as_deref(),
        f.model.as_deref(),
        f.date_start,
        f.date_end,
    )?;
    with_window(serde_json::to_string(&metrics)?, &f)
}

/// `GET /api/insights?timeRange=&source=&model=&limit=` — the deep-analysis
/// panels (hour-of-day rhythm, daily cache efficiency, session leaderboard,
/// context fill trend) in one call.
fn handle_insights(store: &Store, path: &str) -> Result<String> {
    let f = filters_from(path)?;
    let limit = limit_param(&parse_params(path), 20, 100)?;
    let insights = store.query_insights(
        f.source.as_deref(),
        f.model.as_deref(),
        f.date_start,
        f.date_end,
        limit,
    )?;
    let mut body = serde_json::to_value(&insights)?;
    // Issue #43: never-ended sessions idle past the stale line — count and
    // oldest idle days, so "there are zombies" is an observable fact instead
    // of something found by hand-querying the DB. Hermes is the only source
    // whose logs say whether a session ever ended; other sources simply
    // contribute nothing here.
    if let Some(obj) = body.as_object_mut() {
        if let Ok(stale) = tokenbuddy::hermes::stale_sessions(STALE_IDLE_DAYS) {
            let oldest = stale.iter().map(|s| s.idle_days).max().unwrap_or(0);
            obj.insert(
                "stale_sessions".into(),
                serde_json::json!({
                    "idle_days": STALE_IDLE_DAYS,
                    "count": stale.len(),
                    "oldest_idle_days": oldest,
                }),
            );
        }
    }
    with_window(body.to_string(), &f)
}

fn handle_models(store: &Store, path: &str) -> Result<String> {
    let f = filters_from(path)?;
    let comparison = store.query_models(
        f.source.as_deref(),
        f.model.as_deref(),
        f.date_start,
        f.date_end,
    )?;
    with_window(serde_json::to_string(&comparison)?, &f)
}

fn handle_heatmap(store: &Store, path: &str) -> Result<String> {
    let params = parse_params(path);
    // issue #50：空串判 400，与 timeline?mode=（#36 批次）同语义。此前的
    // 「空串与缺参等价」注释论证的是 issue #25 Bug 5 的旧决策，已被 #36
    // 推翻（dashboard 已改为省略空参数），保留只会让两个相邻 handler 对
    // 同一个 mode 键给出相反语义。
    let mode_str = match params.get("mode").map(|s| s.as_str()) {
        None => "model_x_source",
        Some("") => {
            return Err(client_error(
                "参数 mode 的值不能为空串：省略该参数即为 model_x_source",
            ))
        }
        Some(s) => s,
    };
    // issue #154:值侧大小写不敏感(与 source 的 #30、MCP 的 arg_enum 同纪律)
    let mode = match mode_str.to_ascii_lowercase().as_str() {
        "model_x_source" | "model_x_day" => mode_str.to_ascii_lowercase(),
        other => {
            return Err(client_error(format!(
                "参数 mode 必须是 model_x_source|model_x_day，得到 “{other}”"
            )))
        }
    };
    let metric = match params
        .get("metric")
        .map(|s| s.as_str())
        .map(str::trim)
        .map(|s| s.to_ascii_lowercase())
    {
        None => "total_tokens".to_string(),
        Some(ref v) if v.is_empty() => {
            return Err(client_error(
                "参数 metric 的值不能为空串：省略该参数即为 total_tokens",
            ))
        }
        Some(ref v) if matches!(v.as_str(), "total_tokens" | "requests" | "avg_duration_ms") => {
            v.clone()
        }
        Some(other) => {
            return Err(client_error(format!(
                "参数 metric 必须是 total_tokens|requests|avg_duration_ms，得到 “{other}”"
            )))
        }
    };
    let f = filters_from(path)?;

    let heatmap = store.query_heatmap(
        &mode,
        &metric,
        f.source.as_deref(),
        f.model.as_deref(),
        f.date_start,
        f.date_end,
    )?;
    with_window(serde_json::to_string(&heatmap)?, &f)
}

fn handle_timeline(store: &Store, path: &str) -> Result<String> {
    reject_unsupported_days(path)?;
    let params = parse_params(path);
    // issue #154:值侧大小写不敏感(与 #30/#147/MCP arg_enum 同纪律)。
    let mode = match params
        .get("mode")
        .map(|s| s.as_str())
        .map(str::trim)
        .map(|s| s.to_ascii_lowercase())
    {
        None => TimelineMode::Daily,
        Some(ref v) if v.is_empty() => {
            return Err(client_error(
                "参数 mode 的值不能为空串：省略该参数即为 daily",
            ))
        }
        Some(ref v) => match v.as_str() {
            "hourly" => TimelineMode::Hourly,
            "daily" => TimelineMode::Daily,
            "weekly" => TimelineMode::Weekly,
            "monthly" => TimelineMode::Monthly,
            other => {
                return Err(client_error(format!(
                    "参数 mode 必须是 daily|hourly|weekly|monthly，得到 “{other}”"
                )))
            }
        },
    };
    // The model filter has to be forwarded: the dashboard sends it, and with
    // it dropped the timeline was the one panel that kept showing unfiltered
    // numbers while every other one narrowed.
    let f = filters_from(path)?;

    // issue #111:timeRange 派生的窗口承诺「精确 N 个自然日」(#35),补零
    // 不再依赖 de.is_none()——#108 给有界窗口封上界后那个闸门恒为假。
    // all 保持稀疏。
    let timeline = store.query_timeline(
        mode,
        f.source.as_deref(),
        f.model.as_deref(),
        f.date_start,
        f.date_end,
        f.date_start.is_some(),
    )?;
    with_window(serde_json::to_string(&timeline)?, &f)
}

/// Consolidated at-a-glance report for a recent window (default 7 days):
/// current vs previous window totals with change ratios, per-day buckets,
/// per-source split and top models by tokens — one call for the dashboard
/// digest panel instead of stitching several filtered queries client-side.
fn handle_digest(store: &Store, path: &str) -> Result<String> {
    let params = parse_params(path);
    let days: i64 = days_param(&params)?.unwrap_or(7);
    // issue #123:digest 与 summary/brief 同一条过滤纪律——source=/model=
    // 走 filters_from(空串/未知源 400,all 哨兵),过滤真下推到本期/上期/
    // daily 三处查询;此前两键被当没传,问 zcode 答 845M(正确 88K)。
    let f = filters_from(path)?;

    let (cur_start, now, prev_start) = tokenbuddy::digest_windows(days);

    let cur = store.query_summary(
        f.source.as_deref(),
        f.model.as_deref(),
        Some(cur_start),
        Some(now),
    )?;
    let prev = store.query_summary(
        f.source.as_deref(),
        f.model.as_deref(),
        Some(prev_start),
        Some(cur_start),
    )?;
    // issue #111:digest 的本期窗口是 digest_windows 给的精确 N 个自然日,
    // daily 桶必须补零对齐——de=Some(now) 自 v0.3.1 就是如此,#35 的旧闸门
    // (de.is_none())从未覆盖到它,与 /api/timeline 在同一窗口给出两种形状。
    let daily = store.query_timeline(
        TimelineMode::Daily,
        f.source.as_deref(),
        f.model.as_deref(),
        Some(cur_start),
        Some(now),
        true,
    )?;

    let cache_hit = |s: &tokenbuddy::store::Summary| {
        let input_side = s.total_input_tokens + s.total_cache_read_tokens;
        if input_side > 0 {
            Some(s.total_cache_read_tokens as f64 / input_side as f64)
        } else {
            None
        }
    };
    let window = |s: &tokenbuddy::store::Summary| {
        serde_json::json!({
            "tokens": s.total_tokens,
            "requests": s.total_requests,
            "input": s.total_input_tokens,
            "output": s.total_output_tokens,
            "cache_read": s.total_cache_read_tokens,
            "cache_hit": cache_hit(s),
        })
    };
    let delta = |a: f64, b: f64| {
        if b > 0.0 {
            Some((a - b) / b)
        } else {
            None
        }
    };

    let mut top_models: Vec<&tokenbuddy::store::ModelRow> = cur.by_model.iter().collect();
    top_models.sort_by_key(|m| std::cmp::Reverse(m.total_tokens));
    let top_models: Vec<serde_json::Value> = top_models
        .into_iter()
        .take(6)
        .map(|m| {
            serde_json::json!({
                "model": m.model,
                "tokens": m.total_tokens,
                "requests": m.requests,
            })
        })
        .collect();

    let mut by_source: Vec<serde_json::Value> = cur
        .by_source
        .iter()
        .map(|s| {
            serde_json::json!({
                "source": s.source,
                // issue #97:五列之和,含 unsplit——妙手在按来源维度曾被抹成 0。
                "tokens": tokenbuddy::store::source_row_total(s),
                "requests": s.requests,
                // Masked sources (Qoder tokens are server-zeroed) would rank on
                // 0 forever; credits are their real consumption unit.
                "credits": s.credits,
            })
        })
        .collect();
    by_source.sort_by(|a, b| {
        let av = a["tokens"].as_u64().unwrap_or(0);
        let bv = b["tokens"].as_u64().unwrap_or(0);
        bv.cmp(&av)
    });

    let daily: Vec<serde_json::Value> = daily
        .into_iter()
        .map(|b| {
            serde_json::json!({
                "label": b.label,
                "tokens": b.total_tokens,
                "requests": b.requests,
            })
        })
        .collect();

    let report = serde_json::json!({
        "days": days,
        // issue #29:两期窗口的锚点——本期从 cur_start 到此刻,上期等长回退。
        "window": {
            "window_start": cur_start,
            "window_end": now,
            "previous_start": prev_start,
            "window_kind": "cn_calendar",
        },
        "current": window(&cur),
        "previous": window(&prev),
        "delta": {
            "tokens": delta(cur.total_tokens as f64, prev.total_tokens as f64),
            "requests": delta(cur.total_requests as f64, prev.total_requests as f64),
        },
        "daily": daily,
        "top_models": top_models,
        "by_source": by_source,
        // issue #188:requests 分母的降级信号(#98/#110 族;delta 环比的
        // 分母同样继承它)。
        "requests_are_row_counts": store.requests_are_row_counts(),
    });
    Ok(report.to_string())
}

// #63 i18n 覆盖回归门禁:静态审计 dashboard.html,EN 模式下不许有够不着词典的 UI 中文
#[cfg(test)]
mod i18n_gate;

#[cfg(test)]
mod tests {
    // bin 测试进程里看不到 lib 的 cfg(test) 锁;statusline 要读真机账本
    // 与套餐快照,环境改动必须与同进程其他测试互斥。
    static TEST_ENV_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

    /// statusline 渲染内部会 Store::open() + quota::collect_view——不隔离
    /// TOKENBUDDY_HOME 就会吃到宿主机真实数据:在跑着真 TokenBuddy 的
    /// CI runner 上,真实 codex 5h 窗口混进渲染行,
    /// `!line.contains("5h:")` 这类断言必炸。空目录 = 确定性渲染。
    fn statusline_isolated_home(name: &str) -> std::path::PathBuf {
        let dir = tokenbuddy::unique_test_dir(name);
        std::fs::create_dir_all(&dir).unwrap();
        std::env::set_var("TOKENBUDDY_HOME", &dir);
        // 套餐尾段读各工具自己的目录(zcode 账单日志/claude 缓存/codex
        // rollout),不隔离则本机在跑这些工具的白天必然泄漏实时快照。
        std::env::set_var("CODEX_HOME", &dir);
        std::env::set_var("CLAUDE_CONFIG_DIR", &dir);
        std::env::set_var("ZCODE_CONFIG_DIR", &dir);
        dir
    }

    #[test]
    fn statusline_renders_model_dir_today_and_windows() {
        let _guard = TEST_ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let dir = statusline_isolated_home("statusline");
        // claude 套餐名来自 CLAUDE_CONFIG_DIR/.claude.json:夹具自给,
        // 不依赖本机真实缓存(那是机器状态,不是契约)。
        std::fs::write(
            dir.join(".claude.json"),
            r#"{"utilization":{"five_hour":{"utilization":23.5,"resets_at":"2030-01-01T00:00:00Z"},
                 "seven_day":{"utilization":41.2,"resets_at":"2030-01-05T00:00:00Z"}},
                "oauthAccount":{"emailAddress":"x@example.com","userRateLimitTier":"local-token-compute"}}"#,
        )
        .unwrap();
        let stdin = r#"{
            "model": {"display_name": "Opus 4.8"},
            "workspace": {"current_dir": "/Users/example/code/project"},
            "rate_limits": {
                "five_hour": {"used_percentage": 23.5, "resets_at": 4102444800},
                "seven_day": {"used_percentage": 41.2, "resets_at": 4102444800}
            }
        }"#;
        let line = statusline_line(stdin);
        std::env::remove_var("TOKENBUDDY_HOME");
        let _ = std::fs::remove_dir_all(&dir);
        assert!(line.contains("Opus 4.8"), "{line}");
        assert!(line.contains("local-token-compute"), "{line}");
        // 今日 tokens 依赖本机账本,测试环境不断言(并行测试可能指向空
        // TOKENBUDDY_HOME);stdin 派生的三段是确定性契约。
        // binding_windows 每源只带最紧窗口:claude 7d(41%)压过 5h(24%)。
        assert!(line.contains("7d:41%→"), "{line}");
        assert!(
            !line.contains("5h:"),
            "binding window only, not both: {line}"
        );
    }

    /// R99 ctx 段:used_percentage 直出;null 时回退 current_usage 入侧
    /// 三项 ÷ 窗口大小;两者皆无 → 不出段;≥75% 带 ⚠。
    #[test]
    fn statusline_context_segment_has_fallback_chain() {
        let _guard = TEST_ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let dir = statusline_isolated_home("statusline_ctx");
        let base = r#"{"model":{"display_name":"Opus"},"workspace":{"current_dir":"/x/y"}}"#;
        let direct = r#"{"context_window":{"used_percentage":43,"context_window_size":200000}}"#;
        let line = statusline_line(direct);
        assert!(line.contains("ctx 43%"), "{line}");

        let fallback = r#"{"context_window":{"used_percentage":null,"context_window_size":200000,
            "current_usage":{"input_tokens":60000,"cache_read_input_tokens":20000,"cache_creation_input_tokens":6000}}}"#;
        let line = statusline_line(fallback);
        assert!(line.contains("ctx 43%"), "{line}");

        let warn = r#"{"context_window":{"used_percentage":81}}"#;
        assert!(statusline_line(warn).contains("⚠ctx 81%"));

        let empty = statusline_line(base);
        std::env::remove_var("TOKENBUDDY_HOME");
        let _ = std::fs::remove_dir_all(&dir);
        assert!(!empty.contains("ctx"), "{line}");
        assert!(!statusline_line("not json").contains("Opus"));
    }

    /// 毒化语料(statusline 版):LCG 变异的合法 JSON 喂 stdin 解析,
    /// 绝不 panic、绝不空输出。
    #[test]
    fn statusline_fuzz_corpus_never_panics() {
        let _guard = TEST_ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let dir = statusline_isolated_home("statusline_fuzz");
        let seed = r#"{"model":{"display_name":"Opus"},"workspace":{"current_dir":"/tmp/x"},"rate_limits":{"five_hour":{"used_percentage":23.5,"resets_at":1790640000},"seven_day":{"used_percentage":41.2,"resets_at":1791129600}}}"#;
        let mut lcg: u64 = 0x5EED_5757_5757;
        let mut next = move || {
            lcg = lcg
                .wrapping_mul(6_364_136_223_846_793_005)
                .wrapping_add(1_442_695_040_888_963_407);
            lcg
        };
        for _ in 0..300 {
            let mut bytes = seed.as_bytes().to_vec();
            match next() % 3 {
                0 => {
                    let cut = (next() as usize) % (bytes.len() + 1);
                    bytes.truncate(cut);
                }
                1 => {
                    let pos = (next() as usize) % bytes.len();
                    bytes[pos] = (next() % 256) as u8;
                }
                _ => {
                    let pos = (next() as usize) % (bytes.len() + 1);
                    let junk: Vec<u8> = (0..(next() % 8 + 1) as usize)
                        .map(|_| (next() % 256) as u8)
                        .collect();
                    bytes.splice(pos..pos, junk);
                }
            }
            let line = statusline_line(&String::from_utf8_lossy(&bytes));
            assert!(!line.is_empty(), "statusline went silent on poison");
        }
        std::env::remove_var("TOKENBUDDY_HOME");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn statusline_tolerates_empty_and_garbage_stdin() {
        // 空对象与毒化输入都绝不 panic;输出非空(statusline 不能哑掉)。
        // 不做等值/内容断言——真机上这两行含实时倒计时,逐字符比较会抖。
        for input in ["{}", "not json at all", ""] {
            let line = statusline_line(input);
            assert!(!line.is_empty(), "empty statusline for {input:?}");
        }
    }

    use super::{
        api_endpoints, client_accepts_zstd, cross_origin_check, days_param, filters_from,
        fleet_today_segment, fmt_ago, fmt_span, handle_context_search, handle_digest,
        handle_fleet_config_save, handle_fleet_config_test, handle_gateway_combo_remove,
        handle_gateway_combo_save, handle_gateway_key_add, handle_gateway_key_remove,
        handle_gateway_provider_remove, handle_gateway_provider_save, handle_gateway_toggle,
        handle_quota_config_save, handle_reviews, handle_skill, handle_timeline, host_allowed,
        limit_param, mask_secret, not_found_message, origin_allowed, param_i64, param_usize,
        parse_params, percent_decode, read_capped_body, reject_empty_str_params,
        reject_unsupported_days, reject_unsupported_timerange,
        reject_unsupported_timerange_days_native, request_has_token, resolve_bind_addr, route_is,
        statusline_line, tokens_equal, with_window, BadRequest, ConfigForm, DAYS_NATIVE,
        DAYS_UNSUPPORTED, MAX_CONFIG_BODY_BYTES, TIME_UNSUPPORTED,
    };
    use tiny_http::Header;

    #[test]
    fn strict_params_reject_garbage_but_keep_absent_optional() {
        let p = parse_params("/x?days=abc&limit=7");
        assert!(param_i64(&p, "days").is_err(), "days=abc → 400, not ignore");
        assert_eq!(param_i64(&p, "limit").unwrap(), Some(7));
        assert_eq!(param_i64(&p, "missing").unwrap(), None);
        // Issue #51: an empty value is a client mistake, same as #36's string
        // keys — `days=` used to be byte-identical to omitting the parameter,
        // so a typo'd query silently returned the default window.
        let err = param_i64(&parse_params("/x?days="), "days")
            .expect_err("days= must 400 now that the dashboard omits empty params");
        assert!(err.to_string().contains("不能为空串"), "{err}");
        assert!(param_usize(&parse_params("/x?limit="), "limit").is_err());
    }

    /// Issue #6/#12 recurring: an unknown `timeRange` value must be a 400,
    /// not a silent fall-through to "all time".
    #[test]
    fn unknown_time_range_is_a_client_error() {
        assert!(filters_from("/api/summary").unwrap().date_start.is_none());
        // Issue #36: 键在值空 = 400,不再等价于缺参。
        assert!(filters_from("/api/summary?timeRange=").is_err());
        assert!(filters_from("/api/summary?timeRange=all")
            .unwrap()
            .date_start
            .is_none());
        // issue #108:有界 timeRange 必须带上界(封到当下)——#104 的写侧把
        // 未来日期的行放回账本后,无上界的读路径放行未来行,与 digest(封
        // now)对同一笔账给出 900× 两个答案;with_window 声明的 window_end
        // 也因此与实际过滤一致。all 保持真全量(无上界)。
        let bounded = filters_from("/api/summary?timeRange=7d").unwrap();
        assert!(bounded.date_start.is_some());
        assert!(
            bounded
                .date_end
                .is_some_and(|de| de <= tokenbuddy::now_ts()),
            "有界窗口的 date_end 必须封到当下"
        );
        assert!(filters_from("/api/summary").unwrap().date_end.is_none());
        // Nd 通用窗口（issue #22 Bug 4）：14d 合法；0/366 越界仍拒。
        assert!(filters_from("/api/summary?timeRange=14d")
            .unwrap()
            .date_start
            .is_some());
        assert!(filters_from("/api/summary?timeRange=365d")
            .unwrap()
            .date_start
            .is_some());
        // issue #162:大小写不敏感后 7D/30D 合法;仍拒绝的换成真非法形态。
        for tr in ["abc", "0d", "366d", "366D", "d"] {
            let err = filters_from(&format!("/api/summary?timeRange={tr}"))
                .expect_err("unknown timeRange must be refused");
            assert!(
                err.chain()
                    .any(|c| c.downcast_ref::<BadRequest>().is_some()),
                "timeRange={tr} must map to 400: {err}"
            );
        }
    }

    /// Issue #30 Bug 4: route arms match the endpoint segment exactly — a
    /// sub-path or trailing slash under a fixed endpoint must fall through
    /// to the 404 arm, not slip into the handler as a 200.
    #[test]
    fn route_matching_is_exact_not_prefix() {
        assert!(route_is("/api/status", "/api/status"));
        assert!(route_is("/api/status?refresh=1", "/api/status"));
        assert!(!route_is("/api/status/extra", "/api/status"));
        assert!(!route_is("/api/status/anything/at/all", "/api/status"));
        assert!(!route_is("/api/status/", "/api/status"));
        assert!(!route_is("/api/statusX", "/api/status"));
        // The days-refusal pre-filter uses the same matcher, so a sub-path
        // 404s instead of answering the days 400 for an endpoint that
        // doesn't exist.
        assert!(!route_is("/api/summary/old?days=3", "/api/summary"));
    }

    /// Issue #30 Bug 6: the 404 hint must point at `/api/docs` — the
    /// machine-readable index — not `/api/`, whose JSON list is what a
    /// human mistyping a URL can't skim.
    #[test]
    fn not_found_hint_points_at_docs() {
        let msg = not_found_message("/api/foo");
        assert!(msg.contains("/api/docs"), "{msg}");
        assert!(msg.contains("/api/foo"), "{msg}");
    }

    /// #29 回归：timeline 的顶层数组过 with_window 不得 panic（box 实测
    /// /api/timeline 任意窗口全量 500）——数组原样返回，对象响应才带 window。
    #[test]
    fn with_window_leaves_arrays_alone() {
        let f = filters_from("/api/timeline?timeRange=7d").unwrap();
        let arr = with_window("[{\"label\":\"d1\"}]".to_string(), &f).unwrap();
        assert!(arr.starts_with('['), "{arr}");
        let obj = with_window("{\"records\":1}".to_string(), &f).unwrap();
        assert!(obj.contains("\"window\""), "{obj}");
    }

    /// Issue #30 Bug 5: the source whitelist matches case-insensitively and
    /// stores the canonical lowercase form, so `HERMES` filters like
    /// `hermes` instead of erroring or silently going empty.
    #[test]
    fn source_filter_is_case_insensitive() {
        assert_eq!(
            filters_from("/api/summary?source=HERMES")
                .unwrap()
                .source
                .as_deref(),
            Some("hermes")
        );
        assert_eq!(
            filters_from("/api/context/search?source=Hermes")
                .unwrap()
                .source
                .as_deref(),
            Some("hermes")
        );
        // Unknown names still 400 regardless of case — an unknown source
        // must stay distinguishable from "no usage in this window" (#24).
        let err =
            filters_from("/api/summary?source=NOPE").expect_err("unknown source must stay a 400");
        assert!(err
            .chain()
            .any(|c| c.downcast_ref::<BadRequest>().is_some()));
    }

    /// Issue #85 gate: bare-literal route arms compare the whole URL (query
    /// included), so `/api/health?_=…` cache-buster probes 404'd while the
    /// service was alive. Every API arm must match through `route_is` (or a
    /// guard), never a bare "/api/..." literal — scan the source like the
    /// i18n gate does, because the dispatcher is unreachable from unit tests.
    /// #85/#89 的门禁检测器:扫分发器区间,报出仍以裸字面量("/api/...)做路由
    /// 匹配的 arm——裸字面量对含 query 的整条 URL 做字节比较,`?_=…` 防缓存
    /// 探针会 404。抽成纯函数以便用合成样本自检(#89:needle 转义错位曾让它
    /// 恒匹配不到,门禁空转)。
    fn find_bare_route_arms(src: &str) -> Vec<String> {
        let Some(start) =
            src.find("let response: JsonResponse = match (method.as_str(), url.as_str()) {")
        else {
            return vec!["dispatcher match not found".to_string()];
        };
        src[start..]
            .lines()
            .take_while(|l| !l.contains("(_, path) => {"))
            .filter_map(|l| {
                let t = l.trim_start();
                let bare = (t.starts_with("(\"GET\", \"/api")
                    || t.starts_with("(\"POST\", \"/api"))
                    && !t.contains("route_is");
                bare.then(|| t.to_string())
            })
            .collect()
    }

    /// Issue #85 gate: bare-literal route arms compare the whole URL (query
    /// included), so `/api/health?_=…` cache-buster probes 404'd while the
    /// service was alive. Every API arm must match through `route_is` (or a
    /// guard), never a bare "/api/..." literal — scan the source like the
    /// i18n gate does, because the dispatcher is unreachable from unit tests.
    /// #95 的门禁检测器:按「arm 块」收集分发器里吃请求体的 handler——
    /// 分组 arm(`|` 共用)把 handler 先赋值给局部变量,出现在 read_capped_body
    /// 之前,向后开窗口的旧扫描器恰好看不见。arm 块以行首 `("` 为界,块内
    /// 含 read_capped_body 的,块内全部 handle_* token 都算数。
    fn collect_body_handlers(region: &str) -> Vec<String> {
        let mut fed: Vec<String> = Vec::new();
        let mut block = String::new();
        let mut block_has_body = false;
        let flush = |block: &mut String, has: &mut bool, fed: &mut Vec<String>| {
            if *has {
                for tok in block.split(|c: char| !c.is_ascii_alphanumeric() && c != '_') {
                    if let Some(name) = tok.strip_prefix("handle_") {
                        let full = format!("handle_{name}");
                        if !name.is_empty() && !fed.contains(&full) {
                            fed.push(full);
                        }
                    }
                }
            }
            block.clear();
            *has = false;
        };
        for line in region.lines() {
            let t = line.trim_start();
            if t.starts_with("(\"") && !block.is_empty() {
                flush(&mut block, &mut block_has_body, &mut fed);
            }
            if t.contains("read_capped_body(") {
                block_has_body = true;
            }
            block.push_str(line);
            block.push('\n');
        }
        flush(&mut block, &mut block_has_body, &mut fed);
        fed
    }

    type PostGateHandler = Box<dyn Fn(&str) -> anyhow::Result<String>>;

    fn build_post_gate_cases() -> Vec<(&'static str, PostGateHandler)> {
        vec![
            // 名单用 handler 函数名本身——#92 的覆盖门禁拿源码扫描到的
            // `handle_*` 与这里对账,别名会对不上。
            ("handle_gateway_toggle", Box::new(handle_gateway_toggle)),
            (
                "handle_gateway_combo_save",
                Box::new(handle_gateway_combo_save),
            ),
            (
                "handle_gateway_combo_remove",
                Box::new(handle_gateway_combo_remove),
            ),
            (
                "handle_gateway_provider_save",
                Box::new(handle_gateway_provider_save),
            ),
            (
                "handle_gateway_provider_remove",
                Box::new(handle_gateway_provider_remove),
            ),
            ("handle_gateway_key_add", Box::new(handle_gateway_key_add)),
            (
                "handle_gateway_key_remove",
                Box::new(handle_gateway_key_remove),
            ),
            (
                "handle_quota_config_save",
                Box::new(handle_quota_config_save),
            ),
            // #92:fleet 两个 body 端点曾因不在名单里漏网(ConfigForm::from_json
            // 裸 anyhow),坏 body 都在校验层就 400,不会触网或写 fleet.toml。
            (
                "handle_fleet_config_save",
                Box::new(handle_fleet_config_save),
            ),
            (
                "handle_fleet_config_test",
                Box::new(handle_fleet_config_test),
            ),
        ]
    }

    /// Issue #92 第二层:post 门禁的 cases 名单是手写的——新吃 body 的
    /// handler 不加进来,门禁就静默漏掉(与 #87 两表漂移同构)。源码扫描:
    /// 分发器里每个 `read_capped_body` 块实际喂给哪些 `handle_*`,必须全部
    /// 出现在门禁 cases 里;反向多出的(如 fleet_config_test 同臂双 handler)
    /// 不受影响。
    #[test]
    fn body_reading_handlers_are_all_covered_by_the_post_gate() {
        // #89 教训:先注入合成样本自证扫描器抓得到(尤其分组 arm 的
        // 「先赋值后用 body」形态,#95 的原始病灶),再扫真源码。
        let probe = concat!(
            "let response: JsonResponse = match (method.as_str(), url.as_str()) {\n",
            "    (\"POST\", path) if route_is(path, \"/api/fake\") | route_is(path, \"/api/fake/rm\") => {\n",
            "        let handler = if route_is(path, \"/api/fake\") {\n",
            "            handle_fake_save\n",
            "        } else {\n",
            "            handle_fake_remove\n",
            "        };\n",
            "        match read_capped_body(&mut request, MAX_CONFIG_BODY_BYTES) {\n",
            "            Ok(body) => match handler(&body) { _ => {} },\n",
            "        }\n",
            "    }\n",
            "    (_, path) => {",
        );
        let found = collect_body_handlers(probe);
        assert_eq!(
            found.len(),
            2,
            "grouped-arm assignment must be visible: {found:?}"
        );

        let offenders = {
            let src = include_str!("main.rs");
            let start = src
                .find("let response: JsonResponse = match (method.as_str(), url.as_str()) {")
                .expect("dispatcher match not found");
            // 以兜底 arm 为界——越过它就是测试模块,会把 use 清单里的 handle_*
            // 也当成路由喂给的 handler(fed 被测试代码污染)。
            let region_end = src[start..]
                .find("(_, path) => {")
                .map(|i| start + i)
                .expect("catch-all arm not found");
            collect_body_handlers(&src[start..region_end])
        };
        // 名单本身已是 handle_* 函数名,不再加前缀。
        let gate: Vec<String> = build_post_gate_cases()
            .into_iter()
            .map(|(n, _)| n.to_string())
            .collect();
        let uncovered: Vec<_> = offenders.iter().filter(|f| !gate.contains(f)).collect();
        assert!(
            uncovered.is_empty(),
            "这些吃请求体的 handler 不在 post 门禁 cases 里（坏 body 无人守）: {uncovered:?}"
        );
    }
    /// Issue #90: POST 端点把调用方错误返 500 的家族收口——所有吃 JSON body
    /// 的 handler 对坏 body（空/截断/非 JSON/空对象）必须走 client_error（400），
    /// 不得裸 anyhow!（500 会被调用方重试与 5xx 告警放大）。
    #[test]
    fn post_handlers_mark_caller_mistakes_as_bad_request() {
        use crate::BadRequest;
        let cases = build_post_gate_cases();
        // quota_config_save 的 {}/[] 是合法语义（清空/重写配置，校验后落盘），
        // 只对 JSON 语法层断言；gateway 族的 {} 一律是参数缺失。
        let bad_bodies_for = |name: &str| -> Vec<&'static str> {
            match name {
                // quota 清空配置是既有合法语义,只断言 JSON 语法层。
                "handle_quota_config_save" => vec!["", "{", "notjson"],
                // issue #94：fleet 的 {} 不再是错误——它是「仪表盘缺字段时真实
                // 会发的 body」，新语义是「缺键 = 保原值」(200)。但 [] 是
                // 非法类型，#94 起一律 400，仍要断言。config_test 同理：
                // {} = 拿已存配置去连（endpoint 存在时）——单测里绝不能让它
                // 真去联网，所以 {} 不进坏 body 名单。
                "handle_fleet_config_save" | "handle_fleet_config_test" => {
                    vec!["", "{", "[]", "notjson"]
                }
                _ => vec!["", "{", "[]", "notjson", "{}"],
            }
        };
        for (name, run) in &cases {
            for body in bad_bodies_for(name) {
                let err = run(body)
                    .err()
                    .unwrap_or_else(|| panic!("{name}({body:?}) must be rejected"));
                assert!(
                    err.chain()
                        .any(|c| c.downcast_ref::<BadRequest>().is_some()),
                    "{name}({body:?}) must be a 400 (BadRequest), got: {err:#}"
                );
            }
        }
    }

    #[test]
    fn digest_by_source_includes_unsplit_row_tokens() {
        // issue #97 行为门禁:/api/digest 的 by_source[].tokens 曾手工四项
        // 相加,妙手(只有 unsplit 有值)在面板日报页被抹成 0——总量口径却
        // 是对的,同一份 JSON 自相矛盾。
        let dir = std::env::temp_dir().join(format!("tb-digest-unsplit-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("data.parquet");
        // 减 60s:排他上界 de=now 与记录同秒时会把行裁掉(测试时序,非产品语义)。
        let ts = tokenbuddy::now_ts() - 60;
        let rec = tokenbuddy::TokenRecord {
            source: tokenbuddy::Source::CatPaw,
            model: "unsplit".into(),
            input_tokens: 0,
            output_tokens: 0,
            cache_read_tokens: 0,
            cache_creation_tokens: 0,
            unsplit_tokens: 5_550_000,
            timestamp: ts,
            session_id: None,
            project: String::new(),
            duration_ms: None,
            ttft_ms: None,
            credits: 0.0,
            context_ratio: 0.0,
            sidechain: false,
            record_id: None,
            merge_key: None,
            request_count: 1,
        };
        tokenbuddy::store::write_parquet(
            &path,
            &tokenbuddy::store::records_to_batch(&[("a".to_string(), rec)]),
        )
        .unwrap();
        let store = tokenbuddy::store::Store::with_path(path.clone());

        let json = handle_digest(&store, "/api/digest?days=7").expect("digest ok");
        let v: serde_json::Value = serde_json::from_str(&json).unwrap();
        let catpaw = v["by_source"]
            .as_array()
            .unwrap()
            .iter()
            .find(|r| r["source"] == "catpaw")
            .unwrap_or_else(|| {
                panic!(
                    "current.tokens={} by_source={}",
                    v["current"]["tokens"], v["by_source"]
                )
            });
        assert_eq!(
            catpaw["tokens"], 5_550_000,
            "unsplit must count in by_source"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn timeline_and_digest_pad_quiet_days_through_the_rest_handlers() {
        // issue #111 回归门禁:#108 把有界窗口封了上界后,补零闸门
        // (de.is_none())在 REST 路径恒为假,30d 实测只回 27 桶、365d 回
        // 52 桶。store 层的既有绿测拦不住它——那条测试手写 de=None,恰好
        // 绕开生产路径。这里走 handler 层,与线上一致地带着 de=now 进来;
        // digest 的本期窗口(#35 修复的漏点)一并验收。
        let dir = std::env::temp_dir().join(format!("tb-tl-handler-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("data.parquet");
        // 减 60s:排他上界 de=now 与记录同秒时会把行裁掉(测试时序,非产品语义)。
        let ts_today = tokenbuddy::now_ts() - 60;
        let ts_ago4 = tokenbuddy::cn_midnight(4) + 3600;
        let mk = |key: &str, ts: i64| {
            (
                key.to_string(),
                tokenbuddy::TokenRecord {
                    source: tokenbuddy::Source::Zcode,
                    model: "m".into(),
                    input_tokens: 100,
                    output_tokens: 10,
                    cache_read_tokens: 0,
                    cache_creation_tokens: 0,
                    unsplit_tokens: 0,
                    timestamp: ts,
                    session_id: None,
                    project: String::new(),
                    duration_ms: None,
                    ttft_ms: None,
                    credits: 0.0,
                    context_ratio: 0.0,
                    sidechain: false,
                    record_id: None,
                    merge_key: None,
                    request_count: 1,
                },
            )
        };
        tokenbuddy::store::write_parquet(
            &path,
            &tokenbuddy::store::records_to_batch(&[mk("a", ts_today), mk("b", ts_ago4)]),
        )
        .unwrap();
        let store = tokenbuddy::store::Store::with_path(path);

        let json = handle_timeline(&store, "/api/timeline?timeRange=7d").expect("timeline ok");
        let v: serde_json::Value = serde_json::from_str(&json).unwrap();
        let buckets = v.as_array().unwrap();
        assert_eq!(
            buckets.len(),
            7,
            "timeRange=7d 经 REST 路径仍须精确 7 桶,得 {}",
            buckets.len()
        );
        assert_eq!(
            buckets.iter().filter(|b| b["total_tokens"] == 0).count(),
            5,
            "5 个安静日以空桶出现"
        );

        let all = handle_timeline(&store, "/api/timeline").expect("timeline all ok");
        let all: serde_json::Value = serde_json::from_str(&all).unwrap();
        assert_eq!(all.as_array().unwrap().len(), 2, "all 保持稀疏有数据形态");

        let digest = handle_digest(&store, "/api/digest?days=7").expect("digest ok");
        let d: serde_json::Value = serde_json::from_str(&digest).unwrap();
        assert_eq!(
            d["daily"].as_array().unwrap().len(),
            7,
            "digest 本期窗口同样精确 7 桶(补上 #35 修复的漏点)"
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn status_reports_ledger_degradation_trio() {
        // issue #110:status 三件套必须在 JSON 里(启动即降级的形态经
        // ledger_missing_at_open 可见;活检查/对称标志/迁移痕迹同场)。
        let dir = std::env::temp_dir().join(format!("tb-status-ledger-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("data.parquet");
        let rec = tokenbuddy::TokenRecord {
            source: tokenbuddy::Source::Zcode,
            model: "m".into(),
            input_tokens: 10,
            output_tokens: 1,
            cache_read_tokens: 0,
            cache_creation_tokens: 0,
            unsplit_tokens: 0,
            timestamp: 1_788_800_000,
            session_id: None,
            project: String::new(),
            duration_ms: None,
            ttft_ms: None,
            credits: 0.0,
            context_ratio: 0.0,
            sidechain: false,
            record_id: None,
            merge_key: None,
            request_count: 3,
        };
        tokenbuddy::store::write_parquet(
            &path,
            &tokenbuddy::store::records_to_batch(&[("k".to_string(), rec)]),
        )
        .unwrap();
        let store = tokenbuddy::store::Store::with_path(path);

        let ctx = super::ContextHandle::new(dir.join("context.parquet"));
        let json = super::handle_status(&store, &ctx).expect("status ok");
        let v: serde_json::Value = serde_json::from_str(&json).unwrap();
        assert_eq!(
            v["ledger_schema_missing"].as_array().unwrap().len(),
            0,
            "健全账本的活检查为空"
        );
        assert_eq!(
            v["ledger_missing_at_open"].as_array().unwrap().len(),
            0,
            "with_path 未经 open,快照为空"
        );
        assert_eq!(v["ledger_requests_are_row_counts"], false);
        assert_eq!(v["ledger_migrations"].as_array().unwrap().len(), 0);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn dispatcher_has_no_bare_literal_route_arms() {
        // #89:detector 必须先证明自己抓得到裸 arm——往合成样本里注一条,
        // 抓不到 = needle 转义错位空转(正是本 issue 的原始病灶)。
        let probe = concat!(
            "let response: JsonResponse = match (method.as_str(), url.as_str()) {\n",
            "    (\"GET\", \"/api/fake\") => json_response(String::new()),\n",
            "    (_, path) => {",
        );
        assert_eq!(
            find_bare_route_arms(probe).len(),
            1,
            "detector is a no-op: it cannot catch an injected bare arm"
        );
        let offenders = find_bare_route_arms(include_str!("main.rs"));
        assert!(
            offenders.is_empty(),
            "bare-literal route arms reintroduced (query strings would 404): {offenders:?}"
        );
    }

    /// Issue #87 gate: the timeRange gate must be reachable for every
    /// TIME_UNSUPPORTED endpoint independently of the DAYS table.
    #[test]
    fn timerange_gate_lists_carry_advice() {
        assert!(!TIME_UNSUPPORTED.is_empty());
        for (endpoint, advice) in TIME_UNSUPPORTED {
            assert!(!advice.is_empty(), "{endpoint}: advice required");
            assert!(
                reject_unsupported_timerange(&format!("{endpoint}?timeRange=7d")).is_err(),
                "{endpoint}: timeRange must 400"
            );
            assert!(
                reject_unsupported_timerange(endpoint).is_ok(),
                "{endpoint}: absent timeRange must pass the gate"
            );
        }
    }

    /// Issue #96：days 原生端点对 timeRange 一律 400。
    /// #83/#87/#88 只治了「没有时间维度」与「旋钮叫 timeRange」两族；
    /// 这一族**有时间维度但旋钮叫 days**，从前不在任何表里——传 timeRange
    /// 不报错，按默认值作答（问 30 天答 7 天，200 无提示）。静默失真比
    /// 报错贵得多：数字看着合理，调用方无从察觉自己拿到的是另一个窗口。
    #[test]
    fn days_native_endpoints_reject_timerange() {
        assert!(!DAYS_NATIVE.is_empty());
        for (endpoint, advice) in DAYS_NATIVE {
            assert!(!advice.is_empty(), "{endpoint}: advice required");
            // 4 种形态一律拒绝（合法值/空串/空白/非法值）——与 #83 同纪律。
            for value in ["30d", "", " ", "today"] {
                let path = format!("{endpoint}?timeRange={value}");
                let err = reject_unsupported_timerange_days_native(&path)
                    .expect_err(&format!("{endpoint}: timeRange={value:?} must 400"))
                    .to_string();
                assert!(err.contains("timeRange"), "{err}");
                assert!(err.contains(advice), "advice must point at days: {err}");
            }
            assert!(
                reject_unsupported_timerange_days_native(endpoint).is_ok(),
                "{endpoint}: absent timeRange must pass the gate"
            );
            // days 是本族自己的旋钮，必须照常放行。
            assert!(
                reject_unsupported_timerange_days_native(&format!("{endpoint}?days=30")).is_ok(),
                "{endpoint}: days must stay accepted"
            );
        }
    }

    /// Issue #96 的防回归闸（治「忘了加表」这个病根）：
    /// /api/docs 表里凡是声明了 `days=` 旋钮的端点，都必须出现在
    /// DAYS_NATIVE 表里——否则它就是一个「有时间维度、旋钮叫 days、却
    /// 不拒收 timeRange」的端点，即 #96 的形状。#96 点名的三个端点当初
    /// 就是因为不在任何表里才被漏掉（表间漂移只查了同表内的差集）。
    /// 反向也查：DAYS_NATIVE 里的端点必须在文档表里，否则表本身漂了。
    #[test]
    fn docs_days_endpoints_are_all_gated() {
        let docs = api_endpoints();
        let arr = docs.as_array().expect("docs is an array");
        let mut documented: Vec<String> = Vec::new();
        for item in arr {
            let path = item["path"].as_str().unwrap_or_default();
            if !path.contains("days=") {
                continue;
            }
            let segment = path.split('?').next().unwrap_or(path).to_string();
            assert!(
                DAYS_NATIVE.iter().any(|(p, _)| *p == segment),
                "{segment}: 文档表声明了 days= 旋钮，却不在 DAYS_NATIVE 里——timeRange 会被静默忽略（#96 的形状）"
            );
            documented.push(segment);
        }
        assert!(
            !documented.is_empty(),
            "闸门必须真的看到 days 端点，否则它在空转"
        );
        for (endpoint, _) in DAYS_NATIVE {
            assert!(
                documented.iter().any(|s| s == endpoint),
                "{endpoint}: DAYS_NATIVE 与 /api/docs 文档表不一致（表漂了）"
            );
        }
    }

    /// #88 残留 + #96 的病根治理：端点的时间参数分族必须机器可查。
    /// 三族互斥，且必须与 /api/docs 文档表对得上：
    ///   A. 文档声明 `days=`       → 端点必在 DAYS_NATIVE（拒 timeRange）
    ///   B. 文档声明 `timeRange=`  → 端点必在 DAYS_UNSUPPORTED（拒 days）
    ///   C. 文档声明 `start=/end=` → 两种写法都拒（旋钮是 epoch 区间）
    ///   D. 文档无任何时间旋钮    → 端点不能有 days 旋钮；若它在
    ///      DAYS_UNSUPPORTED 里，就必须同时在 TIME_UNSUPPORTED 里
    ///      （真·无时间维度）——否则说明它读 timeRange 却没写进文档。
    /// 反向：三张表里的每个端点都必须在文档表里。
    /// 「忘了加表」以前只表现为静默失真（#96：问 30 天答 7 天），现在直接
    /// 测试失败——这就是 #88 记的那个「已知残留」的收口。
    #[test]
    fn time_param_families_match_the_docs_table() {
        let docs = api_endpoints();
        let arr = docs.as_array().expect("docs is an array");
        let mut paths: std::collections::HashMap<String, String> = std::collections::HashMap::new();
        for item in arr {
            let path = item["path"].as_str().unwrap_or_default();
            let segment = path.split('?').next().unwrap_or(path).to_string();
            paths.entry(segment).or_insert_with(|| path.to_string());
        }
        let in_table = |table: &[(&str, &str)], seg: &str| table.iter().any(|(p, _)| *p == seg);

        for (segment, path) in &paths {
            let has_days = path.contains("days=");
            let has_time_range = path.contains("timeRange=");
            let has_range = path.contains("start=") || path.contains("end=");
            let du = in_table(DAYS_UNSUPPORTED, segment);
            let tu = in_table(TIME_UNSUPPORTED, segment);
            let dn = in_table(DAYS_NATIVE, segment);

            if has_days {
                assert!(
                    dn,
                    "{segment}: 文档声明 days= 旋钮，却不在 DAYS_NATIVE 里——timeRange 会被静默忽略（#96 的形状）"
                );
                assert!(!du, "{segment}: 同时在 DAYS_UNSUPPORTED 里，语义矛盾");
                assert!(!tu, "{segment}: 有时间维度却声明成无时间维度");
            }
            if has_time_range {
                assert!(
                    du,
                    "{segment}: 文档声明 timeRange= 旋钮，却不在 DAYS_UNSUPPORTED 里——days 会被静默忽略"
                );
                assert!(!dn, "{segment}: 同时在 DAYS_NATIVE 里，语义矛盾");
            }
            if has_range {
                assert!(
                    du && tu,
                    "{segment}: 旋钮是 start/end，days 与 timeRange 都得拒"
                );
            }
            if !has_days && !has_time_range && !has_range {
                assert!(!dn, "{segment}: 文档没有任何时间旋钮，却进了 DAYS_NATIVE");
                assert!(
                    !(du && !tu),
                    "{segment}: 在 DAYS_UNSUPPORTED 里却不在 TIME_UNSUPPORTED 里——它读 timeRange 却没写进文档"
                );
            }
        }
        for (name, table) in [
            ("DAYS_UNSUPPORTED", DAYS_UNSUPPORTED),
            ("TIME_UNSUPPORTED", TIME_UNSUPPORTED),
            ("DAYS_NATIVE", DAYS_NATIVE),
        ] {
            for (endpoint, _) in table {
                assert!(
                    paths.contains_key(*endpoint),
                    "{name} 里的 {endpoint} 不在 /api/docs 文档表里（表漂了）"
                );
            }
        }
    }

    /// Issue #94 回归：fleet 配置的「缺键 = 保原值」必须真的保原值，
    /// 且**没有既有配置时的默认值必须与 fleet 自己的解析默认值一致**
    /// （encrypt 默认 false——#94 的实现一度写成 map_or(true)，新装机器上
    /// POST {} 会把加密打开，推送对象格式随之改变，而无人测过）。
    #[test]
    fn fleet_config_form_keeps_existing_values_and_defaults_match_parser() {
        let _guard = TEST_ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let dir = tokenbuddy::unique_test_dir("fleet_config_form");
        std::fs::create_dir_all(&dir).unwrap();
        std::env::set_var("TOKENBUDDY_HOME", &dir);

        // 1) 空目录（无 fleet.toml）：默认值必须与 fleet 解析器一致。
        let fresh = ConfigForm::from_json("{}").unwrap().into_config().unwrap();
        let parsed = tokenbuddy::fleet::parse_config("").unwrap();
        assert!(
            !fresh.encrypt,
            "fleet 自己默认不开加密，API 侧的缺省也必须一致"
        );
        assert_eq!(fresh.encrypt, parsed.encrypt);
        assert_eq!(fresh.path_style, parsed.path_style);
        assert_eq!(fresh.auto_push, parsed.auto_push);
        assert_eq!(fresh.auto_pull, parsed.auto_pull);
        assert_eq!(fresh.push_interval_secs, parsed.push_interval_secs);
        assert_eq!(fresh.region, parsed.region);
        assert!(!fresh.enabled, "默认不开推送");

        // 2) 既有配置：{} 必须是「全保原值」，一个字段都不许动。
        let mut existing = tokenbuddy::fleet::parse_config("").unwrap();
        existing.enabled = true;
        existing.endpoint = "https://s3.example.com".into();
        existing.bucket = "my-bucket".into();
        existing.access_key = "AKIAEXAMPLE".into();
        existing.secret_key = "s3cr3t".into();
        existing.encrypt = true;
        existing.push_interval_secs = 900;
        tokenbuddy::fleet::save_config(&existing).unwrap();

        let kept = ConfigForm::from_json("{}").unwrap().into_config().unwrap();
        assert!(kept.enabled && kept.encrypt, "既有配置必须原样保留");
        assert_eq!(kept.endpoint, "https://s3.example.com");
        assert_eq!(kept.bucket, "my-bucket");
        assert_eq!(kept.access_key, "AKIAEXAMPLE");
        assert_eq!(kept.secret_key, "s3cr3t");
        assert_eq!(kept.push_interval_secs, 900);

        // 3) 局部 body：只动被点名的字段，其余保原值。
        let partial = ConfigForm::from_json(r#"{"bucket":"other-bucket"}"#)
            .unwrap()
            .into_config()
            .unwrap();
        assert_eq!(partial.bucket, "other-bucket");
        assert_eq!(partial.endpoint, "https://s3.example.com");
        assert_eq!(partial.access_key, "AKIAEXAMPLE");

        // 4) [] 不是对象 → 400（#94 的类型闸）。
        let err = match ConfigForm::from_json("[]") {
            Ok(_) => panic!("[] 不是 JSON 对象，必须是 400"),
            Err(e) => e,
        };
        assert!(
            err.chain()
                .any(|c| c.downcast_ref::<BadRequest>().is_some()),
            "{err:#}"
        );

        std::env::remove_var("TOKENBUDDY_HOME");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Issue #65/#66: the two remaining empty-string blind spots. The router
    /// gate must not normalize `days=` to absent (11/13 endpoints silently
    /// passed), and search's off-`filters_from` string keys need the same
    /// discipline as the ledger endpoints.
    #[test]
    fn empty_string_days_never_reads_as_absent() {
        assert!(
            reject_unsupported_days("/api/metrics?days=").is_err(),
            "days= on a days-unsupported endpoint must 400 like days=7"
        );
        assert!(reject_unsupported_days("/api/windows").is_ok());
    }

    #[test]
    fn search_string_keys_reject_empty_but_keep_absent() {
        let p = parse_params("/api/context/search?q=a&source=&role=&project=&session=");
        let err = reject_empty_str_params(&p, &["source", "role", "project", "session"])
            .expect_err("empty string keys must 400");
        assert!(err.to_string().contains("不能为空或纯空白"), "{err}");
        // issue #78:纯空白与真空串同罪——%20 曾穿闸被当成字面量过滤。
        let pw = parse_params("/api/context/search?q=a&project=%20&session=%20");
        let err = reject_empty_str_params(&pw, &["project", "session"])
            .expect_err("whitespace-only keys must 400 too");
        assert!(err.to_string().contains("纯空白"), "{err}");
        assert!(
            reject_empty_str_params(
                &parse_params("/api/context/search?q=a"),
                &["source", "role", "project", "session"]
            )
            .is_ok(),
            "absent keys stay absent"
        );
    }

    /// Issue #12 Bug 1: summary/timeline are timeRange-only; a passed `days`
    /// must be refused as a client error, not silently ignored.
    #[test]
    fn time_range_only_endpoints_reject_days() {
        assert!(reject_unsupported_days("/api/timeline?mode=daily").is_ok());
        assert!(reject_unsupported_days("/api/summary").is_ok());

        for path in [
            "/api/timeline?days=7",
            "/api/summary?days=abc",
            "/api/summary?days=",
        ] {
            let err = reject_unsupported_days(path)
                .expect_err("days must be refused on timeRange-only endpoints");
            assert!(
                err.chain()
                    .any(|c| c.downcast_ref::<BadRequest>().is_some()),
                "{path} must map to 400: {err}"
            );
            assert!(err.to_string().contains("timeRange"), "{path}: {err}");
        }
    }

    /// issue #83:400 文案承诺「不接受任何时间过滤参数」的 8 个端点,
    /// timeRange 四种形态一律 400;timeRange 消费端不受影响。
    #[test]
    fn time_unsupported_endpoints_reject_timerange() {
        for e in [
            "/api/anomalies",
            "/api/windows",
            "/api/forecast",
            "/api/brief",
            "/api/context-health",
            "/api/fleet/hosts",
            "/api/fleet/quota",
            "/api/pivot",
        ] {
            for q in [
                "timeRange=7d",
                "timeRange=",
                "timeRange=%20",
                "timeRange=bogus",
            ] {
                let err = reject_unsupported_timerange(&format!("{e}?{q}"))
                    .expect_err(&format!("{e}?{q} must 400"));
                assert!(
                    err.chain()
                        .any(|c| c.downcast_ref::<BadRequest>().is_some()),
                    "{e}?{q} must map to 400: {err}"
                );
            }
            assert!(reject_unsupported_timerange(e).is_ok(), "{e} 不带参应放行");
        }
        // 对照组:timeRange 消费端与未知端点不受闸门影响。
        assert!(reject_unsupported_timerange("/api/summary?timeRange=7d").is_ok());
        assert!(reject_unsupported_timerange("/api/other?timeRange=7d").is_ok());
    }

    /// issue #75:all 哨兵在 model 上与 source/host 同义(不过滤)——空串
    /// 400 文案亲口承诺过这个用法,曾 "all" 被当字面模型名透传,账本静默
    /// 归零。issue #78 家族:纯空白值同样 400。
    #[test]
    fn filters_from_model_all_is_no_filter_and_blank_is_400() {
        let f = filters_from("/api/summary?model=all").unwrap();
        assert!(f.model.is_none(), "model=all 必须等价于不过滤");
        let f = filters_from("/api/summary?model=MiniMax-M3").unwrap();
        assert_eq!(f.model.as_deref(), Some("MiniMax-M3"));
        for bad in ["model=%20", "source=%20", "host=%20", "timeRange=%20"] {
            assert!(
                filters_from(&format!("/api/summary?{bad}")).is_err(),
                "{bad} 纯空白必须 400"
            );
        }
    }

    #[test]
    fn window_and_limit_ranges_fail_loudly() {
        // Issue #1 bug 1: days=abc used to be silently swallowed and the
        // handler answered a default window — a different question than the
        // one asked. The guard lives on the params layer the handlers share.
        let bad = parse_params("/x?days=abc");
        assert!(days_param(&bad).is_err());
        let zero = parse_params("/x?days=0");
        assert!(days_param(&zero).is_err(), "days=0 is a caller mistake");
        let big = parse_params("/x?days=366");
        assert!(days_param(&big).is_err());
        assert_eq!(days_param(&parse_params("/x")).unwrap(), None);
        assert_eq!(days_param(&parse_params("/x?days=365")).unwrap(), Some(365));

        assert!(limit_param(&parse_params("/x?limit=999"), 20, 100).is_err());
        assert!(limit_param(&parse_params("/x?limit=abc"), 20, 100).is_err());
        assert_eq!(limit_param(&parse_params("/x"), 20, 100).unwrap(), 20);
        assert_eq!(
            limit_param(&parse_params("/x?limit=1"), 20, 100).unwrap(),
            1
        );
    }

    /// R103: the embedded skill is valid frontmatter+markdown and the
    /// handler surfaces it with copy-ready fields.
    #[test]
    fn skill_endpoint_serves_embedded_markdown() {
        let body = handle_skill().unwrap();
        let v: serde_json::Value = serde_json::from_str(&body).expect("json");
        assert_eq!(v["name"], "tokenbuddy-analyze");
        let md = v["markdown"].as_str().unwrap();
        assert!(md.starts_with("---"), "frontmatter: {}", &md[..40]);
        assert!(md.contains("description: "), "frontmatter description");
        assert!(md.contains("## 什么时候用"), "body section");
        assert!(!v["description"].as_str().unwrap().is_empty());
        let hints = v["install_hints"].as_array().unwrap();
        assert!(hints.iter().any(|h| h.as_str().unwrap().contains(".zcode")));
    }

    // issue #52：offset 的空串/非法/越界都落在 400（#36/#50/#51 同一条
    // 纪律），缺参才是缺省翻页起点。
    #[test]
    fn context_search_offset_param_discipline() {
        let handle = crate::context::ContextHandle::new(
            std::env::temp_dir().join("tb_off_discipline_none.parquet"),
        );
        let err = |q: &str| handle_context_search(&handle, q).expect_err(q).to_string();
        assert!(err("/api/context/search?q=x&offset=").contains("不能为空串"));
        assert!(err("/api/context/search?q=x&offset=abc").contains("非负整数"));
        assert!(err("/api/context/search?q=x&offset=-3").contains("非负整数"));
        assert!(err("/api/context/search?q=x&offset=80000").contains("0–10000"));
        // 缺参 = offset 0；合法值必须穿过参数关到达索引层（本地真语料可
        // 以直接 200），而不是在参数校验处被误伤。失败时把错误串和索引状态
        // 带出来：这一步会真读本机日志、在固定临时路径上落语料再建索引，
        // 并行套件下偶发红（2026-11-29 门禁实测一次，单跑 3/3 绿），只印
        // `assertion failed` 无从归类。
        let reached = handle_context_search(&handle, "/api/context/search?q=x&offset=10");
        assert!(
            reached.is_ok(),
            "offset=10 应穿过参数关到达索引层，实际失败：{:?}（索引状态 {:?}）",
            reached.err(),
            handle.status()
        );
    }

    /// R109 — the reviews endpoint is an inbox: it serves what the background
    /// already wrote, bounds `limit`, switches cadence, and reports the periods
    /// that have no review instead of hiding them.
    #[test]
    fn reviews_endpoint_is_bounded_and_honest_about_gaps() {
        use tokenbuddy::review::Kind;
        let _guard = TEST_ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
        let home = statusline_isolated_home("reviews_endpoint");

        let get = |q: &str| {
            handle_reviews(q).map(|b| serde_json::from_str::<serde_json::Value>(&b).unwrap())
        };
        let body = get("/api/reviews").unwrap();
        // Empty home: no entries, and every period in the window is a gap.
        assert_eq!(body["kind"].as_str().unwrap(), "daily", "缺省是日档");
        assert_eq!(body["entries"].as_array().unwrap().len(), 0);
        assert_eq!(
            body["gaps"], 7,
            "a 7-period window with nothing written is 7 gaps"
        );
        assert_eq!(body["window"], 7);
        assert_eq!(body["cap"], Kind::Daily.cap());
        assert_eq!(body["kinds"].as_array().unwrap().len(), 3, "日/周/月 三档");

        // Cadence switch: each kind has its own cap and its own newest key.
        let weekly = get("/api/reviews?kind=weekly").unwrap();
        assert_eq!(weekly["kind_cn"].as_str().unwrap(), "周");
        assert_eq!(weekly["cap"], Kind::Weekly.cap());
        let monthly = get("/api/reviews?kind=monthly").unwrap();
        assert_eq!(monthly["cap"], Kind::Monthly.cap());
        let now = tokenbuddy::now_ts();
        assert_eq!(
            monthly["latest"].as_str().unwrap(),
            tokenbuddy::review::last_closed(Kind::Monthly, now).key
        );

        // Two reviews on disk → newest first, markdown verbatim, gaps drop.
        let yesterday = tokenbuddy::cn_day_label(tokenbuddy::cn_midnight(1));
        let older = tokenbuddy::cn_day_label(tokenbuddy::cn_midnight(2));
        tokenbuddy::review::write(Kind::Daily, &yesterday, "# 昨天\n\n正文").unwrap();
        tokenbuddy::review::write(Kind::Daily, &older, "# 前天").unwrap();
        let body = get("/api/reviews").unwrap();
        let entries = body["entries"].as_array().unwrap();
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[0]["key"].as_str().unwrap(), yesterday);
        assert_eq!(
            entries[0]["title"].as_str().unwrap(),
            format!("{yesterday}（日）")
        );
        assert_eq!(entries[0]["markdown"].as_str().unwrap(), "# 昨天\n\n正文");
        assert_eq!(body["gaps"], 5, "two of seven days now have a review");
        // The window is the requested one, not however many reviews came back —
        // day one has exactly one review against a seven-period window.
        assert_eq!(body["window"], 7);

        // Parameter discipline matches the rest of the API: bounds, empty values
        // and unknown cadences are 400s, not silent fallbacks.
        assert!(get("/api/reviews?limit=99")
            .unwrap_err()
            .to_string()
            .contains("1–52"));
        assert!(get("/api/reviews?limit=").is_err());
        assert!(get("/api/reviews?kind=").is_err());
        let err = get("/api/reviews?kind=yearly").unwrap_err().to_string();
        assert!(err.contains("daily|weekly|monthly"), "{err}");
        // `days` is the wrong knob here (DAYS_UNSUPPORTED turns it into a 400
        // at the router); the parameter must not silently mean "7".
        assert!(DAYS_UNSUPPORTED.iter().any(|(p, _)| *p == "/api/reviews"));

        std::env::remove_var("TOKENBUDDY_HOME");
        drop(home);
    }

    #[test]
    fn api_docs_table_covers_the_essential_endpoints() {
        let docs = api_endpoints();
        let arr = docs.as_array().expect("docs is an array");
        assert!(arr.len() >= 25, "endpoint count: {}", arr.len());
        let paths: Vec<&str> = arr.iter().filter_map(|e| e["path"].as_str()).collect();
        for must in [
            "/api/health",
            "/api/docs",
            "/api/summary",
            "/api/context/search",
            "/api/status",
        ] {
            assert!(
                paths.iter().any(|p| p.split('?').next() == Some(must)),
                "{must} documented"
            );
        }
        for e in arr {
            assert!(
                e["method"].is_string() && e["desc"].is_string(),
                "shape {e}"
            );
        }
    }

    #[test]
    fn masks_the_secret_but_keeps_unset_empty() {
        assert_eq!(mask_secret(""), "");
        assert_eq!(mask_secret("ab"), "••ab••");
        assert_eq!(mask_secret("sample-key"), "••-key••");
        assert!(!mask_secret("sample-key").contains("sample"));
    }

    #[test]
    fn decodes_the_model_names_the_dashboard_sends() {
        // URLSearchParams encodes '/' as %2F, '+' as %2B and a space as '+'.
        assert_eq!(
            percent_decode("Qwen%2FQwen3-Coder-480B"),
            "Qwen/Qwen3-Coder-480B"
        );
        assert_eq!(percent_decode("claude-x%2Bgpt-y"), "claude-x+gpt-y");
        assert_eq!(percent_decode("gpt-5+mini"), "gpt-5 mini");
        assert_eq!(percent_decode("claude-sonnet-4-5"), "claude-sonnet-4-5");
        // Decoding runs on bytes, so multi-byte UTF-8 survives.
        assert_eq!(percent_decode("%E6%B7%B7%E5%85%83"), "混元");
    }

    #[test]
    fn malformed_escapes_pass_through_verbatim() {
        assert_eq!(percent_decode("%2"), "%2");
        assert_eq!(percent_decode("100%"), "100%");
        assert_eq!(percent_decode("%zz"), "%zz");
    }

    #[test]
    fn params_are_decoded_and_split_on_the_first_equals_only() {
        let p = parse_params("/api/models?timeRange=30d&model=Qwen%2FQwen3-Coder-480B&source=all");
        assert_eq!(p.get("timerange").map(String::as_str), Some("30d"));
        assert_eq!(
            p.get("model").map(String::as_str),
            Some("Qwen/Qwen3-Coder-480B")
        );
        assert_eq!(p.get("source").map(String::as_str), Some("all"));
        assert!(parse_params("/api/models").is_empty());
    }

    /// A digest delta is only meaningful if both windows span the same
    /// duration; this is the regression test for the equal-length fix.
    #[test]
    fn digest_windows_cover_exactly_n_calendar_days_each() {
        for days in [1, 7, 30, 365] {
            let (cur_start, now, prev_start) = tokenbuddy::digest_windows(days);
            // issue #80:两个窗口各覆盖 N 个日历日——current 从 N-1 天前的
            // CN 零点起算(含今天),previous 从 2N-1 天前零点到 N-1 天前零点,
            // 都钉在 CN 午夜上,previous_start 不再随调用时刻漂移。
            assert_eq!(
                cur_start,
                tokenbuddy::cn_midnight(days - 1),
                "{days}d current must start at midnight(days-1)"
            );
            assert_eq!(
                prev_start,
                tokenbuddy::cn_midnight(2 * days - 1),
                "{days}d previous must start at midnight(2*days-1)"
            );
            assert_eq!(
                (cur_start - prev_start) % 86_400,
                0,
                "previous window must be whole days"
            );
            assert_eq!(
                cur_start - prev_start,
                days * 86_400,
                "{days}d previous must cover exactly N days"
            );
            assert!(now >= cur_start && now - cur_start < (days) * 86_400 + 86_400);
            // 同一天内两次调用窗口相同(#80 的 previous_start 漂移)。
            let (c2, _, p2) = tokenbuddy::digest_windows(days);
            assert_eq!((cur_start, prev_start), (c2, p2));
        }
    }

    fn fake_request(body: &'static str) -> tiny_http::Request {
        tiny_http::TestRequest::new()
            .with_method(tiny_http::Method::Post)
            .with_path("/api/fleet/config")
            .with_body(body)
            .into()
    }

    /// R3: with a token required, both presentation channels work — the
    /// Authorization header for scripts and ?token= for a page navigation.
    #[test]
    fn token_check_accepts_header_and_query() {
        let with_auth = |v: &str| [hdr("Authorization", v)];
        assert!(!request_has_token(&[], "/", "s3cret"));
        assert!(request_has_token(
            &with_auth("Bearer s3cret"),
            "/",
            "s3cret"
        ));
        assert!(!request_has_token(
            &with_auth("Bearer wrong"),
            "/",
            "s3cret"
        ));
        assert!(!request_has_token(
            &with_auth("Basic s3cret"),
            "/",
            "s3cret"
        ));
        assert!(request_has_token(&[], "/?token=s3cret", "s3cret"));
        assert!(!request_has_token(&[], "/?token=wrong", "s3cret"));
        // percent-encoded query values decode before comparing
        assert!(request_has_token(&[], "/?token=s3%20cret", "s3 cret"));
        // the token name in the query must match exactly
        assert!(!request_has_token(&[], "/?not_token=s3cret", "s3cret"));
    }

    #[test]
    fn zstd_acceptance_is_parsed_from_accept_encoding() {
        let hdrs = |v: &str| [hdr("Accept-Encoding", v)];
        assert!(client_accepts_zstd(&hdrs("zstd")));
        assert!(client_accepts_zstd(&hdrs("gzip, deflate, br, zstd")));
        assert!(client_accepts_zstd(&hdrs("ZSTD")));
        assert!(client_accepts_zstd(&hdrs("br;q=1.0, zstd;q=0.9")));
        assert!(!client_accepts_zstd(&hdrs("gzip, deflate, br")));
        assert!(!client_accepts_zstd(&[]));
    }

    #[test]
    fn token_compare_is_exact() {
        assert!(tokens_equal("abc", "abc"));
        assert!(!tokens_equal("abc", "abd"));
        assert!(!tokens_equal("abc", "abcd"));
        assert!(tokens_equal("", ""));
    }

    /// R3: a non-loopback bind without TOKENBUDDY_TOKEN refuses to come up.
    #[test]
    fn remote_bind_requires_token() {
        let (ip, port) = resolve_bind_addr(None, 8080, false).expect("default is loopback");
        assert_eq!(ip, std::net::IpAddr::from([127, 0, 0, 1]));
        assert_eq!(port, 8080);

        let (ip, port) = resolve_bind_addr(Some("::1"), 8080, false).expect("::1 is loopback");
        assert_eq!(ip.to_string(), "::1");
        assert_eq!(port, 8080);

        let (ip, port) = resolve_bind_addr(Some("192.0.2.5:9000"), 8080, true).expect("token set");
        assert_eq!(ip.to_string(), "192.0.2.5");
        assert_eq!(port, 9000);

        assert!(resolve_bind_addr(Some("0.0.0.0"), 8080, false).is_err());
        assert!(resolve_bind_addr(Some("not-an-ip"), 8080, true).is_err());
    }

    /// F3 (security audit 2026-09-28): the config endpoints used to read the
    /// whole body into a String, so an oversized request turned into resident
    /// memory. Now anything over the cap is refused unread.
    #[test]
    fn config_body_over_cap_is_refused_without_reading() {
        let big: &'static str = String::from_utf8(vec![b'a'; MAX_CONFIG_BODY_BYTES + 1])
            .unwrap()
            .leak();
        assert!(read_capped_body(&mut fake_request(big), MAX_CONFIG_BODY_BYTES).is_err());

        let at_cap: &'static str = String::from_utf8(vec![b'a'; MAX_CONFIG_BODY_BYTES])
            .unwrap()
            .leak();
        let body = read_capped_body(&mut fake_request(at_cap), MAX_CONFIG_BODY_BYTES)
            .expect("a body at exactly the cap is accepted");
        assert_eq!(body.len(), MAX_CONFIG_BODY_BYTES);

        assert_eq!(
            read_capped_body(
                &mut fake_request("{\"enabled\":true}"),
                MAX_CONFIG_BODY_BYTES
            )
            .expect("a small valid body round-trips"),
            "{\"enabled\":true}"
        );
    }

    fn hdr(name: &str, value: &str) -> Header {
        Header::from_bytes(name, value).expect("test header should be valid")
    }

    /// F1/F2 (security audit 2026-09-28): loopback Hosts pass, a rebinding
    /// domain in Host is refused, and the wrong port is refused too.
    #[test]
    fn host_allowlist_blocks_rebinding() {
        let extra: Vec<String> = vec!["box.lan".into()];
        for host in [
            "127.0.0.1:8080",
            "localhost:8080",
            "[::1]:8080",
            "127.0.0.1",
            "LOCALHOST",
        ] {
            assert!(
                host_allowed(host, 8080, &extra),
                "loopback host {host} must pass"
            );
        }
        for host in [
            "evil.com:8080",
            "evil.com",
            "localhost:9999",
            "127.0.0.1:1",
            "",
            "box.lan.evil.com",
        ] {
            assert!(
                !host_allowed(host, 8080, &extra),
                "host {host} must be refused"
            );
        }
        assert!(
            host_allowed("box.lan:8080", 8080, &extra),
            "explicitly allowed host passes"
        );
        assert!(
            host_allowed("Box.LAN", 8080, &extra),
            "allowed host matches case-insensitively"
        );
    }

    /// Only http loopback origins count as same-origin for writes.
    #[test]
    fn origin_check_passes_same_origin_only() {
        let extra: Vec<String> = Vec::new();
        assert!(origin_allowed("http://127.0.0.1:8080", 8080, &extra));
        assert!(origin_allowed("http://localhost:8080", 8080, &extra));
        for bad in [
            "https://127.0.0.1:8080",
            "http://evil.com:8080",
            "null",
            "http://localhost:9999",
            "ftp://127.0.0.1:8080",
        ] {
            assert!(
                !origin_allowed(bad, 8080, &extra),
                "origin {bad} must be refused"
            );
        }
    }

    /// The full guard: Host on every method, Origin/Sec-Fetch-Site on POST,
    /// headerless non-browser clients (curl, statusline) untouched.
    #[test]
    fn cross_origin_check_rules() {
        let extra: Vec<String> = Vec::new();
        let loopback = [hdr("Host", "127.0.0.1:8080")];
        let curl = [];

        // GET/POST with no Origin at all: scripts and curl, untouched.
        assert!(cross_origin_check("GET", &curl, 8080, &extra).is_ok());
        assert!(cross_origin_check("POST", &curl, 8080, &extra).is_ok());
        assert!(cross_origin_check("POST", &loopback, 8080, &extra).is_ok());

        // Rebinding: any method with an attacker Host is refused.
        let rebinding = [hdr("Host", "evil.com:8080")];
        assert!(cross_origin_check("GET", &rebinding, 8080, &extra).is_err());
        assert!(cross_origin_check("POST", &rebinding, 8080, &extra).is_err());

        // Drive-by CSRF: browser cross-site POST carries a foreign Origin.
        let csrf = [
            hdr("Host", "127.0.0.1:8080"),
            hdr("Origin", "http://evil.com:80"),
        ];
        assert_eq!(
            cross_origin_check("POST", &csrf, 8080, &extra),
            Err("Origin 跨源（CSRF 防护）")
        );

        // A same-origin POST from the dashboard passes.
        let same = [
            hdr("Host", "127.0.0.1:8080"),
            hdr("Origin", "http://127.0.0.1:8080"),
        ];
        assert!(cross_origin_check("POST", &same, 8080, &extra).is_ok());

        // Sec-Fetch-Site defence in depth when Origin is absent.
        let fetch = [
            hdr("Host", "127.0.0.1:8080"),
            hdr("Sec-Fetch-Site", "cross-site"),
        ];
        assert!(cross_origin_check("POST", &fetch, 8080, &extra).is_err());
        let none_fetch = [hdr("Host", "127.0.0.1:8080"), hdr("Sec-Fetch-Site", "none")];
        assert!(cross_origin_check("POST", &none_fetch, 8080, &extra).is_ok());
    }
    #[test]
    fn fmt_ago_and_span_are_human() {
        let now = 1_800_000_000;
        assert_eq!(fmt_ago(now - 30, now), "刚刚");
        assert_eq!(fmt_ago(now - 5 * 60, now), "5m前");
        assert_eq!(fmt_ago(now - 3 * 3600, now), "3h前");
        assert_eq!(fmt_ago(now - 2 * 86400, now), "2d前");
        assert_eq!(fmt_ago(0, now), "—");
        assert_eq!(fmt_span(30), "<1m");
        assert_eq!(fmt_span(45 * 60), "45m");
        assert_eq!(fmt_span(3 * 3600 + 12 * 60), "3h12m");
        assert_eq!(fmt_span(2 * 86400 + 4 * 3600), "2d4h");
    }
    #[test]
    fn fleet_segment_picks_tightest_window_per_host() {
        use tokenbuddy::fleet::FleetHostQuota;
        use tokenbuddy::quota::QuotaSnapshot;
        let now = 1_800_000_000;
        let mk = |source: &str, used: f64, resets: Option<i64>| QuotaSnapshot {
            source: source.into(),
            plan: "general".into(),
            window: "interval".into(),
            used_percent: used,
            resets_at: resets,
            collected_at: now,
            origin: String::from("file"),
        };
        let fq = vec![
            FleetHostQuota {
                host: "mac-mini".into(),
                snapshots: vec![
                    mk("minimax", 31.0, Some(now + 3600)),
                    mk("codex", 62.0, Some(now + 7200)),
                ],
                generated_at: Some(now),
            },
            FleetHostQuota {
                host: "ci-runner".into(),
                snapshots: vec![mk("minimax", 20.0, None)],
                generated_at: Some(now),
            },
        ];
        let seg = fleet_today_segment(&fq, now).unwrap();
        assert!(seg.contains("机群"), "{seg}");
        assert!(seg.contains("mac-mini 62%"), "{seg}");
        assert!(seg.contains("ci-runner 20%"), "{seg}");
        // 最紧的排最前。
        assert!(seg.find("mac-mini").unwrap() < seg.find("ci-runner").unwrap());
        // 无数据 → None。
        assert!(fleet_today_segment(&[], now).is_none());
        // 截断:最多 3 台。
        let many: Vec<FleetHostQuota> = (0..5)
            .map(|i| FleetHostQuota {
                host: format!("h{i}"),
                snapshots: vec![mk("x", i as f64 * 10.0 + 5.0, None)],
                generated_at: Some(now),
            })
            .collect();
        let seg3 = fleet_today_segment(&many, now).unwrap();
        assert_eq!(seg3.matches('%').count(), 3, "{seg3}");
    }

    /// issue #31：会话「复制跳转命令」模板必须与本机 CLI 的 --help 一致。
    /// 猜错的命令比没有命令更坏——用户粘到终端会直接报错（旧模板
    /// `zcode -s` 就是这么错的：zcode 没有 -s，真旗是 --resume）。
    /// 这张表是「已一手核对」的清单；本机装不上的 CLI 不许进表
    /// （mimo/pi 已移出，回落到「复制会话 ID」）。
    #[test]
    fn resume_command_templates_match_verified_cli_flags() {
        let src = include_str!("dashboard.html");
        let map = src
            .split("function resumeCommand")
            .nth(1)
            .and_then(|s| s.split("\nfunction ").next())
            .expect("resumeCommand map not found");
        for (source, cmd) in [
            ("claude", "claude --resume"),
            ("opencode", "opencode --session"),
            ("zcode", "zcode --resume"),
            ("hermes", "hermes --resume"),
            ("minimax", "mcode --session"),
        ] {
            assert!(
                tokenbuddy::SOURCE_NAMES.contains(&source),
                "{source}: 不是合法 source id"
            );
            assert!(
                map.contains(&format!("case '{source}'")),
                "{source}: 缺 resume 命令分支"
            );
            assert!(map.contains(cmd), "{source}: 模板里没有 `{cmd}`");
        }
        // 未实测的源不得硬编命令（本机无 mimocode/pi CLI，无法一手核对）。
        for absent in ["mimocode", "pi --session"] {
            assert!(
                !map.contains(absent),
                "{absent}: 未实测的 CLI 不得硬编命令（#31 的教训）"
            );
        }
    }

    #[test]
    fn dashboard_integration_view_contract() {
        use crate::dashboard_html;
        // #58:菜单改名「集成」,三种接入方式分块齐全,SKILL.md 默认折叠。
        // dashboard.html 是整页字符串,断言钉住验收要点,防止后续重构悄悄破坏。
        let html = dashboard_html();
        assert!(
            html.contains("data-view=\"skill\">集成</a>"),
            "导航项必须叫「集成」(data-view 仍为 skill)"
        );
        for marker in [
            "integ-card",
            "copyMcpConfig()",
            "copyIntegCurl()",
            "integMcpJson",
            "integCurl",
        ] {
            assert!(html.contains(marker), "集成视图缺 {marker}");
        }
        // Skill 块:SKILL.md 全文收在 <details> 里(默认折叠),且 data-no-i18n
        // ——文件内容是「用户的文件」,不是 UI 文案,不许被词典改写。
        let details = html
            .find("<details class=\"integ-details\">")
            .expect("SKILL.md 必须折叠在 details 里");
        let skill_md = html.find("id=\"skillMd\"").expect("skillMd 必须存在");
        assert!(details < skill_md, "skillMd 必须在 details 内部");
        let tag_end = html[skill_md..].find('>').expect("skillMd 标签未闭合");
        assert!(
            html[skill_md..skill_md + tag_end].contains("data-no-i18n"),
            "skillMd 必须标 data-no-i18n"
        );
        // /api/skill 数据源不动:面板仍从该端点取数。
        assert!(
            html.contains("fetch('/api/skill')"),
            "数据源 /api/skill 不许动"
        );
        // i18n 无漏翻:新增静态文案的中英文都要在词典里。
        for zh in [
            "接入 TokenBuddy",
            "复制 MCP 配置",
            "复制示例 curl",
            "查看 SKILL.md 全文",
            "集成",
        ] {
            assert!(html.contains(&format!("\"{zh}\":")), "词典缺词条:{zh}");
        }
    }

    #[test]
    fn dashboard_update_banner_uses_live_version() {
        use crate::dashboard_html;
        // #57:横幅的「当前 vX」只许用顶层实时版本;红点/安装钮要对
        // last_check.current_version === d.current_version 做防御。
        let html = dashboard_html();
        assert!(
            html.contains("可用（当前 v${d.current_version}）"),
            "横幅「当前」必须取顶层 current_version"
        );
        assert!(
            !html.contains("${lc.current_version}"),
            "横幅不许再引用 last_check 的快照版本"
        );
        assert!(
            html.contains("d.last_check.current_version === d.current_version"),
            "红点/安装钮必须校验检查记录属于当前版本"
        );
    }

    #[test]
    fn dashboard_health_panel_collapses_missing_sources() {
        use crate::dashboard_html;
        // #61:数据源面板只平铺「检测到/失败」,未检测到收进 details 折叠区,
        // 全空给提示行——面板不许比 CLI status 更吵。
        let html = dashboard_html();
        assert!(
            html.contains("filter(s => s.present || errs[s.id])"),
            "平铺区必须只留检测到/采集失败的源"
        );
        assert!(html.contains("health-missing"), "未检测到必须有折叠区");
        assert!(
            html.contains("个未检测到（展开）</summary>"),
            "折叠区摘要必须带计数"
        );
        assert!(
            html.contains("本机没有检测到任何 agent 日志目录</div>"),
            "全空时必须给提示行"
        );
        // 摘要计数的 EN 译文走 I18N_PATTERNS
        assert!(
            html.contains(r"^(\d+) 个未检测到（展开）$"),
            "词典缺摘要计数的 EN pattern"
        );
    }

    #[test]
    fn dashboard_layout_regressions_stay_fixed() {
        use crate::dashboard_html;
        // 2026-11-28 UI 评审真机复现的布局回归,断言钉住修法,防重构回退。
        let html = dashboard_html();
        // 复盘正文的排版规则全以 .md 为作用域;漏了这个类就退回全局 reset
        // (标题 24px、段落与列表间距全 0,挤成一坨)。
        assert!(
            html.contains("class=\"rv-body md hidden\" id=\"rvBody\""),
            "复盘正文容器必须带 md 类"
        );
        // grid 子项可收缩 + 表格包装器切断最小宽度传递:1280 宽下热力图面板
        // 曾把概览页撑到 1320px,1440 宽下工作收据面板撑到 1525px。
        assert!(
            html.contains(".grid-2col > * { min-width: 0; }"),
            "grid-2col 子项必须允许收缩"
        );
        assert!(
            html.contains(".table-wrap { overflow-x: auto; contain: inline-size;"),
            "table-wrap 必须切断最小内容宽度向祖先的传递"
        );
        // 来源下拉每个值只出现一次(gateway 曾在两个下拉里各重复一次)。
        for sel in ["id=\"ctxSource\"", "id=\"source\""] {
            let body = html
                .split(sel)
                .nth(1)
                .and_then(|s| s.split("</select>").next())
                .unwrap_or_default();
            assert_eq!(
                body.matches("<option value=\"gateway\">").count(),
                1,
                "{sel}: gateway 选项重复"
            );
        }
        // 坐标轴取整档、<html lang> 随语言切换。
        assert!(html.contains("function niceMax("), "坐标轴上限必须取整档");
        assert!(
            html.contains("document.documentElement.lang='en'"),
            "EN 模式必须同步 <html lang>"
        );
    }
}
