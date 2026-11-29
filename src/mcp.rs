//! `tokenbuddy mcp` — an MCP (Model Context Protocol) server over stdio.
//!
//! The ledger is exactly what a coding agent wants to query ("what did this
//! project cost me this week", "find the session where we debugged X"), and
//! MCP is the channel agents already speak: structured, discoverable, one
//! config line. Every tool is a thin wrapper over an existing store query —
//! same numbers as the dashboard by construction.
//!
//! Transport: newline-delimited JSON-RPC 2.0 on stdin/stdout (MCP stdio).
//! Nothing else may write to stdout in this mode. Zero new dependencies:
//! the protocol needs only serde_json and lines.

use crate::context::SearchFilter;
use crate::store::Store;
use serde_json::{json, Value};
use std::collections::HashMap;
use std::io::{BufRead, Write};

/// Run the stdio server loop. Blocks until stdin closes.
pub fn run() -> anyhow::Result<()> {
    let store = Store::open()?;
    let stdin = std::io::stdin();
    let mut stdout = std::io::stdout();
    for line in stdin.lock().lines() {
        let line = match line {
            Ok(l) => l,
            Err(_) => break,
        };
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let msg: Value = match serde_json::from_str(trimmed) {
            Ok(v) => v,
            Err(e) => {
                // Unparseable frame: reply with a protocol error (id unknown).
                write_msg(
                    &mut stdout,
                    &json!({"jsonrpc": "2.0", "id": null, "error": {"code": -32700, "message": format!("parse error: {e}")}}),
                )?;
                continue;
            }
        };
        if let Some(reply) = handle_message(&msg, &store) {
            write_msg(&mut stdout, &reply)?;
        }
    }
    Ok(())
}

fn write_msg(stdout: &mut std::io::Stdout, msg: &Value) -> anyhow::Result<()> {
    writeln!(stdout, "{msg}")?;
    stdout.flush()?;
    Ok(())
}

/// Handle one JSON-RPC message. Returns `None` for notifications (no `id`;
/// "notifications/initialized" and "notifications/cancelled" need no state
/// on our side).
fn handle_message(msg: &Value, store: &Store) -> Option<Value> {
    let id = msg.get("id").cloned();
    id.as_ref()?;
    let method = msg.get("method").and_then(|m| m.as_str()).unwrap_or("");
    let result = match method {
        "initialize" => Ok(json!({
            "protocolVersion": msg
                .pointer("/params/protocolVersion")
                .cloned()
                .unwrap_or_else(|| json!("2024-11-05")),
            "capabilities": {"tools": {}},
            "serverInfo": {
                "name": "tokenbuddy",
                "version": env!("CARGO_PKG_VERSION")
            }
        })),
        "ping" => Ok(json!({})),
        "tools/list" => Ok(json!({ "tools": tool_descriptors() })),
        "tools/call" => tools_call(msg, store),
        other => Err(format!("method not found: {other}")),
    };
    Some(match result {
        Ok(r) => json!({"jsonrpc": "2.0", "id": id, "result": r}),
        Err(e) => json!({"jsonrpc": "2.0", "id": id, "error": {"code": -32601, "message": e}}),
    })
}

/// tools/call: agent-facing errors (bad tool, bad args, query failure) come
/// back as an `isError` result — the agent can read and retry them — while
/// a malformed *request* (no name) is a protocol error.
fn tools_call(msg: &Value, store: &Store) -> Result<Value, String> {
    let name = msg
        .pointer("/params/name")
        .and_then(|n| n.as_str())
        .ok_or("tools/call requires params.name")?;
    let args = msg
        .pointer("/params/arguments")
        .cloned()
        .unwrap_or(json!({}));
    if !args.is_object() {
        return Err("params.arguments must be an object".into());
    }
    // issue #135:MCP 与 REST 同一条键名纪律——参数键归一小写,agent 照
    // schema 传 "Days"/"Source" 不再被静默丢弃退化成全量。
    let args = normalize_arg_keys(args);
    match call_tool(name, &args, store) {
        Ok(text) => Ok(json!({
            "content": [{"type": "text", "text": text}],
            "isError": false
        })),
        Err(e) => Ok(json!({
            "content": [{"type": "text", "text": format!("error: {e}")}],
            "isError": true
        })),
    }
}

/// issue #130:枚举参数与 REST 同一条纪律——非法值 400,不静默兜底默认。
/// 此前 `_ =>` 把「缺省」与「拼错」合并,metric="request"(少个 s)让
/// agent 拿到 token 数而以为是请求数,量纲差 15 万倍。
/// issue #161:MCP 的 model 过滤与 REST(#147)同一条哨兵纪律——all(大小
/// 写不敏感)=不过滤,不再当字面量把整本账静默清零;值本身的大小写由
/// store 行过滤做大小写不敏感匹配。
fn arg_model(args: &Value) -> anyhow::Result<Option<String>> {
    // issue #167:presence 语义——非字符串值报错,不折成「不过滤」。
    let raw = match args.get("model") {
        None => return Ok(None),
        Some(v) => v,
    };
    let m = raw
        .as_str()
        .ok_or_else(|| anyhow::anyhow!("参数 model 必须是字符串，得到 {raw}"))?
        .trim();
    if m.is_empty() {
        return Err(anyhow::anyhow!("参数 model 的值不能为空或纯空白"));
    }
    if m.eq_ignore_ascii_case("all") {
        return Ok(None);
    }
    Ok(Some(m.to_string()))
}

fn arg_enum<'a>(
    args: &'a Value,
    key: &str,
    allowed: &[&str],
    default: &'a str,
) -> Result<String, String> {
    // issue #159:presence 语义——键缺省才回落默认;键存在(空串/纯空白/
    // 数字/布尔/null/数组)一律校验,不折叠成「没传」。此前经 arg_str 的
    // as_str()+filter(empty) 把六种非法形态静默折成默认,与 REST 同参数
    // 400 相反语义。值侧大小写不敏感(#30/#147 纪律)。
    let raw = match args.get(key) {
        None => return Ok(default.to_string()),
        Some(v) => v,
    };
    let s = raw
        .as_str()
        .ok_or_else(|| format!("参数 {key} 必须是字符串，得到 {raw}"))?;
    let v = s.trim();
    if v.is_empty() {
        return Err(format!("参数 {key} 的值不能为空或纯空白"));
    }
    let lowered = v.to_ascii_lowercase();
    if allowed.contains(&lowered.as_str()) {
        Ok(lowered)
    } else {
        Err(format!(
            "参数 {key} 必须是 {} 之一，得到 “{v}”",
            allowed.join("|")
        ))
    }
}

/// issue #132:整型参数与 REST 同纪律——越界是错误,不是 .clamp() 静默夹取
/// (limit=101 曾静默回 50 条,days=366 静默回 365)。
fn arg_range(args: &Value, key: &str, default: i64, lo: i64, hi: i64) -> Result<i64, String> {
    // issue #132/#154:缺省回落默认;键存在则必须是整数(days="7" 字符串曾
    // 被 arg_i64 静默丢弃成全量),越界报错。
    let raw = match args.get(key) {
        None => return Ok(default),
        Some(v) => v,
    };
    let v = raw
        .as_i64()
        .ok_or_else(|| format!("参数 {key} 必须是整数，得到 {raw}"))?;
    if (lo..=hi).contains(&v) {
        Ok(v)
    } else {
        Err(format!("参数 {key} 超出范围（{lo}–{hi}）：{v}"))
    }
}

/// issue #127:MCP 的 source 过滤与 REST 同一条纪律——`all` 哨兵(大小写
/// 不敏感)=不过滤(此前当字面量把整本账静默清零,859M→0),白名单外
/// 报错并列出合法值(大小写不敏感,规范到小写)。
fn arg_source(args: &Value) -> anyhow::Result<Option<String>> {
    arg_source_ext(args, &[])
}

/// `extra` 是该工具自己的合法值(如 search_context 的 artifact——产物正文
/// 是语料的一个源,不是账本采集源,#60)。
fn arg_source_ext(args: &Value, extra: &[&str]) -> anyhow::Result<Option<String>> {
    // issue #167:presence 语义(#159 同族)——arg_str 曾把非字符串值
    // (数字/布尔/null)静默折成「没传」,source=123 变成整本账本。
    let raw = match args.get("source") {
        None => return Ok(None),
        Some(v) => v,
    };
    let v = raw
        .as_str()
        .ok_or_else(|| anyhow::anyhow!("参数 source 必须是字符串，得到 {raw}"))?
        .trim();
    if v.is_empty() {
        return Err(anyhow::anyhow!("参数 source 的值不能为空或纯空白"));
    }
    if v.eq_ignore_ascii_case("all") {
        return Ok(None);
    }
    let lowered = v.to_ascii_lowercase();
    if crate::SOURCE_NAMES.contains(&lowered.as_str()) || extra.contains(&lowered.as_str()) {
        Ok(Some(lowered))
    } else {
        Err(anyhow::anyhow!(
            "参数 source 必须是 {}{} 或 all，得到 “{v}”",
            crate::SOURCE_NAMES.join("|"),
            extra.iter().map(|e| format!("|{e}")).collect::<String>()
        ))
    }
}

/// issue #135:arguments 对象的键归一小写,与 REST 的 parse_params 同纪律。
fn normalize_arg_keys(args: Value) -> Value {
    match args {
        Value::Object(map) => Value::Object(
            map.into_iter()
                .map(|(k, v)| (k.to_ascii_lowercase(), v))
                .collect(),
        ),
        other => other,
    }
}

/// issue #220:presence 严格版——非字符串值(数字/布尔/null/数组/对象)
/// 响亮报错,绝不静默折成「没传」(arg_str 曾把过滤器整个丢弃,MCP 返回
/// 未过滤全量)。与 arg_source_ext(#167)同一条纪律。
fn arg_str_strict<'a>(args: &'a Value, key: &str) -> anyhow::Result<Option<&'a str>> {
    match args.get(key) {
        None => Ok(None),
        Some(raw) => raw
            .as_str()
            .map(Some)
            .ok_or_else(|| anyhow::anyhow!("参数 {key} 必须是字符串，得到 {raw}")),
    }
}

fn arg_str(args: &Value, key: &str) -> Option<String> {
    args.get(key)
        .and_then(|v| v.as_str())
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

/// `days` argument → absolute `date_start` (now - days*86400). days <= 0 or
/// absent means "everything".
fn arg_since(args: &Value, key: &str) -> anyhow::Result<Option<i64>> {
    // issue #116:days=N 按 schema 承诺的「UTC+8 day boundaries」= 近 N 个
    // 自然日,起点 cn_midnight(N-1)=今天 00:00,与 REST/CLI 同口径。
    // issue #132:越界(days<=0 或 >365)报错,不再被 filter 静默吞成全量。
    // issue #128:键存在但类型非法(days="7" 字符串)曾被 arg_i64 的 None
    // 折叠成「没传」→ 窗口静默退化成全量历史(7 天读数 6.69×)。presence
    // 语义:缺省回落,存在即校验。
    let raw = match args.get(key) {
        None => return Ok(None),
        Some(v) => v,
    };
    let d = raw
        .as_i64()
        .ok_or_else(|| anyhow::anyhow!("参数 {key} 必须是整数，得到 {raw}"))?;
    if (1..=365).contains(&d) {
        Ok(Some(crate::cn_midnight(d - 1)))
    } else {
        Err(anyhow::anyhow!("参数 {key} 超出范围（1–365）：{d}"))
    }
}

/// issue #192:search_context 响应封顶——按条弹出 results 直到序列化
/// 结果 ≤ 64KiB,产物保证是合法 JSON 并带 truncated 标志;条数清零仍超
/// (理论不可能)则退回空信封。
fn cap_search_reply(resp: &mut crate::context::SearchResponse) -> anyhow::Result<String> {
    const MCP_REPLY_CAP: usize = 64 * 1024;
    let mut dropped = 0usize;
    // issue #211:trace.returned 与交付的 len(results) 必须一致——弹条不
    // 同步 returned,同一响应自相矛盾(returned=100 / results=87),agent
    // 按 returned 推进 offset 翻页会永久漏掉被弹掉的命中。
    let sync_trace = |resp: &mut crate::context::SearchResponse| {
        resp.trace.returned = resp.trace.returned.saturating_sub(1);
    };
    let mut out = serde_json::to_string_pretty(&resp)?;
    while out.len() > MCP_REPLY_CAP && !resp.results.is_empty() {
        resp.results.pop();
        sync_trace(resp);
        dropped += 1;
        out = serde_json::to_string_pretty(&resp)?;
    }
    // issue #192:弹掉过条数必须显式告知——此前 truncated 只在「全部弹光
    // 仍超限」的空信封分支出现,单条巨型结果弹空后反而变小,标志永远
    // 不会出现(agent 无从知道少了多少条)。
    if dropped > 0 {
        // issue #195:信封必须保留响应的**全部**键(trace/session_headers/
        // project_matched 只在某几个字段出现,手抄键名曾整块丢掉——含 12 篇
        // session_digest)。整树改 Value:results 替换为弹出后的子集、加
        // truncated/note,其余键原样保留。
        //
        // issue #200:封顶判据量的是**交付物**——信封比裸响应多 truncated/
        // note 两键,#195 之前量完 8 键就交 10 键,交付体积可越限(实测
        // 65572 > 65536)。信封构建后再按交付体积继续弹,直到交付物本身
        // ≤ cap(或弹光)。
        loop {
            let mut v = serde_json::to_value(&resp)?;
            if let Some(obj) = v.as_object_mut() {
                obj.insert("results".to_string(), serde_json::to_value(&resp.results)?);
                obj.insert("truncated".to_string(), serde_json::json!(dropped));
                obj.insert(
                    "note".to_string(),
                    serde_json::json!(format!(
                        "dropped {dropped} results to stay under 64KiB; narrow the query or use offset paging"
                    )),
                );
            }
            out = serde_json::to_string_pretty(&v)?;
            if out.len() <= MCP_REPLY_CAP || resp.results.is_empty() {
                break;
            }
            resp.results.pop();
            sync_trace(resp);
            dropped += 1;
        }
    }
    Ok(out)
}

fn call_tool(name: &str, args: &Value, store: &Store) -> anyhow::Result<String> {
    match name {
        "usage_summary" => {
            let s = store.query_summary(
                arg_source(args)?.as_deref(),
                arg_model(args)?.as_deref(),
                arg_since(args, "days")?,
                None,
            )?;
            Ok(serde_json::to_string_pretty(&s)?)
        }
        "usage_timeline" => {
            let mode = match arg_enum(
                args,
                "mode",
                &["daily", "hourly", "weekly", "monthly"],
                "daily",
            )
            .map_err(anyhow::Error::msg)?
            .as_str()
            {
                "hourly" => crate::store::TimelineMode::Hourly,
                "weekly" => crate::store::TimelineMode::Weekly,
                "monthly" => crate::store::TimelineMode::Monthly,
                _ => crate::store::TimelineMode::Daily,
            };
            // issue #111:days 窗口是日历语义,补零判据随窗口显式给出——
            // 不再隐式依赖 de=None(REST 侧带上界后两路曾给出不同形状)。
            let since = arg_since(args, "days")?;
            let buckets = store.query_timeline(
                mode,
                arg_source(args)?.as_deref(),
                arg_model(args)?.as_deref(),
                since,
                None,
                since.is_some(),
            )?;
            Ok(serde_json::to_string_pretty(&buckets)?)
        }
        "daily_report" => {
            let days = arg_range(args, "days", 1, 1, 365).map_err(anyhow::Error::msg)?;
            let start = if days <= 1 {
                crate::cn_midnight(0)
            } else {
                crate::cn_midnight(days - 1)
            };
            let summary = store.query_summary(None, None, Some(start), None)?;
            let metrics = store.query_metrics(None, None, Some(start), None)?;
            let windows = store.query_windows()?;
            let anomalies = store.query_anomalies()?;
            let pivot = store.query_pivot(Some(start), None)?;
            let active =
                store.query_active_time(Some(crate::cn_midnight(days.saturating_sub(1))), None)?;
            let quota = crate::quota::collect_view(false);
            let receipts = crate::zcode::merged_receipts(start);
            let forecast = store.query_week_forecast()?;
            let input = crate::report::ReportInput {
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
            Ok(crate::report::render(&input))
        }
        "window_facts" => {
            let w = store.query_windows()?;
            Ok(serde_json::to_string_pretty(&w)?)
        }
        "quota" => {
            // Read-only path: file readers go live, configured collector
            // commands are never spawned from an agent session — an MCP
            // caller must not be able to silently launch processes.
            let view = crate::quota::collect_view(false);
            Ok(serde_json::to_string_pretty(&view)?)
        }
        "work_receipts" => {
            let days = arg_range(args, "days", 7, 1, 365).map_err(anyhow::Error::msg)?;
            let since = crate::cn_midnight(days - 1);
            let mut receipts = crate::zcode::merged_receipts(since);
            receipts.truncate(200);
            // R92:sessions 工具给的 session_id 直接深挖单个会话的收据。
            // issue #131:trim 对齐 arg_str 语义。
            // issue #228:session 与 search_context 的兄弟参数同走 presence
            // 严格版——arg_str 曾把非字符串值(数字/布尔)静默折成「没传」,
            // 整个过滤条件消失,agent 拿到未过滤全量收据而不自知。
            let session = arg_str_strict(args, "session")?
                .map(str::trim)
                .filter(|s| !s.is_empty());
            if let Some(p) = session {
                receipts.retain(|r| r.session_id.starts_with(p));
            }
            // R81:跨会话返工热点,agent 直接拿结论不用自己聚合。
            let rework = crate::zcode::rework_hotspots(&receipts, 10);
            Ok(serde_json::to_string_pretty(&serde_json::json!({
                "receipts": receipts,
                "rework_top": rework,
                "days": days,
            }))?)
        }
        "anomalies" => {
            let a = store.query_anomalies()?;
            Ok(serde_json::to_string_pretty(&a)?)
        }
        "project_pivot" => {
            let p = store.query_pivot(arg_since(args, "days")?, None)?;
            Ok(serde_json::to_string_pretty(&p)?)
        }
        "search_context" => {
            let query = arg_str(args, "query")
                .ok_or_else(|| anyhow::anyhow!("search_context requires a query string"))?;
            // issue #204:REST 入口把内联语法解析失败转 400(#68/#73);MCP
            // 曾裸传 query,库层 unwrap_or_default 把非法过滤值静默降级成
            // 检索词(source:bogus 200/216 条、days:999 窗口整个消失)。
            // 同一纪律:入口先验,错误上抛,不静默降级。
            crate::context::parse_query_syntax(&query).map_err(anyhow::Error::msg)?;
            // issue #132:合法域与 REST 对齐(1–100),越界报错不再 clamp 静默
            // 截断——limit=100 曾只回 50 条且无任何截断标志。
            let limit = arg_range(args, "limit", 10, 1, 100).map_err(anyhow::Error::msg)? as usize;
            // The index is built on demand and dropped at the end of this
            // call — an MCP session sits idle most of the time, so holding
            // ~165 MB between calls would betray the memory budget. It reads
            // context.parquet (the conversation store), not data.parquet.
            // issue #60:MCP 与 HTTP 同口径——同一份 build_with_artifacts,
            // 产物正文(source=artifact)对 agent 同样可检。
            let context_path = crate::data_dir().join("context.parquet");
            let index = crate::context::ContextIndex::build_with_artifacts(&context_path)?;
            let src = arg_source_ext(args, &["artifact"])?;
            // issue #171:project 认 all 哨兵(与 REST 同语义),此前当字面量。
            let proj = arg_str_strict(args, "project")?
                .map(str::trim)
                .filter(|p| !p.is_empty() && !p.eq_ignore_ascii_case("all"));
            // issue #217:role/exclude_session 两个维度 REST 生效、MCP 曾静默
            // 忽略(role=user 应 50 条实得 2039 且混 assistant)。同 REST 纪律:
            // role CI 白名单 + all 哨兵;exclude_session 逗号分隔。
            let role = match arg_str_strict(args, "role")?.map(str::trim) {
                None => None,
                Some(t) if t.eq_ignore_ascii_case("all") || t.is_empty() => None,
                Some(t) => {
                    let l = t.to_ascii_lowercase();
                    if matches!(
                        l.as_str(),
                        "user" | "assistant" | "session_digest" | "artifact"
                    ) {
                        Some(l)
                    } else {
                        return Err(anyhow::anyhow!(
                            "参数 role 必须是 user|assistant|session_digest|artifact 或 all，得到 “{t}”"
                        ));
                    }
                }
            };
            let exclude_sessions_owned: Vec<String> = arg_str_strict(args, "exclude_session")?
                .unwrap_or_default()
                .split(',')
                .map(|x| x.trim().to_string())
                .filter(|x| !x.is_empty())
                .collect();
            let exclude_sessions: Vec<&str> =
                exclude_sessions_owned.iter().map(|s| s.as_str()).collect();
            // issue #52：MCP 侧与 HTTP 同口径翻页（作用于 top-up 后的最终序列）。
            let offset =
                arg_range(args, "offset", 0, 0, 10_000).map_err(anyhow::Error::msg)? as usize;
            let mut resp = index.search_with_clicks(
                &query,
                &SearchFilter {
                    limit,
                    offset,
                    source: src.as_deref(),
                    project: proj,
                    // issue #120:session 过滤器 schema 宣传了却从未接线,
                    // 任何值(含不存在的)都返未过滤全量。REST 同参数生效,
                    // 此处对齐。
                    // issue #210:session 认 all 哨兵(与 REST/project 同语义),
                    // 此前当字面前缀静默 0 条。
                    session: arg_str_strict(args, "session")?
                        .map(str::trim)
                        .filter(|s| !s.is_empty() && !s.eq_ignore_ascii_case("all")),
                    role: role.as_deref(),
                    exclude_sessions: &exclude_sessions,
                    since: arg_since(args, "days")?,
                },
                &HashMap::new(),
            );
            // Keep replies bounded for the agent: the full response carries
            // session headers and trace detail that bloat the context window.
            // issue #192:String::truncate(64KiB) 在中文语料上必撞非字符边界
            // panic → 整个 MCP server abort;截断点切进转义序列也是非法
            // JSON。改为按条弹出 results 直到序列化结果越界为止——产物
            // 永远是合法 JSON,且附 truncated 标志。
            cap_search_reply(&mut resp)
        }
        "sessions" => {
            // R90 — 第 12 工具:最近会话清单。agent 拿到 session_id 后
            // 可接 work_receipts / search_context 深挖,构成闭环。
            let days = arg_range(args, "days", 7, 1, 365).map_err(anyhow::Error::msg)?;
            let top = arg_range(args, "top", 15, 1, 50).map_err(anyhow::Error::msg)? as usize;
            // issue #131:arg_str 自带 trim,与 usage_summary 的 source 同一语义。
            let source = arg_source(args)?;
            let start = crate::cn_midnight(days - 1);
            let insights =
                store.query_insights(source.as_deref(), None, Some(start), None, usize::MAX)?;
            let total = insights.sessions.len();
            let mut rows = insights.sessions;
            rows.sort_by_key(|r| std::cmp::Reverse(r.last_ts));
            rows.truncate(top);
            Ok(serde_json::to_string_pretty(&serde_json::json!({
                "days": days,
                "total_in_range": total,
                // issue #203:行内 requests 在缺 request_count 列的源上是
                // 行数,降级信号与 digest/HTTP insights 同一口径。
                "requests_are_row_counts": store.requests_are_row_counts(),
                "sessions": rows.iter().map(|r| serde_json::json!({
                    "source": r.source,
                    "session_id": r.session_id,
                    "archetype": r.archetype,
                    "requests": r.requests,
                    "total_tokens": r.total_tokens,
                    "last_ts": r.last_ts,
                })).collect::<Vec<_>>(),
            }))?)
        }
        "source_health" => {
            let report = crate::doctor::diagnose()?;
            Ok(serde_json::to_string_pretty(&report)?)
        }
        // issue #27:HTTP 侧分析套路的 MCP 对应物——模型分布 / 投入时长 /
        // 逐请求指标 / 本期 vs 上期 / 高频组合热力图,「同源同口径」在
        // 能力集合上也成立。
        "models" => {
            let m = store.query_models(
                arg_source(args)?.as_deref(),
                arg_model(args)?.as_deref(),
                arg_since(args, "days")?,
                None,
            )?;
            Ok(serde_json::to_string_pretty(&m)?)
        }
        "metrics" => {
            let m = store.query_metrics(
                arg_source(args)?.as_deref(),
                arg_model(args)?.as_deref(),
                arg_since(args, "days")?,
                None,
            )?;
            Ok(serde_json::to_string_pretty(&m)?)
        }
        "active_time" => {
            let days = arg_range(args, "days", 7, 1, 365).map_err(anyhow::Error::msg)?;
            let a = store.query_active_time(Some(crate::cn_midnight(days - 1)), None)?;
            Ok(serde_json::to_string_pretty(&a)?)
        }
        "digest" => {
            let days = arg_range(args, "days", 7, 1, 365).map_err(anyhow::Error::msg)?;
            let (cur_start, now, prev_start) = crate::digest_windows(days);
            let cur = store.query_summary(None, None, Some(cur_start), Some(now))?;
            let prev = store.query_summary(None, None, Some(prev_start), Some(cur_start))?;
            let delta = |a: u64, b: u64| -> Option<f64> {
                if b > 0 {
                    Some((a as f64 - b as f64) / b as f64)
                } else {
                    None
                }
            };
            Ok(serde_json::to_string_pretty(&serde_json::json!({
                "days": days,
                "window": {
                    "window_start": cur_start,
                    "window_end": now,
                    "previous_start": prev_start,
                    "window_kind": "cn_calendar",
                },
                // issue #203:#188 只铺了 REST 一侧;MCP 同一降级信号,
                // 与 HTTP digest(同名字段)同口径。
                "requests_are_row_counts": store.requests_are_row_counts(),
                "current": {
                    "tokens": cur.total_tokens,
                    "requests": cur.total_requests,
                    "cache_read": cur.total_cache_read_tokens,
                },
                "previous": {
                    "tokens": prev.total_tokens,
                    "requests": prev.total_requests,
                    "cache_read": prev.total_cache_read_tokens,
                },
                "delta": {
                    "tokens": delta(cur.total_tokens, prev.total_tokens),
                    "requests": delta(cur.total_requests, prev.total_requests),
                },
            }))?)
        }
        "heatmap" => {
            let mode = arg_enum(
                args,
                "mode",
                &["model_x_source", "model_x_day"],
                "model_x_source",
            )
            .map_err(anyhow::Error::msg)?;
            let metric = arg_enum(
                args,
                "metric",
                &["total_tokens", "requests", "avg_duration_ms"],
                "total_tokens",
            )
            .map_err(anyhow::Error::msg)?;
            let h = store.query_heatmap(
                &mode,
                &metric,
                arg_source(args)?.as_deref(),
                arg_model(args)?.as_deref(),
                arg_since(args, "days")?,
                None,
            )?;
            Ok(serde_json::to_string_pretty(&h)?)
        }
        "gateway_status" => {
            #[cfg(feature = "gateway")]
            {
                let cfg = crate::gateway::load_config_strict()?;
                // MCP 是独立进程,看不到 serve 里的在线监听;报配置态 +
                // 账本事实,在线状态明确说去面板看。
                let rows = crate::gateway::collect_records().unwrap_or_default();
                let (input, output, cache): (u64, u64, u64) =
                    rows.iter().fold((0, 0, 0), |(i, o, c), r| {
                        (
                            i + r.input_tokens,
                            o + r.output_tokens,
                            c + r.cache_read_tokens,
                        )
                    });
                Ok(serde_json::to_string_pretty(&serde_json::json!({
                    "enabled": cfg.enabled,
                    "listen": cfg.listen,
                    "note": "在线状态与本进程无关——serve 进程的面板「网关」页或 GET /api/gateway 才是在线事实",
                    "providers": cfg.providers.iter().map(|p| serde_json::json!({
                        "id": p.id, "protocol": p.protocol, "base_url": p.base_url,
                        "models": p.models, "dialects": p.dialects,
                    })).collect::<Vec<_>>(),
                    "ledger": {
                        "rows": rows.len(),
                        "input_tokens": input,
                        "output_tokens": output,
                        "cache_read_tokens": cache,
                        "by_client": rows.iter().fold(std::collections::BTreeMap::new(), |mut m: std::collections::BTreeMap<String, u64>, r| {
                            *m.entry(r.session_id.clone().unwrap_or_default()).or_insert(0) += r.output_tokens;
                            m
                        }),
                    },
                }))?)
            }
            #[cfg(not(feature = "gateway"))]
            Ok(serde_json::json!({"enabled": false, "note": "本构建未编译网关"}).to_string())
        }
        other => Err(anyhow::anyhow!("unknown tool: {other}")),
    }
}

fn tool_descriptors() -> Value {
    let obj = |name: &str, description: &str, props: Value, required: Value| {
        json!({
            "name": name,
            "description": description,
            "inputSchema": {
                "type": "object",
                "properties": props,
                "required": required
            }
        })
    };
    json!([
        obj("usage_summary",
            "Token usage totals for the local machine: total tokens, input/output, cache read/write, requests, per-source and per-model rollups. Same numbers as the TokenBuddy dashboard.",
            json!({
                "days": {"type": "integer", "description": "Only include the last N days (UTC+8 day boundaries). Omit for all time."},
                "source": {"type": "string", "description": "Filter by tool id: claude, codex, gemini, qwen, zcode, opencode, qoder, mimo, pi, workbuddy, minimax, hermes, cline, roocode, kilo, kimi, amp, gateway, mirasim, dsh."},
                // issue #168:#84/#147 后是精确匹配(大小写不敏感),schema 曾宣称 substring——
                // 照 schema 传前缀静默拿 0 或少算账单。
                "model": {"type": "string", "description": "Filter by exact model name (case-insensitive; not a substring match)."}
            }),
            json!([])),
        obj("usage_timeline",
            "Token usage over time as buckets, for spotting trends and busy days.",
            json!({
                "mode": {"type": "string", "enum": ["daily", "weekly", "monthly", "hourly"], "description": "Bucket size. Default daily."},
                "days": {"type": "integer", "description": "Only include the last N days."},
                "source": {"type": "string", "description": "Filter by tool id."},
                "model": {"type": "string", "description": "Filter by model name."}
            }),
            json!([])),
        obj("daily_report",
            "Markdown report for one window: KPIs, per-tool, per-model top 5, 5-hour window facts, anomalies, project × model pivot. The fastest way to answer 'how much did I use recently'.",
            json!({
                "days": {"type": "integer", "description": "Window length in days. 1 (default) = today only (UTC+8 midnight)."}
            }),
            json!([])),
        obj("window_facts",
            "5-hour usage window segments (like Claude's weekly limits, self-referenced): open window, remaining-to-own-P90, 28-day P90 baseline. Local facts only, no official quota.",
            json!({}),
            json!([])),
        obj("quota",
            "Provider-reported plan capacity (套餐余量) read locally with zero outbound calls: Codex rollout rate_limits, the Claude .claude.json limit cache, plus any configured command collectors' last stored reading. Never runs collector commands.",
            json!({}),
            json!([])),
        obj("work_receipts",
            "Work receipts (工作收据): per-session files changed, shell commands, test runs and tool-call counts, extracted from ZCode part rows, Claude transcript tool_use blocks and OpenCode session_message — deterministic evidence, not self-report. Never spawns processes.",
            json!({
                "days": {"type": "integer", "description": "Only include the last N days (1-365, default 7)."},
                "session": {"type": "string", "description": "Filter by session-id prefix (from the sessions tool) to drill into one session."}
            }),
            json!([])),
        obj("anomalies",
            "Days whose usage deviated from the same-weekday baseline (weekday-stratified median/MAD robust z, |z|>3.5). Needs ~3 weeks of history before it reports anything.",
            json!({}),
            json!([])),
        obj("project_pivot",
            "Usage pivoted by project × model: which working directory burned the tokens.",
            json!({
                "days": {"type": "integer", "description": "Only include the last N days."}
            }),
            json!([])),
        obj("search_context",
            "Full-text search over every conversation turn the local agents ever logged (user + assistant text; tool output excluded) plus artifact file contents (source:artifact — receipt-whitelisted md/html, 2 MiB per-file cap; days filters artifacts by file mtime). Supports query syntax: source:claude, source:artifact, project:foo, role:user, days:7, -excluded, \"exact phrase\". First call builds the index (a few seconds on large corpora).",
            json!({
                "query": {"type": "string", "description": "Search text; may include the field filters above."},
                // issue #155:schema 与代码同契约——#132 后合法域是 1–100,声明 1-50
                // 让 agent 永远不会请求 >50,#132 对调用方不可见。
                "limit": {"type": "integer", "description": "Max hits to return (1-100, default 10)."},
                "offset": {"type": "integer", "description": "Skip the first N final hits to page (0-10000, default 0)."},
                "source": {"type": "string", "description": "Filter by tool id, or \"artifact\" for artifact file contents."},
                "project": {"type": "string", "description": "Filter by project path."},
                "session": {"type": "string", "description": "Filter by session-id prefix (from the sessions or work_receipts tools)."},
                // issue #217:role/exclude_session 曾只活在 REST,schema 不宣传
                // 但参数悄悄生效的一直是另一半;接线后 schema 同步。
                "role": {"type": "string", "enum": ["user", "assistant", "session_digest", "artifact"], "description": "Filter by speaker role (case-insensitive; all = no filter)."},
                "exclude_session": {"type": "string", "description": "Comma-separated session-id prefixes to drop from results."},
                "days": {"type": "integer", "description": "Only search the last N days (artifact hits: by file mtime)."}
            }),
            json!(["query"])),
        obj("sessions",
            "Recent coding sessions, newest first, with archetype (单发/快问/标准/深度/马拉松), request count and tokens — a session index to cross-reference with work_receipts and search_context.",
            json!({
                "days": {"type": "integer", "description": "Only include the last N days (1-365, default 7)."},
                "source": {"type": "string", "description": "Filter by tool id."},
                "top": {"type": "integer", "description": "Max sessions to return (1-50, default 15)."}
            }),
            json!([])),
        obj("source_health",
            "Per-source diagnostics: where each tool's local logs live, whether they are readable, why a source might be missing from the totals.",
            json!({}),
            json!([])),
        obj("models",
            "Per-model comparison for a window: which model burned the tokens (HTTP twin: GET /api/models).",
            json!({
                "days": {"type": "integer", "description": "Only include the last N days."},
                "source": {"type": "string", "description": "Filter by tool id."},
                "model": {"type": "string", "description": "Filter by model name."}
            }),
            json!([])),
        obj("metrics",
            "Per-request aggregates for a window: duration, TTFT, cache efficiency (HTTP twin: GET /api/metrics).",
            json!({
                "days": {"type": "integer", "description": "Only include the last N days."},
                "source": {"type": "string", "description": "Filter by tool id."},
                "model": {"type": "string", "description": "Filter by model name."}
            }),
            json!([])),
        obj("active_time",
            "Active wall-clock time per day, split by source and project, with overlap/unattributed caveats (HTTP twin: GET /api/active-time).",
            json!({
                "days": {"type": "integer", "description": "Window length in days (1-365, default 7, UTC+8 midnights)."}
            }),
            json!([])),
        obj("digest",
            "This period vs the previous equal-length period: totals and change ratios (HTTP twin: GET /api/digest).",
            json!({
                "days": {"type": "integer", "description": "Window length in days (1-365, default 7)."}
            }),
            json!([])),
        obj("heatmap",
            "Model × source (or model × day) matrix of tokens/requests/duration — spot high-frequency low-value combos (HTTP twin: GET /api/heatmap).",
            json!({
                "mode": {"type": "string", "enum": ["model_x_source", "model_x_day"]},
                "metric": {"type": "string", "enum": ["total_tokens", "requests", "avg_duration_ms"]},
                "days": {"type": "integer", "description": "Only include the last N days."},
                "source": {"type": "string", "description": "Filter by tool id."},
                "model": {"type": "string", "description": "Filter by model name."}
            }),
            json!([])),
        obj("gateway_status",
            "Local TokenBuddy gateway (R108): config state (enabled/listen/providers), plus what the gateway has metered into the ledger so far — rows, tokens, per-client output split. Config facts only; live listener state lives in the serve process's dashboard.",
            json!({}),
            json!([])),
    ])
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::store::{records_to_batch, write_parquet};
    use crate::{Source, TokenRecord};

    /// Tests that touch TOKENBUDDY_HOME serialize on crate::TEST_ENV_LOCK:
    /// the env var is process-global and other tests in this binary must not
    /// see it.
    fn temp_home(tag: &str) -> PathBufGuard {
        let dir = std::env::temp_dir().join(format!(
            "tb-mcp-{}-{}-{}",
            tag,
            std::process::id(),
            crate::now_ts()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        std::env::set_var("TOKENBUDDY_HOME", &dir);
        PathBufGuard { dir }
    }

    /// Removes the temp store and unsets the override on drop.
    struct PathBufGuard {
        dir: std::path::PathBuf,
    }
    impl Drop for PathBufGuard {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.dir);
            std::env::remove_var("TOKENBUDDY_HOME");
        }
    }

    fn seeded_records(n: usize) -> Vec<(String, TokenRecord)> {
        (0..n)
            .map(|i| {
                let r = TokenRecord {
                    unsplit_tokens: 0,
                    source: if i % 2 == 0 {
                        Source::Claude
                    } else {
                        Source::Zcode
                    },
                    model: "test-model".into(),
                    input_tokens: 10,
                    output_tokens: 5,
                    cache_read_tokens: 2,
                    cache_creation_tokens: 0,
                    timestamp: 1_788_874_500 + i as i64,
                    session_id: Some(format!("s{i}")),
                    project: String::new(),
                    duration_ms: Some(100),
                    ttft_ms: None,
                    credits: 0.0,
                    context_ratio: 0.0,
                    record_id: Some(format!("r{i}")),
                    sidechain: false,
                    merge_key: None,
                    request_count: 1,
                };
                (format!("k{i}"), r)
            })
            .collect()
    }

    #[test]
    fn protocol_replies_follow_jsonrpc_shape() {
        let _guard = crate::TEST_ENV_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let guard = temp_home("protocol");
        let store = Store::open().expect("store on empty home");
        let msg = |s: &str| serde_json::from_str(s).unwrap();

        // initialize → serverInfo + protocol version echo.
        let reply = handle_message(
            &msg(r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-03-26"}}"#),
            &store,
        )
        .unwrap();
        assert_eq!(reply["id"], 1);
        assert_eq!(reply["result"]["serverInfo"]["name"], "tokenbuddy");
        assert_eq!(reply["result"]["protocolVersion"], "2025-03-26");

        // tools/list → every tool carries name, description and a schema.
        let reply = handle_message(
            &msg(r#"{"jsonrpc":"2.0","id":2,"method":"tools/list"}"#),
            &store,
        )
        .unwrap();
        let tools = reply["result"]["tools"].as_array().unwrap();
        assert!(tools.len() >= 8, "eight tools advertised");
        for t in tools {
            assert!(t["name"].is_string(), "tool name");
            assert!(t["description"].is_string(), "tool description");
            assert_eq!(t["inputSchema"]["type"], "object");
        }

        // Notifications (no id) get no reply at all.
        assert!(handle_message(
            &msg(r#"{"jsonrpc":"2.0","method":"notifications/initialized"}"#),
            &store
        )
        .is_none());

        // Unknown method → JSON-RPC error, not a crash.
        let reply = handle_message(
            &msg(r#"{"jsonrpc":"2.0","id":3,"method":"resources/list"}"#),
            &store,
        )
        .unwrap();
        assert_eq!(reply["error"]["code"], -32601);

        // Unknown tool → isError result the agent can read.
        let reply = handle_message(
            &msg(r#"{"jsonrpc":"2.0","id":4,"method":"tools/call","params":{"name":"nope","arguments":{}}}"#),
            &store,
        )
        .unwrap();
        assert_eq!(reply["result"]["isError"], true);
        drop(guard);
    }

    #[test]
    fn tools_read_a_synthetic_ledger() {
        let _guard = crate::TEST_ENV_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let guard = temp_home("ledger");
        let dir = guard.dir.clone();
        let batch = records_to_batch(&seeded_records(6));
        write_parquet(&dir.join("data.parquet"), &batch).unwrap();
        let store = Store::open().expect("store");

        let call = |name: &str, args: &str| {
            let msg = serde_json::from_str::<Value>(&format!(
                r#"{{"jsonrpc":"2.0","id":9,"method":"tools/call","params":{{"name":"{name}","arguments":{args}}}}}"#
            ))
            .unwrap();
            let reply = handle_message(&msg, &store).unwrap();
            assert!(reply["error"].is_null(), "no protocol error: {reply}");
            let r = &reply["result"];
            assert_eq!(r["isError"], false, "tool ok: {}", r["content"][0]["text"]);
            r["content"][0]["text"].as_str().unwrap().to_string()
        };

        // usage_summary: 6 records × (10 in + 5 out + 2 cache read) = 102;
        // the ledger's total_tokens includes cache reads by definition.
        let text = call("usage_summary", "{}");
        let s: Value = serde_json::from_str(&text).unwrap();
        assert_eq!(s["total_tokens"], 102);
        assert_eq!(s["total_requests"], 6);

        // days filter excludes everything when the window cannot reach the seeds.
        let text = call("usage_summary", r#"{"days":1}"#);
        let s: Value = serde_json::from_str(&text).unwrap();
        assert_eq!(s["total_tokens"], 0);

        // source filter narrows to the even (claude) records only.
        let text = call("usage_summary", r#"{"source":"claude"}"#);
        let s: Value = serde_json::from_str(&text).unwrap();
        assert_eq!(s["total_requests"], 3);

        // R90 sessions:合成账本的会话清单(分型/请求数/token),top 截断。
        let text = call("sessions", r#"{"days":365,"top":3}"#);
        let s: Value = serde_json::from_str(&text).unwrap();
        let list = s["sessions"].as_array().unwrap();
        assert!(!list.is_empty() && list.len() <= 3, "{s}");
        let first = &list[0];
        assert!(first["session_id"].as_str().unwrap().starts_with('s'));
        assert!(first["archetype"].as_str().is_some());
        assert!(first["total_tokens"].as_u64().unwrap() > 0);
        assert!(s["total_in_range"].as_u64().unwrap() >= list.len() as u64);
        // issue #203:MCP 通道的降级信号与 REST 同名同口径,digest/sessions
        // 两个对象形响应都必须携带。
        assert_eq!(s["requests_are_row_counts"], false);

        let text = call("digest", "{}");
        let s: Value = serde_json::from_str(&text).unwrap();
        assert_eq!(s["requests_are_row_counts"], false);

        // issue #204:非法内联过滤值必须 isError 上抛,不得静默降级成检索词
        // (REST 同句是 400;MCP 曾 200 且全量未过滤)。days 越界同款。
        // issue #217:role 参数接线后,非法值同样 isError,不得静默忽略
        // (REST 生效、MCP 返回未过滤全量曾差 40×)。
        for bad_args in [
            r#"{"query":"崩溃","role":"bogus"}"#,
            r#"{"query":"崩溃","role":"user,assistant"}"#,
            // issue #220:非字符串值必须响亮报错,不得静默折成「没传」。
            r#"{"query":"崩溃","role":123}"#,
            r#"{"query":"崩溃","exclude_session":true}"#,
            r#"{"query":"崩溃","session":["x"]}"#,
        ] {
            let msg = serde_json::json!({
                "jsonrpc": "2.0", "id": 44, "method": "tools/call",
                "params": {"name": "search_context", "arguments": serde_json::from_str::<Value>(bad_args).unwrap()}
            });
            let reply = handle_message(&msg, &store).unwrap();
            let r = &reply["result"];
            assert_eq!(r["isError"], true, "非法 role {bad_args} 必须可被发现");
        }
        for bad_q in ["source:bogus 崩溃", "days:999 崩溃", "role:bogus"] {
            let msg = serde_json::json!({
                "jsonrpc": "2.0", "id": 42, "method": "tools/call",
                "params": {"name": "search_context",
                           "arguments": {"query": bad_q}}
            });
            let reply = handle_message(&msg, &store).unwrap();
            let r = &reply["result"];
            assert_eq!(
                r["isError"], true,
                "非法内联过滤 {bad_q} 必须可被发现,不得静默降级"
            );
        }
        // 内联 all 哨兵(#205/#206)在 MCP 通道同语义:不报错、不过滤。
        for ok_q in [
            "source:all 崩溃",
            "role:all 崩溃",
            "project:all session:all 崩溃",
        ] {
            let msg = serde_json::json!({
                "jsonrpc": "2.0", "id": 43, "method": "tools/call",
                "params": {"name": "search_context",
                           "arguments": {"query": ok_q, "limit": 1}}
            });
            let reply = handle_message(&msg, &store).unwrap();
            assert!(reply["error"].is_null(), "{ok_q} 是合法哨兵: {reply}");
            let r = &reply["result"];
            assert_eq!(
                r["isError"], false,
                "{ok_q} 不得报错: {}",
                r["content"][0]["text"]
            );
        }

        // daily_report renders the markdown with the same numbers by construction.
        // R62/R69/R70 的三个新节必须在:出口矩阵的回归锚点。
        let text = call("daily_report", r#"{"days":30}"#);
        for section in ["## 投入时长", "## 工作收据", "## 套餐余量", "## 周终外推"]
        {
            assert!(text.contains(section), "daily_report missing {section}");
        }
        assert!(text.contains("TokenBuddy"), "report title");

        // window_facts/anomalies/pivot answer on a tiny ledger without blowing up.
        for name in [
            "window_facts",
            "anomalies",
            "project_pivot",
            "quota",
            "work_receipts",
        ] {
            let text = call(name, "{}");
            serde_json::from_str::<Value>(&text).expect("valid JSON out");
        }
        drop(guard);
    }

    /// issue #60 —— MCP 的 search_context 与 HTTP 同口径:同一个
    /// build_with_artifacts,产物正文(source=artifact)对 agent 同样可检,
    /// 命中带路径。真实管线:合成 zcode 收据 fixture → 白名单 → 索引 → 检索,
    /// 三个收据源全部钉在临时目录里(TOKENBUDDY_HOME + TEST_ENV_LOCK 隔离)。
    #[test]
    fn search_context_includes_artifact_corpus_same_as_http() {
        let _guard = crate::TEST_ENV_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let guard = temp_home("artifact-corpus");
        let dir = guard.dir.clone();
        // claude / opencode 收据源指向空位,zcode 用 fixture part 表。
        let ccfg = dir.join("claude-cfg");
        std::fs::create_dir_all(&ccfg).unwrap();
        std::env::set_var("CLAUDE_CONFIG_DIR", &ccfg);
        let xdg = dir.join("xdg-data");
        std::fs::create_dir_all(&xdg).unwrap();
        std::env::set_var("XDG_DATA_HOME", &xdg);
        let zcfg = dir.join("zcode-cfg/cli/db");
        std::fs::create_dir_all(&zcfg).unwrap();
        std::env::set_var("ZCODE_CONFIG_DIR", dir.join("zcode-cfg"));
        let conn = rusqlite::Connection::open(zcfg.join("db.sqlite")).unwrap();
        conn.execute(
            "CREATE TABLE part (session_id TEXT, time_created INTEGER, data TEXT)",
            [],
        )
        .unwrap();
        let report = dir.join("minutes.md");
        std::fs::write(&report, "MCP 口径锚词 mcpqqword 只在产物正文里").unwrap();
        let data = serde_json::json!({
            "type": "tool", "tool": "Write",
            "state": {"input": {"file_path": report.to_string_lossy()}}
        })
        .to_string();
        conn.execute(
            "INSERT INTO part (session_id, time_created, data) VALUES (?1, ?2, ?3)",
            rusqlite::params!["sess-mcp", crate::now_ts() * 1000, data],
        )
        .unwrap();

        let store = Store::open().expect("store");
        let call = |args: &str| {
            let msg = serde_json::from_str::<Value>(&format!(
                r#"{{"jsonrpc":"2.0","id":7,"method":"tools/call","params":{{"name":"search_context","arguments":{args}}}}}"#
            ))
            .unwrap();
            let reply = handle_message(&msg, &store).unwrap();
            assert!(reply["error"].is_null(), "no protocol error: {reply}");
            let r = &reply["result"];
            assert_eq!(r["isError"], false, "tool ok: {}", r["content"][0]["text"]);
            r["content"][0]["text"].as_str().unwrap().to_string()
        };

        // source=artifact:命中产物,带路径(source 过滤在 HTTP 侧也是这个值)。
        let text = call(r#"{"query":"mcpqqword","source":"artifact"}"#);
        let s: Value = serde_json::from_str(&text).unwrap();
        let results = s["results"].as_array().expect("results array");
        assert_eq!(results.len(), 1, "产物正文命中: {s}");
        assert_eq!(results[0]["source"], "artifact");
        let canon_report = report.canonicalize().unwrap().to_string_lossy().to_string();
        assert_eq!(results[0]["path"].as_str(), Some(canon_report.as_str()));

        // 不带 source:同一份语料同样命中(MCP 不另立口径)。
        let text = call(r#"{"query":"mcpqqword"}"#);
        let s: Value = serde_json::from_str(&text).unwrap();
        assert_eq!(s["results"].as_array().unwrap().len(), 1);

        // issue #120:session 过滤器(schema 宣传了)必须真的生效——此前
        // 任何值(含不存在的)都返回未过滤全量,REST 同参数却生效。
        let text = call(r#"{"query":"mcpqqword","session":"sess-mcp"}"#);
        let s: Value = serde_json::from_str(&text).unwrap();
        assert_eq!(
            s["results"].as_array().unwrap().len(),
            1,
            "真实 session 前缀照常命中"
        );
        let text = call(r#"{"query":"mcpqqword","session":"ZZZ_NO_SUCH"}"#);
        let s: Value = serde_json::from_str(&text).unwrap();
        assert_eq!(
            s["results"].as_array().unwrap().len(),
            0,
            "不存在的 session 必须过滤到空,而不是全量"
        );

        // 清理收据源环境变量,别污染同进程的其他测试。
        std::env::remove_var("CLAUDE_CONFIG_DIR");
        std::env::remove_var("XDG_DATA_HOME");
        std::env::remove_var("ZCODE_CONFIG_DIR");
        drop(guard);
    }
}

#[cfg(test)]
mod trunc_tests {
    use super::*;

    #[test]
    fn cap_search_reply_always_returns_valid_json_at_or_under_cap() {
        // issue #192:旧 String::truncate(64KiB) 在中文语料上撞非字符边界
        // panic → MCP server abort;截断点切进转义序列也是非法 JSON。
        let mut resp = crate::context::SearchResponse {
            query: String::new(),
            elapsed_ms: 0,
            candidates: 0,
            results: Vec::new(),
            terms: Vec::new(),
            session_headers: Vec::new(),
            trace: Default::default(),
            project_matched: Vec::new(),
        };
        let mut i = 0;
        loop {
            resp.results.push(crate::context::SearchHit {
                doc_id_str: format!("doc{i}"),
                source: "claude".into(),
                session_id: format!("sess-文档{i}"),
                snippet: "知识库巡检内容".repeat(200),
                score: 1.0,
                project: "proj".into(),
                role: "user",
                timestamp: crate::now_ts(),
                project_raw: "proj".into(),
                title: String::new(),
                truncated: false,
                path: String::new(),
                topup: false,
            });
            i += 1;
            let len = serde_json::to_string_pretty(&resp).unwrap().len();
            if len > 200 * 1024 {
                break;
            }
            if i > 5000 {
                break;
            }
        }
        // issue #211:trace.returned 必须跟弹条同步,否则同一响应自相矛盾。
        resp.trace.returned = resp.results.len();
        let out = cap_search_reply(&mut resp).unwrap();
        // issue #200:封顶判据必须量**交付物**——信封比裸响应多两键,
        // 交付体积曾越过 64KiB(65572 > 65536),现在必须严格 ≤ cap。
        assert!(
            out.len() <= 64 * 1024,
            "交付物(含信封)不得超过上限: {}",
            out.len()
        );
        let v: serde_json::Value = serde_json::from_str(&out).expect("封顶产物必须是合法 JSON");
        // 弹到放得下为止:正常形态是「条数变少但仍是合法 JSON」。
        assert!(v["results"]
            .as_array()
            .map_or(true, |a| a.len() < i as usize));
        // issue #211:returned == 交付条数,agent 按它推进 offset 不漏条。
        assert_eq!(
            v["trace"]["returned"],
            v["results"].as_array().unwrap().len(),
            "trace.returned 必须与 len(results) 一致"
        );

        // 单条就超上限(巨型 snippet):全部弹出后走空信封,必须带截断标志
        // ——这是「agent 至少知道发生了什么」的最后防线。
        let mut huge = crate::context::SearchResponse {
            query: String::new(),
            elapsed_ms: 0,
            candidates: 1,
            results: Vec::new(),
            terms: Vec::new(),
            session_headers: Vec::new(),
            trace: Default::default(),
            project_matched: Vec::new(),
        };
        huge.results.push(crate::context::SearchHit {
            doc_id_str: "doc0".into(),
            source: "claude".into(),
            session_id: "sess-文档".into(),
            role: "user",
            timestamp: crate::now_ts(),
            score: 1.0,
            snippet: "知识库巡检内容".repeat(120_000),
            project: "proj".into(),
            project_raw: "proj".into(),
            title: String::new(),
            truncated: false,
            path: String::new(),
            topup: false,
        });
        let out = cap_search_reply(&mut huge).unwrap();
        let v: serde_json::Value = serde_json::from_str(&out).expect("空信封必须是合法 JSON");
        assert_eq!(v["truncated"], 1, "单条超限必须走截断信封");

        // issue #195:信封保留全部键——trace/session_headers/project_matched
        // 曾整块消失(含只在 project_matched 出现的 session_digest 文档)。
        let doc1 = crate::context::SearchHit {
            doc_id_str: "doc1".into(),
            source: "claude".into(),
            session_id: "sess-文档".into(),
            role: "user",
            timestamp: crate::now_ts(),
            score: 1.0,
            snippet: "知识库巡检内容".repeat(120_000),
            project: "proj".into(),
            project_raw: "proj".into(),
            title: String::new(),
            truncated: false,
            path: String::new(),
            topup: false,
        };
        resp.results.push(doc1);
        let out = cap_search_reply(&mut resp).unwrap();
        let v: serde_json::Value = serde_json::from_str(&out).expect("截断产物必须是合法 JSON");
        for key in [
            "trace",
            "session_headers",
            "project_matched",
            "terms",
            "candidates",
        ] {
            assert!(v.get(key).is_some(), "截断信封必须保留键 {key}:#195");
        }
        // issue #200:信封形态的交付物同样必须 ≤ cap
        assert!(out.len() <= 64 * 1024, "信封交付越限: {}", out.len());
    }
}
