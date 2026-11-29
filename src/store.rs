use crate::{
    amp, claude, cline, dsh, hermes, kimi, mimo, minimax, mirasim, opencode, pi, qoder, workbuddy,
    zcode, TokenRecord,
};
use anyhow::Result;
use arrow::array::{
    Array, BooleanArray, BooleanBuilder, Float64Array, Float64Builder, Int64Array, Int64Builder,
    RecordBatch, StringArray, StringBuilder,
};
use arrow::compute::concat_batches;
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::arrow::ArrowWriter;
use parquet::arrow::ProjectionMask;
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;

/// How many pre-rebuild snapshots `sync_full` retains.
const SNAPSHOT_KEEP: usize = 5;

/// One collector's failure during a sync round. Sync is fault-tolerant per
/// source: a locked or corrupt tool database costs the user that source's
/// rows, not every other source's, and says so here instead of failing the
/// whole run.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SourceError {
    pub source: String,
    pub message: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SyncResult {
    pub claude_imported: u32,
    pub claude_skipped: u32,
    pub claude_files: u32,
    pub opencode_imported: u32,
    pub opencode_skipped: u32,
    pub mimo_imported: u32,
    pub mimo_skipped: u32,
    pub zcode_imported: u32,
    pub zcode_skipped: u32,
    pub pi_imported: u32,
    pub pi_skipped: u32,
    pub qoder_imported: u32,
    pub qoder_skipped: u32,
    pub workbuddy_imported: u32,
    pub workbuddy_skipped: u32,
    pub minimax_imported: u32,
    pub minimax_skipped: u32,
    pub hermes_imported: u32,
    pub hermes_skipped: u32,
    pub codex_imported: u32,
    pub codex_skipped: u32,
    pub gemini_imported: u32,
    pub gemini_skipped: u32,
    pub qwen_imported: u32,
    pub qwen_skipped: u32,
    pub cline_imported: u32,
    pub cline_skipped: u32,
    pub kimi_imported: u32,
    pub kimi_skipped: u32,
    pub amp_imported: u32,
    pub amp_skipped: u32,
    /// R108:本机网关 meter 落盘的行(usage.jsonl);feature 关闭时恒 0。
    pub gateway_imported: u32,
    pub gateway_skipped: u32,
    /// Mirasim(#18):本地 ndjson 计账;feature 关闭时恒 0。
    pub mirasim_imported: u32,
    pub mirasim_skipped: u32,
    /// DeepSeek Harness(#62):zstd JSONL 会话日志。
    pub dsh_imported: u32,
    pub dsh_skipped: u32,
    /// Sources that failed this round; empty on a clean run.
    pub errors: Vec<SourceError>,
    /// Rows the store held before a full rebuild. A rebuild re-derives from
    /// whatever logs still exist, so this is the number history can shrink
    /// by — reported so the UI never claims a rebuild "added" rows while the
    /// total quietly fell.
    pub previous_total: Option<u64>,
    /// Rows the store holds now.
    pub total_after: u64,
    /// Wall-clock cost of the round, milliseconds.
    pub duration_ms: u64,
    /// `incremental` or `full`, as the caller asked for it.
    pub mode: String,
    /// Sources the user switched off — echoed so the dashboard's sync
    /// toast and doctor can say "0 rows, 3 collectors off" instead of a
    /// bare zero that reads like a bug (R102).
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub disabled_sources: Vec<String>,
}

/// What one collector can see on this machine, for the dashboard's health
/// panel: present or not, and where it looked.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SourceHealth {
    pub id: String,
    pub label: String,
    pub present: bool,
    pub path: Option<String>,
}

/// Wall-clock facts about the last completed sync, persisted next to the
/// parquet so "上次同步 3 分钟前" survives a restart instead of being
/// reconstructed from nothing on the dashboard.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct SyncState {
    #[serde(default)]
    pub last_sync_at: Option<i64>,
    #[serde(default)]
    pub last_sync_mode: Option<String>,
    #[serde(default)]
    pub last_sync_imported: Option<u32>,
    #[serde(default)]
    pub last_sync_duration_ms: Option<u64>,
    #[serde(default)]
    pub last_sync_errors: Vec<SourceError>,
    /// issue #174:open 时迁移曾给 request_count 回填 1——这些行的请求数
    /// 就是行数,直到 sync_full 从采集源重推导为止。持久化使降级信号在
    /// 进程重启后仍可见(内存标志会丢)。
    #[serde(default)]
    pub ledger_request_count_backfilled: bool,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Summary {
    pub total_requests: u64,
    pub total_input_tokens: u64,
    pub total_output_tokens: u64,
    pub total_cache_read_tokens: u64,
    pub total_cache_creation_tokens: u64,
    /// issue #19:窗口内「没有拆分」的 token 总量(妙手 CatPaw)。
    pub total_unsplit_tokens: u64,
    pub total_tokens: u64,
    /// Raw host-reported credits for the window. This is the exact consumption
    /// figure for sources whose token counts are masked (Qoder).
    pub total_credits: f64,
    /// Mean context-window fill over reporting requests in the whole window.
    pub avg_context_ratio: Option<f64>,
    /// R64 — 子代理(Claude isSidechain)拆分:tokens 与请求数。其余来源
    /// 恒为 0(未上报≠0)。总量不变,只是归属。
    pub subagent_tokens: u64,
    pub subagent_requests: u64,
    /// issue #110:与 Fleet 侧同名同义(#98)的对称标志——本机账本缺
    /// `request_count` 列(open 时被迁移补 1,或运行中被旧实例覆写),这里的
    /// `total_requests` 实为**行数**,不是加权请求数。true 即「请求数不可信,
    /// 面板/客户端必须把它显示出来而不是当数字用」。
    #[serde(default)]
    pub requests_are_row_counts: bool,
    pub by_source: Vec<SourceRow>,
    pub by_model: Vec<ModelRow>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SourceRow {
    pub source: String,
    pub requests: u64,
    pub input_tokens: u64,
    pub output_tokens: u64,
    pub cache_read_tokens: u64,
    pub cache_creation_tokens: u64,
    /// issue #19:没有拆分的 token 总量(妙手 CatPaw 只给按天总数)。
    /// 原始事实:计入总量,但绝不计入 input/output/cache——按输入排序的
    /// 榜不该被一个「没有输入/输出之分」的来源污染。
    pub unsplit_tokens: u64,
    /// Credits billed by the tool itself in the window.
    pub credits: f64,
    /// Mean context-window fill over the requests that reported one
    /// (Qoder-only today); `None` when no request in the window did.
    pub avg_context_ratio: Option<f64>,
}

/// issue #97:「五列变体」的总数访问器。凡是把 SourceRow 还原成 token 总数
/// 的代码必须走这里——手工四项相加的旁路曾让妙手(CatPaw,只有 unsplit 有值)
/// 在按来源维度上整体隐身为 0。
pub fn source_row_total(r: &SourceRow) -> u64 {
    r.input_tokens
        + r.output_tokens
        + r.cache_read_tokens
        + r.cache_creation_tokens
        + r.unsplit_tokens
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ModelRow {
    pub source: String,
    pub model: String,
    pub requests: u64,
    pub input_tokens: u64,
    pub output_tokens: u64,
    pub cache_read_tokens: u64,
    pub cache_creation_tokens: u64,
    /// issue #19:没有拆分的 token 总量(见 SourceRow::unsplit_tokens)。
    pub unsplit_tokens: u64,
    pub total_tokens: u64,
    /// Credits billed by the tool itself for this (source, model) pair.
    pub credits: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TimelineBucket {
    pub label: String,
    pub requests: u64,
    pub input_tokens: u64,
    pub output_tokens: u64,
    pub cache_read_tokens: u64,
    pub cache_creation_tokens: u64,
    pub total_tokens: u64,
    pub claude_tokens: u64,
    pub codex_tokens: u64,
    pub gemini_tokens: u64,
    pub qwen_tokens: u64,
    pub opencode_tokens: u64,
    pub mimo_tokens: u64,
    pub zcode_tokens: u64,
    pub pi_tokens: u64,
    pub qoder_tokens: u64,
    pub workbuddy_tokens: u64,
    pub minimax_tokens: u64,
    pub hermes_tokens: u64,
    pub cline_tokens: u64,
    pub roocode_tokens: u64,
    pub kilo_tokens: u64,
    pub kimi_tokens: u64,
    pub amp_tokens: u64,
    pub gateway_tokens: u64,
    /// issue #214:三个后进来源曾只进 /api/sources 白名单、不进 timeline
    /// 名册——token 计入 total 却无归属列(Σper-source≠total)。
    pub mirasim_tokens: u64,
    pub dsh_tokens: u64,
    pub catpaw_tokens: u64,
}

/// Per-model comparison row used by the `/api/models` report.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ModelStat {
    pub model: String,
    /// Normalized family label (e.g. `sonnet`, `glm`, `qwen`) for grouping.
    pub family: String,
    /// Sources (claude/opencode/...) that issued requests to this model.
    pub sources: Vec<String>,
    pub requests: u64,
    pub input_tokens: u64,
    pub output_tokens: u64,
    pub cache_read_tokens: u64,
    pub cache_creation_tokens: u64,
    pub total_tokens: u64,
    /// Credits billed by the tool itself for this model.
    pub credits: f64,
    pub avg_tokens_per_req: f64,
    pub avg_duration_ms: Option<f64>,
    pub p95_duration_ms: Option<f64>,
    pub avg_ttft_ms: Option<f64>,
    pub p95_ttft_ms: Option<f64>,
    /// Aggregate throughput: total output tokens / total duration seconds.
    pub tokens_per_sec: Option<f64>,
    pub cache_hit_rate: Option<f64>,
    /// Hosts (Fleet aggregation only) that issued requests to this model;
    /// empty for the single-machine endpoint, and skipped in that case so
    /// the local JSON shape stays byte-identical to before Fleet.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub hosts: Vec<String>,
}

/// Response shape for `/api/models`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ModelComparison {
    /// Sorted by total_tokens descending.
    pub models: Vec<ModelStat>,
    /// issue #184:requests 是否实为行数(#98/#110/#157 同族)——
    /// avg_tokens_per_req 除以同一不可信分母,消费方必须看得见。
    /// fleet 侧取各主机标志的并;本机侧取 store 活检查。
    #[serde(default)]
    pub requests_are_row_counts: bool,
}

// --- Fleet (multi-machine aggregation over pulled host parquets) ---

/// Response shape for `/api/fleet/summary`: fleet-wide totals, one row per
/// host, and the host × source matrix behind the fleet heatmap.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FleetSummary {
    pub totals: FleetTotals,
    /// Sorted by host id; only hosts whose parquet is pulled locally appear.
    pub by_host: Vec<FleetHostRow>,
    /// One cell per (host, source) with any activity in the window.
    pub host_source: Vec<FleetHostSourceCell>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FleetTotals {
    /// Hosts contributing to this window (after the host filter).
    pub hosts: usize,
    pub requests: u64,
    pub input_tokens: u64,
    pub output_tokens: u64,
    pub cache_read_tokens: u64,
    pub cache_creation_tokens: u64,
    pub total_tokens: u64,
    pub credits: f64,
    /// cache_read / (input + cache_read) across the fleet, same convention
    /// as the dashboard's local cache-hit figure.
    pub cache_hit_rate: Option<f64>,
    pub avg_context_ratio: Option<f64>,
    /// issue #98:这些主机的文件缺 `request_count` 列,其 requests 实为行数
    /// (聚合行一行多次调用),真实权重在那台主机本地,此处不可恢复——非空即
    /// 「fleet requests 不可信」,消费方该把它显示出来而不是当数字用。
    #[serde(default)]
    pub hosts_with_row_count_requests: Vec<String>,
    /// issue #197:任一主机 requests 实为行数 → fleet 合计 requests 不可信,
    /// 与 by_host[]/summary 的同名标志同一条纪律,渲染层按它打 ⚠。
    #[serde(default)]
    pub requests_are_row_counts: bool,
    /// issue #105:同一 session_id 出现在 >1 台主机的个数。共享账本互相
    /// 抬轿(fleet 各拉各的汇总)会重复计账,这个数就是重复计账的暴露面。
    #[serde(default)]
    pub cross_host_shared_sessions: usize,
    /// issue #109:跨主机共享会话里,**各主机 token 额完全一致**的部分的
    /// 可扣除量(每多一台主机多记一份,合计 (n-1)×该份)。窗口/过滤无关
    /// (整文件口径);各主机数值不一致的会话不在此列——那可能不是同一
    /// 份账,扣多少需要人判断,面板拿这个数做「总 CVE 之外的提示」。
    #[serde(default)]
    pub cross_host_duplicate_tokens: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FleetHostRow {
    pub host: String,
    pub requests: u64,
    pub input_tokens: u64,
    pub output_tokens: u64,
    pub cache_read_tokens: u64,
    pub cache_creation_tokens: u64,
    pub total_tokens: u64,
    pub credits: f64,
    pub avg_context_ratio: Option<f64>,
    /// Sources seen on this host in the window (for quick scanning).
    pub sources: Vec<String>,
    /// issue #98:该主机文件缺 `request_count` 列,requests 实为行数。
    #[serde(default)]
    pub requests_are_row_counts: bool,
    /// issue #105:该主机账本里最新一行的 timestamp(整文件,不随窗口收
    /// 窄)——区分「活着但窗口外」与「数据源断了」。
    #[serde(default)]
    pub last_data_ts: Option<i64>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FleetHostSourceCell {
    pub host: String,
    pub source: String,
    pub requests: u64,
    pub total_tokens: u64,
    pub credits: f64,
    /// issue #222:该主机 requests 实为行数的降级标志——host_source[] 曾是
    /// 21 行 ABSENT,跨主机把「行数」与「加权数」混在同一列相加,消费方
    /// 只能回读兄弟表解读(#188 正文点名过本类型)。
    #[serde(default)]
    pub requests_are_row_counts: bool,
}

/// Response shape for `/api/fleet/metrics`: the local latency/cache panel
/// re-keyed by host instead of source.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FleetMetrics {
    pub by_host: Vec<FleetHostMetrics>,
    /// Same totals shape as the single-machine `/api/metrics`.
    pub totals: TotalsMetrics,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FleetHostMetrics {
    pub host: String,
    pub requests: u64,
    /// issue #157:该主机 requests 是否实为行数(缺 request_count 列)——
    /// avg_*_per_req 的分母继承同一不可信值,消费方必须看得见。
    #[serde(default)]
    pub requests_are_row_counts: bool,
    pub avg_duration_ms: Option<f64>,
    pub avg_ttft_ms: Option<f64>,
    pub cache_hit_rate: Option<f64>,
    pub output_input_ratio: Option<f64>,
    pub avg_input_per_req: f64,
    pub avg_output_per_req: f64,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct Metrics {
    /// Per-source aggregate metrics. The `*_cache_hit_rate` fields are
    /// fractions in [0.0, 1.0]; missing (None) when the source has no cache
    /// or no requests in the filter window.
    pub by_source: Vec<SourceMetrics>,
    /// Aggregate over all sources in the filter window.
    pub totals: TotalsMetrics,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SourceMetrics {
    pub source: String,
    pub requests: u64,
    /// issue #165:requests 是否实为行数(#157 同族)——本机单文件全源同值。
    #[serde(default)]
    pub requests_are_row_counts: bool,
    pub avg_duration_ms: Option<f64>,
    pub avg_ttft_ms: Option<f64>,
    pub cache_hit_rate: Option<f64>,
    /// output_tokens / input_tokens; None when input_tokens == 0.
    pub output_input_ratio: Option<f64>,
    pub avg_input_per_req: f64,
    pub avg_output_per_req: f64,
    pub avg_cache_read_per_req: f64,
    /// Mean context-window fill over reporting requests (Qoder-only today);
    /// `None` when no request reported one.
    pub avg_context_ratio: Option<f64>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct TotalsMetrics {
    pub requests: u64,
    /// issue #157:requests 是否实为行数(#98/#110 降级信号,#98 只接了
    /// summary 族)。非 true 时缺省 false,旧消费方不受影响。
    #[serde(default)]
    pub requests_are_row_counts: bool,
    pub avg_duration_ms: Option<f64>,
    pub avg_ttft_ms: Option<f64>,
    pub cache_hit_rate: Option<f64>,
    pub output_input_ratio: Option<f64>,
    pub avg_input_per_req: f64,
    pub avg_output_per_req: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Heatmap {
    /// Each cell is `(row_label, col_label, value)`. Row / col labels are
    /// either `model` (model name) or `source` depending on `mode`.
    pub rows: Vec<String>,
    pub cols: Vec<String>,
    /// value[i][j] is the metric for row i × col j. None means "no data".
    pub values: Vec<Vec<Option<f64>>>,
    pub metric: String, // "total_tokens" | "requests" | "avg_duration_ms"
    pub mode: String,   // "model_x_source" | "model_x_day"
    pub max_value: f64,
    pub day_labels: Vec<String>, // populated only for model_x_day
}

// --- Insights (deep analysis) ---

/// One China-local hour-of-day slot of the work-rhythm histogram.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HourBucket {
    /// 0..=23, China-local hour.
    pub hour: u32,
    pub tokens: u64,
    pub requests: u64,
}

/// Daily cache efficiency point: input-side hit rate plus the raw token
/// volume the cache absorbed that day.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CacheDay {
    /// `%Y-%m-%d`, China-local.
    pub label: String,
    pub cache_hit_rate: Option<f64>,
    pub cache_read_tokens: u64,
    pub input_tokens: u64,
}

/// One session aggregated across its requests. Sessions come from whatever
/// `session_id` the source log carried; rows without one still count toward
/// every other panel.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct SessionRow {
    pub source: String,
    pub session_id: String,
    pub requests: u64,
    pub input_tokens: u64,
    pub output_tokens: u64,
    pub cache_read_tokens: u64,
    pub cache_creation_tokens: u64,
    pub total_tokens: u64,
    pub credits: f64,
    pub avg_context_ratio: Option<f64>,
    /// First request epoch seconds; 0 when unknown.
    pub first_ts: i64,
    /// Last request epoch seconds; 0 when unknown.
    pub last_ts: i64,
    /// User prompts submitted in the session, from the source's runtime log
    /// (Qoder). `None` when the source logs no such events.
    pub user_prompts: Option<u64>,
    /// R55 — work-shape archetype derived from the session's own facts
    /// (span + request count). One of 单发/快问/标准/深度/马拉松.
    #[serde(default)]
    pub archetype: String,
    /// Completed turns, from the runtime log. `None` when unavailable.
    pub turns: Option<u64>,
    /// Tool invocations requested, from the runtime log. `None` when
    /// unavailable.
    pub tool_calls: Option<u64>,
    /// True when the session has runtime-log activity but no billable record
    /// at all — a Qoder BYOK session, where Qoder reports no usage. Token and
    /// credit columns are genuinely absent, not merely zero.
    pub from_runtime: bool,
    /// Output tokens per second of generation time: `output_tokens /
    /// (duration_ms − ttft_ms)`, summed over the session.
    ///
    /// The same arithmetic the MiniMax Code TUI shows as `⚡ N tok/s`
    /// (`packages/tui/…/turn-output-rate.ts`): output tokens over the decode
    /// window, with the prefill wait excluded. Wall-clock span is *not* the
    /// denominator — it is mostly the user thinking, so a long session would
    /// read as a slow one.
    ///
    /// `None` when no request in the session reported a span, or when the
    /// summed decode window is too short to divide by. Absent is not zero: a
    /// source that logs no timing (mcode's conversation log, mimo, claude)
    /// must not be ranked as though it were infinitely slow.
    #[serde(default)]
    pub output_tok_per_s: Option<f64>,
    /// Requests that contributed to `output_tok_per_s`. Lets a panel show how
    /// much of the session the figure actually covers.
    #[serde(default)]
    pub speed_requests: u64,
}

/// Daily mean of the source-reported context-window fill (Qoder today).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ContextFillDay {
    /// `%Y-%m-%d`, China-local.
    pub label: String,
    pub avg_ratio: Option<f64>,
    /// Requests that reported a ratio that day.
    pub requests: u64,
}

/// Response shape for `/api/insights` — the deep-analysis panels in one pass.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Insights {
    /// issue #188:requests 分母的降级信号(#98/#110 族)——会话榜的
    /// requests 与 rhythm 曲线继承同一不可信分母。
    #[serde(default)]
    pub requests_are_row_counts: bool,
    /// R55 — work-shape distribution over the window's sessions,
    /// count-descending. Single-source-of-truth for the dashboard strip.
    #[serde(default)]
    pub archetypes: Vec<(String, u64)>,
    /// Always 24 entries, ordered by hour.
    pub rhythm: Vec<HourBucket>,
    /// Ordered by day ascending; days with no data are absent.
    pub cache_trend: Vec<CacheDay>,
    /// Raw sum of cache_read tokens in the window — the input the cache
    /// absorbed. A fact, not an extrapolation.
    pub cache_served_tokens: u64,
    /// Top sessions by total_tokens descending, at most `limit` entries.
    pub sessions: Vec<SessionRow>,
    /// Ordered by day ascending; only days with at least one reporting
    /// request appear.
    pub context_fill_trend: Vec<ContextFillDay>,
    /// Mean ratio over every reporting request in the window; `None` when the
    /// window has none (every source but Qoder today).
    pub context_fill_avg: Option<f64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TimelineMode {
    Hourly,
    Daily,
    Weekly,
    Monthly,
}

// --- Parquet helpers (arrow 58) ---

fn parquet_schema() -> SchemaRef {
    SchemaRef::from(Schema::new(vec![
        Field::new("source", DataType::Utf8, false),
        Field::new("model", DataType::Utf8, false),
        Field::new("input_tokens", DataType::Int64, false),
        Field::new("output_tokens", DataType::Int64, false),
        Field::new("cache_read_tokens", DataType::Int64, false),
        Field::new("cache_creation_tokens", DataType::Int64, false),
        // issue #19:token totals a source reports *without* a breakdown
        // (CatPaw hands out a per-day total only). Non-null with 0 = "this
        // source provides a normal breakdown"; old files align to 0 for
        // free, so no read side ever sees a null.
        Field::new("unsplit_tokens", DataType::Int64, false),
        Field::new("credits", DataType::Float64, false),
        // Fraction of the context window one request consumed, as reported by
        // the source (Qoder). 0.0 = source does not report it.
        Field::new("context_ratio", DataType::Float64, false),
        Field::new("timestamp", DataType::Int64, false),
        Field::new("session_id", DataType::Utf8, true),
        // R14: project attribution from the source log (cwd / workspace
        // directory / project slug). Null for rows collected before the
        // column existed and for sources that do not say.
        Field::new("project", DataType::Utf8, true),
        // R64: subagent/sidechain provenance (Claude isSidechain). Non-null
        // with `false` as the default so old files align for free and every
        // read is a plain bool. Dedupe keys are untouched — this column
        // changes no totals, only attribution.
        Field::new("sidechain", DataType::Boolean, false),
        Field::new("message_id", DataType::Utf8, false),
        Field::new("duration_ms", DataType::Int64, true),
        Field::new("ttft_ms", DataType::Int64, true),
        // Issue #42: upstream calls aggregated into this row (hermes
        // `api_call_count`; 1 for every per-call source). Analytics count
        // calls, not ledger rows.
        Field::new("request_count", DataType::Int64, false),
    ]))
}

pub fn records_to_batch(records: &[(String, TokenRecord)]) -> RecordBatch {
    let s = parquet_schema();
    let n = records.len();
    let mut source_b = StringBuilder::with_capacity(n, n * 10);
    let mut model_b = StringBuilder::with_capacity(n, n * 40);
    let mut input_b = Int64Builder::with_capacity(n);
    let mut output_b = Int64Builder::with_capacity(n);
    let mut cache_read_b = Int64Builder::with_capacity(n);
    let mut cache_write_b = Int64Builder::with_capacity(n);
    let mut unsplit_b = Int64Builder::with_capacity(n);
    let mut credits_b = Float64Builder::with_capacity(n);
    let mut ratio_b = Float64Builder::with_capacity(n);
    let mut ts_b = Int64Builder::with_capacity(n);
    let mut sid_b = StringBuilder::with_capacity(n, n * 40);
    let mut proj_b = StringBuilder::with_capacity(n, n * 60);
    let mut sc_b = BooleanBuilder::with_capacity(n);
    let mut mid_b = StringBuilder::with_capacity(n, n * 50);
    let mut dur_b = Int64Builder::with_capacity(n);
    let mut ttft_b = Int64Builder::with_capacity(n);
    let mut reqc_b = Int64Builder::with_capacity(n);

    for (mid, r) in records {
        source_b.append_value(r.source.as_str());
        model_b.append_value(&r.model);
        input_b.append_value(r.input_tokens as i64);
        output_b.append_value(r.output_tokens as i64);
        cache_read_b.append_value(r.cache_read_tokens as i64);
        cache_write_b.append_value(r.cache_creation_tokens as i64);
        unsplit_b.append_value(r.unsplit_tokens as i64);
        credits_b.append_value(r.credits);
        ratio_b.append_value(r.context_ratio);
        ts_b.append_value(r.timestamp);
        match &r.session_id {
            Some(s) => sid_b.append_value(s),
            None => sid_b.append_null(),
        }
        if r.project.is_empty() {
            proj_b.append_null();
        } else {
            proj_b.append_value(&r.project);
        }
        sc_b.append_value(r.sidechain);
        mid_b.append_value(mid);
        match r.duration_ms {
            Some(d) => dur_b.append_value(d as i64),
            None => dur_b.append_null(),
        }
        match r.ttft_ms {
            Some(d) => ttft_b.append_value(d as i64),
            None => ttft_b.append_null(),
        }
        reqc_b.append_value(r.request_count.max(1) as i64);
    }

    RecordBatch::try_new(
        s,
        vec![
            Arc::new(source_b.finish()) as Arc<dyn Array>,
            Arc::new(model_b.finish()),
            Arc::new(input_b.finish()),
            Arc::new(output_b.finish()),
            Arc::new(cache_read_b.finish()),
            Arc::new(cache_write_b.finish()),
            Arc::new(unsplit_b.finish()),
            Arc::new(credits_b.finish()),
            Arc::new(ratio_b.finish()),
            Arc::new(ts_b.finish()),
            Arc::new(sid_b.finish()),
            Arc::new(proj_b.finish()),
            Arc::new(sc_b.finish()),
            Arc::new(mid_b.finish()),
            Arc::new(dur_b.finish()),
            Arc::new(ttft_b.finish()),
            Arc::new(reqc_b.finish()),
        ],
    )
    .expect("record batch construction")
}

/// Append rows to the ledger outside the sync round (issue #19 的云端源：
/// 显式拉取后只落差量行)。语义与 sync 的合并一致——读现有批次 → 对齐到
/// 当前 schema（旧文件缺列自动补 0）→ 拼上新批次 → 原子落盘。
/// 返回写入行数。
pub fn append_records(path: &Path, records: &[(String, TokenRecord)]) -> Result<u32> {
    if records.is_empty() {
        return Ok(0);
    }
    let s = parquet_schema();
    let new_batch = records_to_batch(records);
    let merged = if path.exists() {
        let file = std::fs::File::open(path)?;
        let reader = ParquetRecordBatchReaderBuilder::try_new(file)?.build()?;
        let mut batches: Vec<RecordBatch> = reader
            .into_iter()
            .map(|b| align_batch(&b?, &s))
            .collect::<Result<_>>()?;
        batches.retain(|b| b.num_rows() > 0);
        if batches.is_empty() {
            new_batch
        } else {
            let mut all = batches;
            all.push(new_batch);
            concat_batches(&s, &all)?
        }
    } else {
        new_batch
    };
    write_parquet(path, &merged)?;
    Ok(records.len() as u32)
}

/// 账本里某个来源按 session_id 聚合的 unsplit 合计与行数（issue #19 的
/// 差量基线）。session_id 形如 `<account>_<date>`；老文件没有
/// `unsplit_tokens` 列时按 0 读，不报错。
pub fn unsplit_by_session(path: &Path, source: &str) -> Result<HashMap<String, (u64, u64)>> {
    let mut out: HashMap<String, (u64, u64)> = HashMap::new();
    if !path.exists() {
        return Ok(out);
    }
    let file = std::fs::File::open(path)?;
    let reader = ParquetRecordBatchReaderBuilder::try_new(file)?.build()?;
    for batch in reader {
        let b = batch?;
        let n = b.num_rows();
        for i in 0..n {
            if col_str(&b, "source", i) != source {
                continue;
            }
            let sid = col_str(&b, "session_id", i);
            if sid.is_empty() {
                continue;
            }
            let u = col_i64(&b, "unsplit_tokens", i) as u64;
            let e = out.entry(sid.to_string()).or_insert((0, 0));
            e.0 += u;
            e.1 += 1;
        }
    }
    Ok(out)
}

fn read_existing_ids(path: &Path) -> Result<HashSet<String>> {
    if !path.exists() {
        return Ok(HashSet::new());
    }
    let file = std::fs::File::open(path)?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(file)?;

    // Project only the message_id column to avoid reading the entire parquet file
    let schema = builder.schema().clone();
    let msg_id_idx = schema
        .index_of("message_id")
        .map_err(|e| anyhow::anyhow!("No message_id column: {e}"))?;
    let parquet_schema = builder.parquet_schema().clone();
    let mask = ProjectionMask::roots(&parquet_schema, [msg_id_idx]);

    let reader = builder.with_projection(mask).build()?;
    let mut ids = HashSet::new();
    for batch in reader {
        let batch = batch?;
        let col = batch.column(0);
        let arr = col.as_any().downcast_ref::<StringArray>().unwrap();
        for i in 0..arr.len() {
            ids.insert(arr.value(i).to_string());
        }
    }
    Ok(ids)
}

pub fn write_parquet(path: &Path, batch: &RecordBatch) -> Result<()> {
    let tmp = path.with_extension("parquet.tmp");
    let file = std::fs::File::create(&tmp)?;
    let mut writer = ArrowWriter::try_new(file, batch.schema(), None)?;
    writer.write(batch)?;
    writer.close()?;
    std::fs::rename(tmp, path)?;
    Ok(())
}

/// Run one collector, degrading to "no rows plus a reported error" instead of
/// aborting the round. Without this, one locked tool database voided the
/// import of every other source — the failure mode that makes a local
/// analytics tool look broken for reasons the dashboard cannot explain.
fn collect_or_report<F>(collect: F, name: &str, errors: &mut Vec<SourceError>) -> Vec<TokenRecord>
where
    F: FnOnce() -> Result<Vec<TokenRecord>>,
{
    match collect() {
        Ok(records) => records,
        Err(e) => {
            // `{e:#}` walks the whole anyhow context chain: a bare "database
            // is locked" does not say which database, and the panel this
            // lands in is the user's only clue.
            let message = format!("{e:#}");
            eprintln!("[TokenBuddy] {name} collection failed: {message}");
            errors.push(SourceError {
                source: name.to_string(),
                message,
            });
            Vec::new()
        }
    }
}

/// Rows this round added, summed across every source. Named once so the CLI,
/// the dashboard status line and the persisted state can never quote three
/// different numbers for the same run.
pub fn imported_total(result: &SyncResult) -> u32 {
    result.claude_imported
        + result.opencode_imported
        + result.mimo_imported
        + result.zcode_imported
        + result.pi_imported
        + result.qoder_imported
        + result.workbuddy_imported
        + result.minimax_imported
        + result.hermes_imported
        + result.codex_imported
        + result.gemini_imported
        + result.qwen_imported
        + result.cline_imported
        + result.kimi_imported
        + result.amp_imported
        + result.gateway_imported
        + result.mirasim_imported
        + result.dsh_imported
}

/// Row count straight from the parquet footer, without reading any column
/// data. 0 when the file does not exist yet.
/// True when the parquet file at `path` opens far enough to read its footer.
fn parquet_opens(path: &Path) -> bool {
    std::fs::File::open(path)
        .ok()
        .and_then(|file| ParquetRecordBatchReaderBuilder::try_new(file).ok())
        .is_some()
}

/// Newest `data.<stamp>.snap.parquet` in `dir` that actually opens. The
/// timestamped names sort lexicographically == chronologically, so the last
/// readable one is the freshest usable backup.
fn newest_readable_snapshot(dir: &Path) -> Option<PathBuf> {
    let mut snaps: Vec<PathBuf> = std::fs::read_dir(dir)
        .ok()?
        .filter_map(|e| e.ok().map(|e| e.path()))
        .filter(|p| {
            let n = p.file_name().and_then(|s| s.to_str()).unwrap_or("");
            n.starts_with("data.") && n.ends_with(".snap.parquet")
        })
        .collect();
    snaps.sort();
    snaps.into_iter().rev().find(|p| parquet_opens(p))
}

/// R5: if `path` exists but does not open as parquet, restore the newest
/// readable snapshot over it; with no usable snapshot, move the corrupt file
/// aside (kept for forensics) so the store starts fresh instead of failing
/// on every launch. Missing and healthy files pass untouched.
fn repair_corrupt_parquet(path: &Path) {
    if !path.exists() || parquet_opens(path) {
        return;
    }
    eprintln!(
        "[TokenBuddy] {} 无法读取(损坏或截断),尝试从快照恢复",
        path.display()
    );
    let dir = path.parent().unwrap_or_else(|| Path::new("."));
    if let Some(snap) = newest_readable_snapshot(dir) {
        let tmp = path.with_extension("parquet.recover");
        if std::fs::copy(&snap, &tmp).is_ok() && std::fs::rename(&tmp, path).is_ok() {
            eprintln!(
                "[TokenBuddy] 已从 {} 恢复 {} 行",
                snap.display(),
                parquet_row_count(path)
            );
            return;
        }
    }
    let aside = path.with_file_name(format!("data.corrupt-{}.parquet", crate::now_ts()));
    match std::fs::rename(path, &aside) {
        Ok(()) => eprintln!(
            "[TokenBuddy] 没有可读快照——损坏文件已移至 {};以空账本启动,来源日志仍在,可重新采集",
            aside.display()
        ),
        Err(e) => eprintln!("[TokenBuddy] 损坏文件无法移开({e}),将以损坏状态继续尝试"),
    }
}

fn parquet_row_count(path: &Path) -> u64 {
    if !path.exists() {
        return 0;
    }
    std::fs::File::open(path)
        .ok()
        .and_then(|file| ParquetRecordBatchReaderBuilder::try_new(file).ok())
        .map(|builder| builder.metadata().file_metadata().num_rows().max(0) as u64)
        .unwrap_or(0)
}

/// #74 自检/自愈：request_count=0 的行只会被读取侧 `.max(1)` 悄悄按 1 读。
/// 采集器(hermes 写 `max(1)`,其余写 1)和迁移(#74 起缺列填 1)都不该
/// 再产出 0 —— 看到 0 就是账本带着损伤残留。非 hermes 行的语义就是
/// 「每行 = 1 次请求」，就地修成 1；hermes 行的真实权重只在 state.db，
/// 交给替换语义回填，修不掉的报进 last_sync_errors。聚合展示可以靠
/// max(1) 兜底，静默不行。
fn repair_zero_request_counts(path: &Path, errors: &mut Vec<SourceError>) -> Result<()> {
    if !path.exists() {
        return Ok(());
    }
    let file = std::fs::File::open(path)?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(file)?;
    let schema = builder.schema().clone();
    let (src_idx, req_idx) = match (schema.index_of("source"), schema.index_of("request_count")) {
        (Ok(s), Ok(r)) => (s, r),
        // 比 #74 更老的 schema:交给 migrate_parquet_schema 对齐。
        _ => return Ok(()),
    };
    let mask = ProjectionMask::roots(builder.parquet_schema(), [src_idx, req_idx]);
    let mut other_zeros = 0usize;
    let mut hermes_zeros = 0usize;
    for batch in builder.with_projection(mask).build()? {
        let batch = batch?;
        let src = batch
            .column_by_name("source")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("source is utf8");
        let req = batch
            .column_by_name("request_count")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("request_count is int64");
        for i in 0..batch.num_rows() {
            if req.value(i) == 0 {
                if src.value(i) == "hermes" {
                    hermes_zeros += 1;
                } else {
                    other_zeros += 1;
                }
            }
        }
    }

    if other_zeros > 0 {
        let batches = rust_read_parquet(path)?;
        let mut changed = false;
        let mut fixed: Vec<RecordBatch> = Vec::with_capacity(batches.len());
        for batch in batches {
            let schema = batch.schema();
            let src: StringArray = batch
                .column_by_name("source")
                .unwrap()
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("source is utf8")
                .clone();
            let req = batch
                .column_by_name("request_count")
                .unwrap()
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("request_count is int64")
                .clone();
            let mut b = Int64Builder::with_capacity(batch.num_rows());
            for i in 0..batch.num_rows() {
                let v = req.value(i);
                if v == 0 && src.value(i) != "hermes" {
                    b.append_value(1);
                    changed = true;
                } else {
                    b.append_value(v);
                }
            }
            let reqc: Arc<dyn Array> = Arc::new(b.finish());
            let columns: Vec<Arc<dyn Array>> = schema
                .fields()
                .iter()
                .map(|f| {
                    if f.name() == "request_count" {
                        reqc.clone()
                    } else {
                        batch
                            .column_by_name(f.name())
                            .expect("field and column agree")
                            .clone()
                    }
                })
                .collect();
            fixed.push(RecordBatch::try_new(schema.clone(), columns)?);
        }
        if changed {
            let s = fixed[0].schema();
            write_parquet(path, &concat_batches(&s, &fixed)?)?;
        }
    }

    if hermes_zeros > 0 {
        errors.push(SourceError {
            source: "ledger".into(),
            message: format!(
                "{hermes_zeros} hermes row(s) carry request_count=0; their true call weight \
                 lives in the hermes state.db — enable the hermes collector and sync (or run \
                 a full sync) to re-import them, otherwise per-request metrics stay on the \
                 .max(1) fallback"
            ),
        });
    }
    Ok(())
}

fn sync_to_parquet(path: &Path, clear_existing: bool) -> Result<SyncResult> {
    let started = std::time::Instant::now();
    let mut errors: Vec<SourceError> = Vec::new();

    // Collected, absorbed and released one source at a time. Holding all eight
    // result vectors — plus every collector's own parse cache — at once is what
    // set a sync's high-water mark in the hundreds of MB on a real corpus; the
    // peak is now bounded by the largest *single* source.
    let mut existing: HashSet<String> = if clear_existing {
        HashSet::new()
    } else {
        read_existing_ids(path)?
    };

    let mut new_records: Vec<(String, TokenRecord)> = Vec::new();

    // Key formulas are frozen per source: rows already in `data.parquet` were
    // written with them, so changing one would re-import history as duplicates.
    // A collector that ships its own stable id (`record_id`) always wins.
    let (claude_imported, claude_skipped) = if crate::quota::source_enabled("claude") {
        let claude_records = collect_or_report(claude::collect_records, "claude", &mut errors);
        let counted = absorb(&claude_records, &mut existing, &mut new_records, |r| {
            format!("cl_{}_{}", r.timestamp, r.input_tokens)
        });
        // Free this source's parse cache before the next one allocates —
        // left alone, the caches alone add up to the whole corpus.
        claude::release_caches();
        counted
    } else {
        (0, 0)
    };
    let (opencode_imported, opencode_skipped, oc_shed) = if crate::quota::source_enabled("opencode")
    {
        let opencode_records =
            collect_or_report(opencode::collect_records, "opencode", &mut errors);
        // Issue #13 migration: v2 session-level rows carried fallback
        // `oc_` keys; per-message rows ship `opencode_msg_*` ids. Shed
        // the legacy prefix exactly once — when the retain actually
        // removes something — so a v1 database (still producing `oc_`
        // rows) keeps its key.
        let before = existing.len();
        existing.retain(|k| !k.starts_with("oc_"));
        let shed = before != existing.len();
        let counted = absorb(&opencode_records, &mut existing, &mut new_records, |r| {
            format!("oc_{}_{}", r.timestamp, r.input_tokens)
        });
        // Free this source's parse cache before the next one allocates —
        // left alone, the caches alone add up to the whole corpus.
        opencode::release_caches();
        (counted.0, counted.1, shed)
    } else {
        (0, 0, false)
    };
    let (mimo_imported, mimo_skipped) = if crate::quota::source_enabled("mimo") {
        let mimo_records = collect_or_report(mimo::collect_records, "mimo", &mut errors);
        let counted = absorb(&mimo_records, &mut existing, &mut new_records, |r| {
            format!("mi_{}_{}", r.timestamp, r.input_tokens)
        });
        // Free this source's parse cache before the next one allocates —
        // left alone, the caches alone add up to the whole corpus.
        mimo::release_caches();
        counted
    } else {
        (0, 0)
    };
    let (zcode_imported, zcode_skipped) = if crate::quota::source_enabled("zcode") {
        let zcode_records = collect_or_report(zcode::collect_records, "zcode", &mut errors);
        let counted = absorb(&zcode_records, &mut existing, &mut new_records, |r| {
            format!(
                "zc_{}_{}_{}",
                r.session_id.as_deref().unwrap_or(""),
                r.timestamp,
                r.input_tokens
            )
        });
        // Free this source's parse cache before the next one allocates —
        // left alone, the caches alone add up to the whole corpus.
        zcode::release_caches();
        counted
    } else {
        (0, 0)
    };
    let (pi_imported, pi_skipped) = if crate::quota::source_enabled("pi") {
        let pi_records = collect_or_report(pi::collect_records, "pi", &mut errors);
        let counted = absorb(&pi_records, &mut existing, &mut new_records, |r| {
            format!(
                "pi_{}_{}_{}",
                r.session_id.as_deref().unwrap_or(""),
                r.timestamp,
                r.input_tokens
            )
        });
        // Free this source's parse cache before the next one allocates —
        // left alone, the caches alone add up to the whole corpus.
        pi::release_caches();
        counted
    } else {
        (0, 0)
    }; // Cline 家族(Cline/Roo/Kilo 同格式):record_id 已冻结为
       // task_tsms_in_out,absorb 自动按源命名空间,三源共用一个采集块。
    let (cline_imported, cline_skipped) = if crate::quota::source_enabled("cline") {
        let cline_records = collect_or_report(cline::collect_records, "cline", &mut errors);
        let counted = absorb(&cline_records, &mut existing, &mut new_records, |r| {
            format!(
                "{}_{}_{}",
                r.source.as_str(),
                r.session_id.as_deref().unwrap_or(""),
                r.timestamp
            )
        });
        cline::release_caches();
        counted
    } else {
        (0, 0)
    }; // Kimi CLI(R85):record_id = session_message_id,message_id 每请求
       // 一个,滚动 StatusUpdate 已在采集器内折叠为末值。
    let (kimi_imported, kimi_skipped) = if crate::quota::source_enabled("kimi") {
        let kimi_records = collect_or_report(kimi::collect_records, "kimi", &mut errors);
        let counted = absorb(&kimi_records, &mut existing, &mut new_records, |r| {
            format!(
                "kimi_{}_{}_{}",
                r.session_id.as_deref().unwrap_or(""),
                r.timestamp,
                r.input_tokens
            )
        });
        kimi::release_caches();
        counted
    } else {
        (0, 0)
    }; // Amp(R87):usageLedger 即权威账本,record_id = thread_毫秒_入_出。
    let (amp_imported, amp_skipped) = if crate::quota::source_enabled("amp") {
        let amp_records = collect_or_report(amp::collect_records, "amp", &mut errors);
        let counted = absorb(&amp_records, &mut existing, &mut new_records, |r| {
            format!(
                "amp_{}_{}_{}",
                r.session_id.as_deref().unwrap_or(""),
                r.timestamp,
                r.input_tokens
            )
        });
        amp::release_caches();
        counted
    } else {
        (0, 0)
    };
    // Mirasim(#18):本地 ndjson 计账,id 自带稳定键(mirasim_<id>),重读
    // 幂等;无 id 的行退内容键 ts_净输入。
    let (mirasim_imported, mirasim_skipped) = if crate::quota::source_enabled("mirasim") {
        let mirasim_records = collect_or_report(mirasim::collect_records, "mirasim", &mut errors);
        let counted = absorb(&mirasim_records, &mut existing, &mut new_records, |r| {
            format!("mirasim_{}_{}", r.timestamp, r.input_tokens)
        });
        counted
    } else {
        (0, 0)
    }; // Dsh(#62):zstd JSONL 会话日志;record_id = 会话 uuid_消息 uuid,
       // append-only 追加,重读幂等;无消息 id 的行退冻结兜底键
       // dsh_{timestamp}_{input}(mirasim 同款,docs/dedupe-audit 家族)。
    let (dsh_imported, dsh_skipped) = if crate::quota::source_enabled("dsh") {
        let dsh_records = collect_or_report(dsh::collect_records, "dsh", &mut errors);
        let counted = absorb(&dsh_records, &mut existing, &mut new_records, |r| {
            format!("dsh_{}_{}", r.timestamp, r.input_tokens)
        });
        counted
    } else {
        (0, 0)
    }; // Qoder masks every token count, so the timestamp+tokens fallback key would
       // collapse whole sessions into one row; its request id is the key instead.
    let (qoder_imported, qoder_skipped) = if crate::quota::source_enabled("qoder") {
        let qoder_records = collect_or_report(qoder::collect_records, "qoder", &mut errors);
        let counted = absorb(&qoder_records, &mut existing, &mut new_records, |r| {
            format!(
                "qo_{}_{}",
                r.session_id.as_deref().unwrap_or(""),
                r.timestamp
            )
        });
        // Free this source's parse cache before the next one allocates —
        // left alone, the caches alone add up to the whole corpus.
        qoder::release_caches();
        counted
    } else {
        (0, 0)
    };
    let (workbuddy_imported, workbuddy_skipped) = if crate::quota::source_enabled("workbuddy") {
        let workbuddy_records =
            collect_or_report(workbuddy::collect_records, "workbuddy", &mut errors);
        let counted = absorb(&workbuddy_records, &mut existing, &mut new_records, |r| {
            format!(
                "wb_{}_{}",
                r.session_id.as_deref().unwrap_or(""),
                r.timestamp
            )
        });
        // Free this source's parse cache before the next one allocates —
        // left alone, the caches alone add up to the whole corpus.
        workbuddy::release_caches();
        counted
    } else {
        (0, 0)
    }; // MiniMax ships a provider responseId on every assistant line, so
       // `absorb` uses it via `record_id`; the session key below only covers
       // lines where the id is missing.
    let (minimax_imported, minimax_skipped) = if crate::quota::source_enabled("minimax") {
        let minimax_records = collect_or_report(minimax::collect_records, "minimax", &mut errors);
        let counted = absorb(&minimax_records, &mut existing, &mut new_records, |r| {
            format!(
                "mx_{}_{}",
                r.session_id.as_deref().unwrap_or(""),
                r.timestamp
            )
        });
        // Free this source's parse cache before the next one allocates —
        // left alone, the caches alone add up to the whole corpus.
        minimax::release_caches();
        counted
    } else {
        (0, 0)
    }; // Hermes is the one replace-per-sync source: its rows are aggregates the
       // gateway revises in place as a session grows, so a stored key would
       // freeze the first-imported sums. Drop the previous `hermes_*` keys so
       // every live row re-imports, and remember whether the file actually held
       // any — the rewrite below must also run when the collector now yields
       // nothing (the gateway pruned its history) so the bill can shrink with
       // the source. `hermes_skipped` therefore stays 0: replacement, not
       // skipping, is how an updated aggregate stays honest.
       // Gated with the collector: a disabled hermes must not shed its stored
       // rows — the replacement semantics below only hold when this round
       // actually re-imports the aggregates (R102).
    let he_stale = if crate::quota::source_enabled("hermes") {
        let before = existing.len();
        existing.retain(|k| !k.starts_with("hermes_"));
        before != existing.len()
    } else {
        false
    };
    let (hermes_imported, hermes_skipped) = if crate::quota::source_enabled("hermes") {
        let hermes_records = collect_or_report(hermes::collect_records, "hermes", &mut errors);
        let counted = absorb(&hermes_records, &mut existing, &mut new_records, |r| {
            format!(
                "hm_{}_{}",
                r.session_id.as_deref().unwrap_or(""),
                r.timestamp
            )
        });
        // Free this source's parse cache before the next one allocates —
        // left alone, the caches alone add up to the whole corpus.
        hermes::release_caches();
        counted
    } else {
        (0, 0)
    }; // Codex events carry a stable per-response record id, so the fallback
       // key below is never used; it exists to satisfy the absorb signature.
    let (codex_imported, codex_skipped) = if crate::quota::source_enabled("codex") {
        let codex_records = collect_or_report(crate::codex::collect_records, "codex", &mut errors);
        let counted = absorb(&codex_records, &mut existing, &mut new_records, |r| {
            format!("cx_{}_{}", r.timestamp, r.input_tokens)
        });
        crate::codex::release_caches();
        counted
    } else {
        (0, 0)
    };
    let (gemini_imported, gemini_skipped) = if crate::quota::source_enabled("gemini") {
        let gemini_records =
            collect_or_report(crate::gemini::collect_records, "gemini", &mut errors);
        let counted = absorb(&gemini_records, &mut existing, &mut new_records, |r| {
            format!("ge_{}_{}", r.timestamp, r.input_tokens)
        });
        crate::gemini::release_caches();
        counted
    } else {
        (0, 0)
    };
    let (qwen_imported, qwen_skipped) = if crate::quota::source_enabled("qwen") {
        let qwen_records = collect_or_report(crate::qwen::collect_records, "qwen", &mut errors);
        let counted = absorb(&qwen_records, &mut existing, &mut new_records, |r| {
            format!("qw_{}_{}", r.timestamp, r.input_tokens)
        });
        crate::qwen::release_caches();
        counted
    } else {
        (0, 0)
    }; // 网关(R108):meter 落盘的 usage.jsonl 即权威账,uid 在写盘时定死
       // 为 record_id,fallback 键永不用上。meter 追加不重写,重读恒同键。
    #[cfg(feature = "gateway")]
    let (gateway_imported, gateway_skipped) = if crate::quota::source_enabled("gateway") {
        let gateway_records =
            collect_or_report(crate::gateway::collect_records, "gateway", &mut errors);
        let counted = absorb(&gateway_records, &mut existing, &mut new_records, |r| {
            format!(
                "gw_{}_{}",
                r.session_id.as_deref().unwrap_or(""),
                r.timestamp
            )
        });
        crate::gateway::release_collector_cache();
        counted
    } else {
        (0, 0)
    };
    #[cfg(not(feature = "gateway"))]
    let (gateway_imported, gateway_skipped) = (0u32, 0u32);
    if !new_records.is_empty() || he_stale || oc_shed {
        let new_batch = records_to_batch(&new_records);
        let s = parquet_schema();
        // A full rebuild replaces the file, so it must not merge the stale rows
        // still on disk — `existing` was emptied, so every record is "new" here.
        let merged = if path.exists() && !clear_existing {
            let file = std::fs::File::open(path)?;
            let reader = ParquetRecordBatchReaderBuilder::try_new(file)?.build()?;
            let mut batches: Vec<RecordBatch> = reader
                .into_iter()
                .map(|b| align_batch(&b?, &s))
                .collect::<Result<_>>()?;
            // Superseded rows (hermes aggregates; opencode v2 session-level
            // rows under `oc_`) are filtered out so replacement does not
            // turn into duplication.
            if he_stale || oc_shed {
                for batch in batches.iter_mut() {
                    if he_stale {
                        *batch = without_message_prefix(batch, "hermes_");
                    }
                    if oc_shed {
                        *batch = without_message_prefix(batch, "oc_");
                    }
                }
                batches.retain(|b| b.num_rows() > 0);
            }
            if batches.is_empty() {
                new_batch
            } else {
                let mut all = batches;
                all.push(new_batch);
                concat_batches(&s, &all)?
            }
        } else {
            new_batch
        };
        write_parquet(path, &merged)?;
    }

    // #74 自检放在合并落盘之后：新鲜导入的行也要过这道检查。
    repair_zero_request_counts(path, &mut errors)?;

    let total_after = parquet_row_count(path);

    // The ledger write doubles as the quota sampling bell: file readers get
    // appended to quota.jsonl so drain curves grow at sync cadence (hourly
    // for fleet auto-push users). A sampling failure never fails the sync.
    crate::quota::sample_file_readers();

    let disabled_sources: Vec<String> = crate::SOURCE_NAMES
        .iter()
        .filter(|n| !crate::quota::source_enabled(n))
        .map(|n| n.to_string())
        .collect();

    Ok(SyncResult {
        claude_imported,
        claude_skipped,
        claude_files: 0,
        opencode_imported,
        opencode_skipped,
        mimo_imported,
        mimo_skipped,
        zcode_imported,
        zcode_skipped,
        pi_imported,
        pi_skipped,
        cline_imported,
        cline_skipped,
        kimi_imported,
        kimi_skipped,
        amp_imported,
        amp_skipped,
        qoder_imported,
        qoder_skipped,
        workbuddy_imported,
        workbuddy_skipped,
        minimax_imported,
        minimax_skipped,
        hermes_imported,
        hermes_skipped,
        codex_imported,
        codex_skipped,
        gemini_imported,
        gemini_skipped,
        qwen_imported,
        qwen_skipped,
        gateway_imported,
        gateway_skipped,
        mirasim_imported,
        mirasim_skipped,
        dsh_imported,
        dsh_skipped,
        errors,
        previous_total: None,
        total_after,
        duration_ms: started.elapsed().as_millis() as u64,
        mode: if clear_existing {
            "full"
        } else {
            "incremental"
        }
        .to_string(),
        disabled_sources,
    })
}

/// Append the records of one source that aren't in `existing` yet to
/// `new_records`, returning `(imported, skipped)`.
///
/// `existing` is taken mutably because keys are inserted as they are claimed:
/// without that, two records in the *same* batch sharing a key would both land
/// in `new_records` and be written as duplicate rows. That matters most during
/// `sync_full`, where `existing` starts empty and every collected record is
/// therefore "new".
fn absorb<F: Fn(&TokenRecord) -> String>(
    records: &[TokenRecord],
    existing: &mut HashSet<String>,
    new_records: &mut Vec<(String, TokenRecord)>,
    key_of: F,
) -> (u32, u32) {
    let mut imported = 0;
    let mut skipped = 0;
    for r in records {
        let mid = r
            .record_id
            .clone()
            .map(|id| format!("{}_{}", r.source.as_str(), id))
            .unwrap_or_else(|| key_of(r));
        if existing.insert(mid.clone()) {
            imported += 1;
            new_records.push((mid, r.clone()));
        } else {
            skipped += 1;
        }
    }
    (imported, skipped)
}

/// Copy `batch`, dropping every row whose `message_id` starts with `prefix`.
///
/// Hermes replacement is the only caller: the arrow meta-crate ships without
/// compute features (binary-size budget), so there is no filter kernel to
/// reach for — the fixed schema is walked with plain builders instead.
fn without_message_prefix(batch: &RecordBatch, prefix: &str) -> RecordBatch {
    let mid = batch
        .column_by_name("message_id")
        .expect("message_id column exists")
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("message_id is utf8");
    let keep: Vec<usize> = (0..batch.num_rows())
        .filter(|&i| !mid.value(i).starts_with(prefix))
        .collect();
    let mut columns: Vec<Arc<dyn Array>> = Vec::with_capacity(batch.num_columns());
    for field in batch.schema_ref().fields() {
        let col = batch
            .column_by_name(field.name())
            .expect("field and column agree");
        let filtered: Arc<dyn Array> = match field.data_type() {
            DataType::Utf8 => {
                let arr = col
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .expect("utf8 column");
                let mut b = StringBuilder::with_capacity(keep.len(), batch.num_rows() * 10);
                for &i in &keep {
                    b.append_value(arr.value(i));
                }
                Arc::new(b.finish())
            }
            DataType::Int64 => {
                let arr = col
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .expect("int64 column");
                let mut b = Int64Builder::with_capacity(keep.len());
                for &i in &keep {
                    if arr.is_null(i) {
                        b.append_null();
                    } else {
                        b.append_value(arr.value(i));
                    }
                }
                Arc::new(b.finish())
            }
            DataType::Float64 => {
                let arr = col
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .expect("float64 column");
                let mut b = Float64Builder::with_capacity(keep.len());
                for &i in &keep {
                    if arr.is_null(i) {
                        b.append_null();
                    } else {
                        b.append_value(arr.value(i));
                    }
                }
                Arc::new(b.finish())
            }
            DataType::Boolean => {
                let arr = col
                    .as_any()
                    .downcast_ref::<BooleanArray>()
                    .expect("boolean column");
                let mut b = BooleanBuilder::with_capacity(keep.len());
                for &i in &keep {
                    b.append_value(arr.value(i));
                }
                Arc::new(b.finish())
            }
            other => panic!("without_message_prefix: unexpected column type {other:?}"),
        };
        columns.push(filtered);
    }
    RecordBatch::try_new(batch.schema(), columns).expect("rebuild of an aligned batch shape")
}

/// Pad columns that an older `data.parquet` predates so its batches can be
/// concatenated with rows written under the current schema.
fn align_batch(batch: &RecordBatch, schema: &SchemaRef) -> Result<RecordBatch> {
    let n = batch.num_rows();
    let columns: Vec<Arc<dyn Array>> = schema
        .fields()
        .iter()
        .map(|field| {
            batch
                .column_by_name(field.name())
                .cloned()
                .unwrap_or_else(|| default_column(field, n))
        })
        .collect();
    Ok(RecordBatch::try_new(schema.clone(), columns)?)
}

fn default_column(field: &Field, n: usize) -> Arc<dyn Array> {
    // #74: request_count 的语义默认是 1(每行 = 1 次请求),不是 0 ——
    // 迁移填 0 会被 row_requests 的 .max(1) 悄悄按 1 读,还要让
    // 「sum(request_count) < 行数」的自检失去判据。其余 Int64
    // (credits/duration/tokens 的补列)才是真·缺省 0。
    match (field.name().as_str(), field.data_type()) {
        ("request_count", DataType::Int64) => Arc::new(Int64Array::from(vec![1i64; n])),
        (_, DataType::Float64) => Arc::new(Float64Array::from(vec![0.0f64; n])),
        (_, DataType::Int64) => Arc::new(Int64Array::from(vec![0i64; n])),
        (_, DataType::Boolean) => Arc::new(BooleanArray::from(vec![false; n])),
        _ => {
            let mut b = StringBuilder::new();
            for _ in 0..n {
                b.append_null();
            }
            Arc::new(b.finish())
        }
    }
}

// --- Store ---

/// R8 — window facts: the subscription-quota view built from local facts
/// only. No spend estimates, no outbound calls: how much went through in the
/// currently-open 5h window and the trailing week, what the user's own 28-day
/// window peak looks like (P90 + max), and where the open window stands
/// against that reference at the current burn rate.
#[derive(Debug, Clone, serde::Serialize)]
pub struct WindowFact {
    /// Epoch seconds the open window started (first request after the
    /// previous one expired).
    pub window_start: i64,
    /// When this window expires: start + WINDOW_SECS, deterministically —
    /// the rollover notice needs an absolute clock point to count down to.
    pub window_end: i64,
    pub window_tokens: u64,
    pub window_requests: u64,
    /// tokens/hour averaged over the full 5h window (window_tokens / 5h) —
    /// NOT per-elapsed-second: a window that just opened would divide by a
    /// 3s denominator and report a 6000x rate (issue #33).
    pub burn_per_hour: f64,
    /// issue #225:同 WindowsFacts 顶层的降级标志。
    #[serde(default)]
    pub requests_are_row_counts: bool,
}

#[derive(Debug, Clone, Default, serde::Serialize)]
pub struct WindowsFacts {
    /// Newest row in the store — "now" as far as the data can see.
    pub data_now: i64,
    /// The 5h window currently open, if any request falls inside it.
    pub open_window: Option<WindowFact>,
    /// Last 168h of tokens, mirroring a weekly limit's rolling shape.
    pub week_tokens: u64,
    pub week_requests: u64,
    /// 28 days of 5h windows: the 90th-percentile and the max sum. These are
    /// the user's own historical rhythm — a reference scale, not a quota.
    pub p90_5h_tokens: u64,
    pub max_5h_tokens: u64,
    /// open window tokens as a fraction of P90 (None when P90 is 0).
    pub p90_ratio: Option<f64>,
    /// Hours until the open window reaches P90 at the current burn rate.
    /// Negative = already past it. None = no burn yet.
    pub hours_to_p90: Option<f64>,
    /// issue #225:requests 实为行数的降级标志——同一账本 /api/summary 明说
    /// true 而这里零信号,week_requests 曾实为行数 11 vs 真值 608(55.3×)。
    #[serde(default)]
    pub requests_are_row_counts: bool,
}

/// The subscription window this tool mirrors: five hours, first request opens
/// the next one.
pub const WINDOW_SECS: i64 = 5 * 3600;

/// Active-time burst gap: a request keeps the "with the agent" window open
/// for this long. 15 minutes — WakaTime's heartbeat timeout convention, so
/// the number means what users of that category already expect.
pub const ACTIVE_BURST_GAP_SECS: i64 = 15 * 60;

/// Days since CN Monday (0=Mon..6=Sun) for an epoch second.
fn cn_weekday_offset(ts: i64) -> i64 {
    chrono::DateTime::from_timestamp(ts, 0)
        .map(|dt| {
            use chrono::Datelike;
            dt.with_timezone(&crate::cn_tz())
                .weekday()
                .num_days_from_monday() as i64
        })
        .unwrap_or(0)
}

/// Median of a sample; empty → 0. Even counts average the two middles.
fn median_u64(values: &[u64]) -> u64 {
    if values.is_empty() {
        return 0;
    }
    let mut v = values.to_vec();
    v.sort_unstable();
    let n = v.len();
    if n % 2 == 1 {
        v[n / 2]
    } else {
        (v[n / 2 - 1] + v[n / 2]) / 2
    }
}

/// R55 — session archetype thresholds, seconds of first→last span.
/// 快问 < 5m ≤ 标准 ≤ 30m < 深度 ≤ 2h < 马拉松.
pub const ARCHETYPE_QUICK_SECS: i64 = 5 * 60;
pub const ARCHETYPE_DEEP_SECS: i64 = 30 * 60;
pub const ARCHETYPE_MARATHON_SECS: i64 = 2 * 3600;

/// Work-shape archetype from a session's own facts. Span is the honest
/// measure (first→last request); a single request is 单发 regardless of
/// anything else. Labels are Chinese source-truth like the rest of the UI.
pub fn session_archetype(first_ts: i64, last_ts: i64, requests: u64) -> &'static str {
    if requests <= 1 {
        return "单发";
    }
    let span = (last_ts - first_ts).max(0);
    if span > ARCHETYPE_MARATHON_SECS {
        "马拉松"
    } else if span > ARCHETYPE_DEEP_SECS {
        "深度"
    } else if span >= ARCHETYPE_QUICK_SECS {
        "标准"
    } else {
        "快问"
    }
}
/// How far back window history reaches for the P90 reference.
pub const WINDOW_HISTORY_DAYS: i64 = 28;

/// Segment rows (ascending (ts, tokens)) into 5h windows: a window opens at
/// its first request and expires WINDOW_SECS later; the next request after
/// expiry opens the following one. Returns (start_ts, tokens, requests) per
/// window, ascending.
/// Typed accessor for a named Int64 column of a batch.
fn int_col_named<'a>(b: &'a RecordBatch, name: &str) -> Result<&'a Int64Array> {
    let idx = b.schema().index_of(name)?;
    b.column(idx)
        .as_any()
        .downcast_ref::<Int64Array>()
        .ok_or_else(|| anyhow::anyhow!("{name} is not Int64"))
}

/// Issue #67: `project` is in every schema we write, but a migrated ledger
/// file can lack the column — the unconditional `index_of("project")?` then
/// turned /api/active-time and /api/pivot into 500s spewing Arrow internals.
/// Optional read; callers treat an absent column as "no project label".
fn opt_string_col<'a>(b: &'a RecordBatch, name: &str) -> Result<Option<&'a StringArray>> {
    match b.schema().index_of(name) {
        Ok(idx) => Ok(b.column(idx).as_any().downcast_ref::<StringArray>()),
        Err(_) => Ok(None),
    }
}

/// rows 是 (ts, tokens, requests)——issue #115:第三维是 request_count 权重
/// (hermes 聚合行一行数十次调用),此前 count 只数行,窗口请求数与加权
/// 口径(summary/timeline/metrics)差 50×。
pub fn segment_windows(rows: &[(i64, u64, u64)]) -> Vec<(i64, u64, u64)> {
    let mut out: Vec<(i64, u64, u64)> = Vec::new();
    for &(ts, tokens, requests) in rows {
        match out.last_mut() {
            Some((start, sum, count)) if ts - *start < WINDOW_SECS => {
                *sum += tokens;
                *count += requests;
            }
            _ => out.push((ts, tokens, requests)),
        }
    }
    out
}

/// P90 over window sums, linear interpolation between adjacent order
/// statistics (the usual default so small samples still move the number).
/// issue #148:CN 自然日轴的补零序列——[ds, de] 内每一天的 label(上限 366)。
/// timeline 的 #111 契约(精确 N 桶)在 heatmap(model_x_day)与 insights
/// (cache_trend)两个兄弟端点曾缺失:静默只回「有流量的日」,按位置 join
/// 错位 45/47,按点数做除法日均高估 1.9×。
fn cn_day_series(ds: i64, de: i64) -> Vec<String> {
    let end = de.min(crate::now_ts());
    let mut out = Vec::new();
    let mut t = ds;
    while t <= end && out.len() < 366 {
        out.push(crate::cn_day_label(t));
        t += 86_400;
    }
    out
}

fn percentile90(sums: &mut [u64]) -> u64 {
    if sums.is_empty() {
        return 0;
    }
    sums.sort_unstable();
    let n = sums.len();
    let rank = 0.9 * (n - 1) as f64;
    let lo = rank.floor() as usize;
    let hi = rank.ceil() as usize;
    let v = sums[lo] as f64 + (sums[hi] as f64 - sums[lo] as f64) * (rank - lo as f64);
    v as u64
}

/// R11 — daily usage anomalies via weekday-stratified robust z-scores.
/// Daily token volume has strong weekday periodicity, so each day is
/// compared only against same-weekday history (trailing 8 weeks). The
/// modified z-score `0.6745·(x−median)/MAD` (Iglewicz & Hoaglin) is robust
/// to the outliers it hunts: a spike never inflates its own baseline.
/// |z| > 3.5 is the standard flag threshold.
pub const ANOMALY_Z: f64 = 3.5;
/// Same-weekday samples required before a day can be judged.
pub const ANOMALY_MIN_BASELINE: usize = 3;
/// How far back the audit reaches.
pub const ANOMALY_HISTORY_DAYS: usize = 56;
/// issue #28:MAD 近零时稳健 z 没有量纲(实测爆到 1263.5),任何固定阈值
/// 都失去意义。对外暴露的 modified_z 裁剪在此,原值进 raw_z。
pub const ANOMALY_Z_CAP: f64 = 50.0;
/// 基线中位低于该值视为「基线期没干活」:MAD 相对基线的比例再小也没用,
/// 倍数不可比,标 low_baseline 让调用方按倍数而不是 z 排序。
const ANOMALY_LOW_BASELINE_MEDIAN: f64 = 100_000.0;

#[derive(Debug, Clone, serde::Serialize)]
pub struct AnomalyDay {
    pub date: String,
    pub tokens: u64,
    pub baseline_median: u64,
    pub modified_z: f64,
    /// 被裁剪前的稳健 z 原值;基线中位为 0(z 无量纲)或 MAD 为 0(z 无穷,
    /// JSON 装不下)时为 None——#79 rec1:此前恒给 f64::MAX,复盘表里 14 行
    /// z 有 13 行是同一个天文数字,无法与真实值区分。量级对比看这里。
    pub raw_z: Option<f64>,
    /// tokens / baseline_median。按倍数排序比按被放大的 z 排序诚实;
    /// 基线为 0 时倍数无定义,给 None(JSON null)而不是 inf。
    pub ratio: Option<f64>,
    /// 参与基线的同星期样本数。
    pub baseline_days: usize,
    /// 基线的中位绝对偏差原值。近零 = 倍数不可比。
    pub mad: f64,
    /// "robust" = MAD 可信;"low_baseline" = 基线近零,倍数不可比,z 仅参考。
    pub severity: &'static str,
}

#[derive(Debug, Clone, serde::Serialize, Default)]
pub struct AnomalyReport {
    pub checked_days: usize,
    pub flagged: Vec<AnomalyDay>,
    /// 判定窗的名义长度(ANOMALY_HISTORY_DAYS)。checked_days 是其中真正
    /// 参与判定的天数(无数据日记 0 并参与基线,未闭合的今天除外);
    /// 两者并排,差距不再需要解释(issue #28 问题 C)。
    pub window_days: usize,
    /// 未闭合的当天被排除在判定外(半天量对整日基线既会漏报也会被 MAD
    /// 放大成误报,issue #28 问题 B),它的用量在 today_tokens 单独给出。
    pub today_excluded: bool,
    pub today_tokens: u64,
    pub today: String,
    /// issue #71:推送侧(R82 anomaly alert)想知道的是「今天是否异常」,
    /// 而 flagged 不含今天——两判据永不相交,推送永远不触发。这里把今天
    /// 单独过一遍同一判据(同星期基线),命中则给出该行;列表口径(#28)
    /// 与推送口径在此分离,互不污染。
    pub today_flagged: Option<AnomalyDay>,
}

pub fn detect_daily_anomalies(days: &[(String, u64)]) -> AnomalyReport {
    use chrono::Datelike;
    let mut report = AnomalyReport {
        checked_days: days.len(),
        flagged: Vec::new(),
        window_days: ANOMALY_HISTORY_DAYS,
        ..Default::default()
    };
    if days.len() <= ANOMALY_MIN_BASELINE {
        return report;
    }
    let weekday = |label: &str| {
        chrono::NaiveDate::parse_from_str(label, "%Y-%m-%d")
            .map(|d| d.weekday().num_days_from_monday())
            .ok()
    };

    for (i, (label, tokens)) in days.iter().enumerate() {
        let Some(wd) = weekday(label) else { continue };
        // Same-weekday samples strictly before this day, within the window.
        let history: Vec<u64> = days[..i]
            .iter()
            .filter(|(l, _)| weekday(l) == Some(wd))
            .map(|(_, t)| *t)
            .collect();
        if history.len() < ANOMALY_MIN_BASELINE {
            continue;
        }
        let mut sorted = history.clone();
        sorted.sort_unstable();
        let median = sorted[sorted.len() / 2] as f64;
        let mut devs: Vec<f64> = history.iter().map(|t| (*t as f64 - median).abs()).collect();
        devs.sort_by(|a, b| a.total_cmp(b));
        let mad = devs[devs.len() / 2];
        // Zero MAD with a nonzero deviation is itself the strongest signal.
        let raw_z = if mad == 0.0 {
            if *tokens as f64 != median {
                f64::INFINITY
            } else {
                0.0
            }
        } else {
            0.6745 * (*tokens as f64 - median).abs() / mad
        };
        if raw_z <= ANOMALY_Z {
            continue;
        }
        // issue #28:基线近零(整窗几乎没用量)时 MAD 趋零,z 失去
        // 量纲——1263.5 和 9.6 排在同一张表里没有意义。对外值裁剪到
        // ANOMALY_Z_CAP,倍数(ratio)和 raw_z 原样给出,severity 明示。
        let low_baseline = median < ANOMALY_LOW_BASELINE_MEDIAN;
        report.flagged.push(AnomalyDay {
            date: label.clone(),
            tokens: *tokens,
            baseline_median: median as u64,
            modified_z: if raw_z.is_infinite() || raw_z > ANOMALY_Z_CAP {
                ANOMALY_Z_CAP
            } else {
                raw_z
            },
            // #79 rec1:基线为 0 时 z 无量纲,MAD 为 0 时 z 是无穷
            //(JSON 装不下 inf,曾硬塞 f64::MAX)——两种都给 null,
            // 让复盘表与 API 消费方拿「—」而不是常量假值。
            raw_z: if raw_z.is_finite() && median > 0.0 {
                Some(raw_z)
            } else {
                None
            },
            ratio: if median > 0.0 {
                Some(*tokens as f64 / median)
            } else {
                None
            },
            baseline_days: history.len(),
            mad,
            severity: if low_baseline {
                "low_baseline"
            } else {
                "robust"
            },
        });
    }
    report
}

#[derive(Debug, Clone, serde::Serialize)]
pub struct PivotRow {
    pub project: String,
    pub model: String,
    pub tokens: u64,
    pub requests: u64,
}

/// R47 — newest context-fill reading per source (see query_context_latest).
#[derive(Debug, Clone, serde::Serialize)]
pub struct ContextLatest {
    pub source: String,
    pub model: String,
    pub ratio: f64,
    pub ts: i64,
}

/// R39 — active time (投入时长). See `query_active_time` for semantics.
#[derive(Debug, Clone, Default, serde::Serialize)]
pub struct ActiveDay {
    pub day: String,
    pub active_secs: u64,
    pub bursts: u32,
}

#[derive(Debug, Clone, Default, serde::Serialize)]
pub struct ActiveSlice {
    pub key: String,
    pub active_secs: u64,
    pub bursts: u32,
}

/// R69 — week-end forecast (see query_week_forecast).
#[derive(Debug, Clone, Default, serde::Serialize)]
pub struct WeekForecast {
    /// CN Monday midnight of the current calendar week.
    pub week_start: i64,
    /// 1 = Monday .. 7 = Sunday.
    pub days_elapsed: i64,
    pub week_so_far: u64,
    /// Median daily tokens over the prior 28 days (quiet days count 0).
    pub prior_28d_median_daily: u64,
    /// Projection if the rest of the week keeps that median.
    pub projected_own_rhythm: u64,
    /// Projection at the current week's own daily average.
    pub projected_actual: u64,
    pub days_left: i64,
}

#[derive(Debug, Clone, Default, serde::Serialize)]
pub struct ActiveTime {
    pub days: Vec<ActiveDay>,
    pub by_source: Vec<ActiveSlice>,
    pub by_project: Vec<ActiveSlice>,
    pub burst_gap_secs: i64,
    /// issue #29:各源拆分独立会话化,并行使用的源各自计满自己的 span,
    /// 合计会比日合计(真实墙钟)多——这个差值就是被重复计的部分。
    /// 0 = 各源基本串行,拆分可信。
    pub overlap_secs: u64,
    /// project 未知的请求在 by_project 里落在 "—" 桶;这里给它的占比,
    /// 让调用方一眼看出这一列有几成不能用来下结论(issue #29)。
    pub unattributed_pct: Option<f64>,
    /// Issue #40:unattributed_pct == 100 时给一句人话——「本机所有会话均无
    /// 项目线索(来源日志的 cwd/project 字段为空),这不是统计错误」。空面板
    /// 与坏面板必须可区分,否则用户只会以为工具坏了。
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub attribution_note: Option<String>,
}

#[derive(Debug, Clone, serde::Serialize, Default)]
pub struct Pivot {
    pub rows: Vec<PivotRow>,
}

/// issue #110:`/api/status.ledger_migrations` 的一行——一次 schema 迁移的
/// 事后可查痕迹。来源是磁盘上的 `data.parquet.bak-<stamp>`:备份时代账本
/// 缺的应有列,就是紧随其后的迁移补出去的列。
#[derive(Debug, Clone, serde::Serialize)]
pub struct LedgerMigration {
    /// 迁移发生时刻(bak 文件名里的 epoch 秒)。
    pub at: i64,
    /// 该备份缺的应有列 = 那次迁移补了哪些列;footer 读不了为 null。
    pub added_columns: Option<Vec<String>>,
    /// 备份文件名(同目录,可拿去人工恢复)。
    pub backup: String,
}

/// 迁移备份的保留上限(#110):每次迁移都留 .bak,不设上限会无限增长。
/// 与 rebuild 快照的 [`SNAPSHOT_KEEP`] 同值;超出时删最旧。
const MIGRATION_BACKUP_KEEP: usize = 5;

pub struct Store {
    parquet_path: PathBuf,
    /// issue #110:open 时(迁移补齐**前**)账本缺了哪些应有列。迁移会把
    /// 降级文件静默愈合,之后任何 footer 检查读到的都是健全文件——启动
    /// 路径的降级信号只能来自这份快照。空 = 启动时健全或账本尚不存在。
    opened_schema_missing: Vec<String>,
    /// issue #174:open 时迁移给 request_count 回填了 1(见 SyncState 同名字段)。
    /// AtomicBool:#185——sync_full 清除落盘标志时必须同步清内存,否则下一次
    /// incremental 又把 false 写回 true(落盘→内存→落盘活锁)。
    request_count_backfilled: std::sync::atomic::AtomicBool,
}

impl Store {
    /// Test / gateway-panel helper: a Store pointed at an explicit ledger
    /// file instead of the default home path.
    pub fn with_path(path: PathBuf) -> Self {
        Self {
            parquet_path: path,
            opened_schema_missing: Vec::new(),
            request_count_backfilled: std::sync::atomic::AtomicBool::new(false),
        }
    }
}

/// 账本应有列的唯一出处(#102 引入时内联在 ledger_schema_missing,#110 起
/// 被 open 快照 / 迁移痕迹 / 活检查三处共用)。
const EXPECTED_COLUMNS: &[&str] = &[
    "message_id",
    "timestamp",
    "source",
    "model",
    "input_tokens",
    "output_tokens",
    "cache_read_tokens",
    "cache_creation_tokens",
    "unsplit_tokens",
    "request_count",
    "session_id",
    "project",
    "sidechain",
    "duration_ms",
    "ttft_ms",
    "credits",
    "context_ratio",
];

fn schema_missing_columns(schema: &Schema) -> Vec<String> {
    EXPECTED_COLUMNS
        .iter()
        .filter(|c| schema.index_of(c).is_err())
        .map(|c| (*c).to_string())
        .collect()
}

/// 活 footer 检查:文件不存在/读不了按健全(空)处理——open 首轮自建、
/// 空账本都不是降级。
fn missing_expected_columns(path: &Path) -> Vec<String> {
    missing_expected_columns_strict(path).unwrap_or_default()
}

/// 同上,但把「读不出」如实带出来([`Store::ledger_migrations`] 用:损坏的
/// bak 不能冒充「该时代什么都没缺」)。
fn missing_expected_columns_strict(path: &Path) -> Option<Vec<String>> {
    let file = std::fs::File::open(path).ok()?;
    let reader = ParquetRecordBatchReaderBuilder::try_new(file).ok()?;
    Some(schema_missing_columns(reader.schema()))
}

/// One source's footprint in the ledger (doctor's "did anything land" view).
pub struct SourceLedgerStat {
    pub source: String,
    pub rows: u64,
    pub latest_ts: i64,
}

impl Store {
    pub fn open() -> Result<Self> {
        let base = get_store_dir();
        std::fs::create_dir_all(&base)?;

        // Restrict permissions to owner-only (rwx------)
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            if let Ok(metadata) = std::fs::metadata(&base) {
                let mut perms = metadata.permissions();
                perms.set_mode(0o700);
                let _ = std::fs::set_permissions(&base, perms);
            }
        }

        let parquet_path = base.join("data.parquet");

        // Migrate old DataFusion parquet if needed
        let old_df_path = base.join("df").join("token_records.parquet");
        if old_df_path.exists() && !parquet_path.exists() {
            eprintln!("[TokenBuddy] Migrating old DataFusion parquet to unified path");
            let _ = std::fs::rename(&old_df_path, &parquet_path);
        }

        // One-time cleanup: the DuckDB engine file outlived the engine —
        // every query now aggregates straight from the parquet.
        let _ = std::fs::remove_file(base.join("tokenbuddy.duckdb"));
        // R5: a corrupt store must never become a crash loop. A file that
        // cannot even be opened is repaired from the newest readable
        // snapshot, or moved aside for a fresh start — either way the server
        // comes up and reports what happened.
        repair_corrupt_parquet(&parquet_path);
        // issue #110:缺列快照必须在迁移**前**取——migrate_parquet_schema 会
        // 把缺列补成默认值(request_count 补 1,请求数塌成行数),之后再读
        // footer 永远是「已愈合」的文件,#102 的检测面在启动路径恒为空。
        let opened_schema_missing = missing_expected_columns(&parquet_path);
        // issue #174:迁移会给缺的 request_count 回填 1——回填行的请求数
        // 就是行数,这个事实必须持久化(内存标志重启即丢,#174 实测 57×
        // 少算无人知晓),直到 sync_full 重推导才解除。
        // issue #180:state.json 里落过盘的回填标志必须读回来——迁移愈合
        // 后重启,open 快照恒空,内存标志不再置位;只读文件才不会把上一轮
        // 落盘的 true 丢掉(incremental sync 也因此保留它)。
        let persisted_backfilled = std::fs::read(base.join("state.json"))
            .ok()
            .and_then(|raw| serde_json::from_slice::<SyncState>(&raw).ok())
            .map(|st| st.ledger_request_count_backfilled)
            .unwrap_or(false);
        let request_count_backfilled =
            persisted_backfilled || opened_schema_missing.iter().any(|c| c == "request_count");
        migrate_parquet_schema(&parquet_path)?;
        // .bak 只增不减曾无任何策略(#110):设保留上限,超出的删最旧。
        // best-effort——清理失败不影响启动。
        let _ = prune_migration_backups(&parquet_path, MIGRATION_BACKUP_KEEP);

        // issue #174:回填标志即时落盘——进程若在下一次 sync 前被杀,重启
        // 后(文件已愈合,open 快照为空)信号仍可从 state.json 恢复。
        if request_count_backfilled {
            let state_path = base.join("state.json");
            let mut state: SyncState = std::fs::read(&state_path)
                .ok()
                .and_then(|raw| serde_json::from_slice(&raw).ok())
                .unwrap_or_default();
            if !state.ledger_request_count_backfilled {
                state.ledger_request_count_backfilled = true;
                if let Ok(raw) = serde_json::to_vec_pretty(&state) {
                    let _ = std::fs::write(&state_path, raw);
                }
            }
        }
        Ok(Self {
            parquet_path,
            opened_schema_missing,
            request_count_backfilled: std::sync::atomic::AtomicBool::new(request_count_backfilled),
        })
    }

    pub fn record_count(&self) -> Result<u64> {
        Ok(parquet_row_count(&self.parquet_path))
    }

    /// Per-source ledger presence for doctor: how many rows actually landed
    /// and how fresh the newest is. "The collector can read the logs" and
    /// "rows reached the ledger" are different facts — dedup and format
    /// misses are silent zeroes on the path between them.
    pub fn query_source_ledger_stats(&self) -> Result<Vec<SourceLedgerStat>> {
        let batches = if !self.parquet_path.exists() {
            vec![]
        } else {
            rust_read_agg_columns(&self.parquet_path)?
        };
        let mut acc: HashMap<String, (u64, i64)> = HashMap::new();
        for batch in &batches {
            for i in 0..batch.num_rows() {
                let src = col_str(batch, "source", i);
                let ts = col_i64(batch, "timestamp", i);
                let e = acc.entry(src.to_string()).or_insert((0, 0));
                e.0 += 1;
                if ts > e.1 {
                    e.1 = ts;
                }
            }
        }
        let mut out: Vec<SourceLedgerStat> = acc
            .into_iter()
            .map(|(source, (rows, latest_ts))| SourceLedgerStat {
                source,
                rows,
                latest_ts,
            })
            .collect();
        out.sort_by(|a, b| b.rows.cmp(&a.rows).then(a.source.cmp(&b.source)));
        Ok(out)
    }

    /// Issue #20: per-source count of ledger rows inside the settle window —
    /// rows young enough that the upstream could still backfill them (token
    /// totals revised, timestamps completed). Replace-per-sync sources fold
    /// backfills in silently; append-only sources whose fallback key embeds
    /// `input_tokens` would double-count one. The count makes that residual
    /// risk observable in doctor instead of "unknown by design".
    pub fn unsettled_rows_by_source(&self, settle_window_secs: i64) -> Result<Vec<(String, u64)>> {
        let cutoff = crate::now_ts() - settle_window_secs;
        let batches = if !self.parquet_path.exists() {
            vec![]
        } else {
            rust_read_agg_columns(&self.parquet_path)?
        };
        let mut acc: HashMap<String, u64> = HashMap::new();
        for batch in &batches {
            for i in 0..batch.num_rows() {
                let ts = col_i64(batch, "timestamp", i);
                if ts >= cutoff && ts > 0 {
                    *acc.entry(col_str(batch, "source", i).to_string())
                        .or_insert(0) += 1;
                }
            }
        }
        let mut out: Vec<(String, u64)> = acc.into_iter().collect();
        out.sort();
        Ok(out)
    }

    /// Directory holding `data.parquet`, `state.json` and the snapshots.
    fn base_dir(&self) -> PathBuf {
        self.parquet_path
            .parent()
            .map(|p| p.to_path_buf())
            .unwrap_or_else(|| PathBuf::from("."))
    }

    /// Last completed sync, as recorded on disk. A missing or unreadable file
    /// reads as "never synced" rather than an error — the dashboard has to
    /// render on a first run, before anything has ever been written.
    pub fn state(&self) -> SyncState {
        std::fs::read_to_string(self.base_dir().join("state.json"))
            .ok()
            .and_then(|raw| serde_json::from_str(&raw).ok())
            .unwrap_or_default()
    }

    /// Persist sync facts. Best effort by design: failing to write a
    /// bookkeeping file must not fail a sync whose data is already safe.
    fn write_state(&self, mode: &str, result: &SyncResult) {
        let state = SyncState {
            last_sync_at: Some(crate::now_ts()),
            last_sync_mode: Some(mode.to_string()),
            last_sync_imported: Some(imported_total(result)),
            last_sync_duration_ms: Some(result.duration_ms),
            last_sync_errors: result.errors.clone(),
            // issue #174:sync_full 从采集源全量重推导(行数=请求数的账被
            // 算清),回填标志解除;incremental 保留。
            ledger_request_count_backfilled: if mode == "full" {
                // issue #185:清落盘的同时必须清内存,否则下一次 incremental
                // 会把 false 写回 true(落盘→内存→落盘活锁)。
                self.request_count_backfilled
                    .store(false, std::sync::atomic::Ordering::Relaxed);
                false
            } else {
                self.request_count_backfilled
                    .load(std::sync::atomic::Ordering::Relaxed)
            },
        };
        match serde_json::to_vec_pretty(&state) {
            Ok(raw) => {
                if let Err(e) = std::fs::write(self.base_dir().join("state.json"), raw) {
                    eprintln!("[TokenBuddy] cannot write state.json: {e}");
                }
            }
            Err(e) => eprintln!("[TokenBuddy] cannot serialize state.json: {e}"),
        }
    }

    /// Per-collector presence, for the source-health panel and the first-run
    /// prompt. Pure filesystem checks — cheap enough to call on every load.
    pub fn source_status(&self) -> Vec<SourceHealth> {
        // issue #221:探针表与名册同族——#41 家族的清单又烂一处(mirasim/
        // gateway/catpaw 缺席)。catpaw 是云端源(#19),无本地路径,present
        // 如实 false;gateway 账本在 ~/.tokenbuddy 自己家。
        let probes: [(&str, &str, Option<PathBuf>); 21] = [
            ("claude", "Claude Code", claude::log_path()),
            ("codex", "Codex CLI", crate::codex::log_path()),
            ("gemini", "Gemini CLI", crate::gemini::log_path()),
            ("qwen", "Qwen Code", crate::qwen::log_path()),
            ("zcode", "ZCode", zcode::log_path()),
            ("qoder", "Qoder", qoder::log_path()),
            ("workbuddy", "WorkBuddy", workbuddy::log_path()),
            ("minimax", "MiniMax Code", minimax::log_path()),
            ("hermes", "Hermes Agent", hermes::log_path()),
            ("opencode", "OpenCode", opencode::log_path()),
            ("mimo", "Mimo", mimo::log_path()),
            ("pi", "Pi", pi::log_path()),
            (
                "cline",
                "Cline",
                crate::cline::log_path_for(crate::Source::Cline),
            ),
            (
                "roocode",
                "Roo Code",
                crate::cline::log_path_for(crate::Source::RooCode),
            ),
            (
                "kilo",
                "Kilo Code",
                crate::cline::log_path_for(crate::Source::Kilo),
            ),
            ("kimi", "Kimi CLI", kimi::log_path()),
            ("amp", "Amp", amp::log_path()),
            ("dsh", "DeepSeek Harness", dsh::log_path()),
            (
                "mirasim",
                "Mirasim",
                Some(
                    crate::mirasim::log_paths()
                        .first()
                        .cloned()
                        .unwrap_or_else(|| std::path::PathBuf::from(".mirasim/insights")),
                ),
            ),
            ("catpaw", "妙手 CatPaw(云端源)", None),
            #[cfg(feature = "gateway")]
            (
                "gateway",
                "Gateway",
                crate::gateway::log_paths().first().cloned(),
            ),
            #[cfg(not(feature = "gateway"))]
            ("gateway", "Gateway", None),
        ];
        probes
            .into_iter()
            .map(|(id, label, path)| SourceHealth {
                id: id.to_string(),
                label: label.to_string(),
                present: path.is_some(),
                path: path.map(|p| p.to_string_lossy().into_owned()),
            })
            .collect()
    }

    pub fn sync(&self) -> Result<SyncResult> {
        let result = sync_to_parquet(&self.parquet_path, false)?;
        self.write_state("incremental", &result);
        Ok(result)
    }

    /// Where this store's aggregate parquet lives (fleet push reads it).
    pub fn parquet_path(&self) -> &Path {
        &self.parquet_path
    }

    /// issue #102:账本 parquet 里**缺了哪些应有列**。老版本实例(如
    /// flip6 上的 0.4.1)会按自己的 13 列 schema 重写共享账本,把后加的
    /// request_count/project/sidechain/unsplit_tokens 整列抹掉——按值
    /// 查零(check ==0)看不到列级丢失,只有读 footer schema 才看得见。
    /// 空向量 = 健全;文件不存在/读不了也按健全处理(open 首轮自建)。
    /// 注意这是**活检查**:open 时的迁移会把降级愈合,启动即降级的形态
    /// 要看 [`Store::ledger_missing_at_open`](#110)。
    pub fn ledger_schema_missing(&self) -> Vec<String> {
        missing_expected_columns(&self.parquet_path)
    }

    /// issue #110:open 时(迁移补齐前)的缺列快照。`ledger_schema_missing`
    /// 是活检查,恒读「已愈合之后」的文件;这份快照才让「启动时账本就是
    /// 降级的」可见。
    pub fn ledger_missing_at_open(&self) -> &[String] {
        &self.opened_schema_missing
    }

    /// issue #110:本机请求数是否实为行数——与 Fleet 侧 #98 的
    /// `requests_are_row_counts` 同一个语义、同一条纪律。
    /// issue #144:只做**活检查**——open 快照曾作为第二来源取并,但那是
    /// 单向闩锁:启动时降级、随后账本自愈(迁移回填/sync_full 重推导出
    /// 正确 request_count)后,标志恒 true 而数字已是加权值,自相矛盾且与
    /// 同主机 Fleet 路径结论相反。「启动时曾降级」由
    /// [`Store::ledger_missing_at_open`] 与 [`Store::ledger_migrations`]
    /// 记录,不再绑架当前数字的可信度判断。
    pub fn requests_are_row_counts(&self) -> bool {
        // issue #174:#144 的纯活检查漏了「迁移回填」形态——回填行的
        // request_count=1 就是行数,列已在、活检查看不见。以持久化标志
        // 记忆,直到 sync_full 重推导解除;#144 的「外部自愈」形态(文件
        // 被正确实例重写)仍由活检查正确放行。
        if self
            .request_count_backfilled
            .load(std::sync::atomic::Ordering::Relaxed)
        {
            return true;
        }
        self.ledger_schema_missing()
            .iter()
            .any(|c| c == "request_count")
    }

    /// issue #110:迁移痕迹,事后可查(时间 + 补了哪些列 + bak 路径)。
    /// 从磁盘的 `data.parquet.bak-*` 重建,新→旧;保留上限由
    /// [`MIGRATION_BACKUP_KEEP`] 在 open 时执行,列表因此有界。
    pub fn ledger_migrations(&self) -> Vec<LedgerMigration> {
        let dir = match self.parquet_path.parent() {
            Some(d) => d,
            None => return Vec::new(),
        };
        let mut out: Vec<(i64, String, PathBuf)> = std::fs::read_dir(dir)
            .into_iter()
            .flatten()
            .filter_map(|e| e.ok())
            .filter_map(|e| {
                let name = e.file_name().to_string_lossy().into_owned();
                let stamp = name.strip_prefix("data.parquet.bak-")?.parse().ok()?;
                Some((stamp, name, e.path()))
            })
            .collect();
        // 文件名里的 epoch 秒定宽,字典序 == 时间序。
        out.sort_by_key(|b| std::cmp::Reverse(b.0));
        out.into_iter()
            .map(|(at, name, path)| LedgerMigration {
                at,
                // bak 读不出 footer(损坏/截断)时无法与「该时代健全」区分,
                // 如实给 null,不冒充「那次迁移什么都没补」。
                added_columns: missing_expected_columns_strict(&path),
                backup: name,
            })
            .collect()
    }

    /// 会话 → 工程(原始值),产物视图给收据行归因用(issue #59)。
    /// 语义见 [`session_projects_from`]。
    pub fn session_projects(&self, since: i64) -> std::collections::HashMap<String, String> {
        session_projects_from(&self.parquet_path, since)
    }

    /// Rebuild from the collectors only. Rows whose source log has since been
    /// rotated away cannot be re-derived, so this drops history by design —
    /// the previous file is kept as a timestamped snapshot to make that
    /// recoverable.
    /// The snapshot is restored if the rebuild fails. `data.parquet` has
    /// already been moved aside by then, so letting the error propagate would
    /// leave the store looking empty — and `record_count()` would report 0 —
    /// while the data is in fact sitting intact in the snapshot file.
    pub fn sync_full(&self) -> Result<SyncResult> {
        eprintln!("[TokenBuddy] sync_full: rebuilding from scratch...");
        let snapshot = self.snapshot_parquet()?;
        // Counted off the snapshot, which is the store exactly as it was a
        // moment ago — the only way the UI can tell the user that a rebuild
        // shrank their history instead of implying it grew.
        let previous_total = snapshot.as_ref().map(|p| parquet_row_count(p));
        match sync_to_parquet(&self.parquet_path, true) {
            Ok(mut result) => {
                result.previous_total = previous_total;
                let lost = previous_total
                    .map(|before| before.saturating_sub(result.total_after))
                    .unwrap_or(0);
                if lost > 0 {
                    eprintln!(
                        "[TokenBuddy] sync_full: {lost} row(s) could not be re-derived from \
                         surviving logs (snapshot kept for recovery)"
                    );
                }
                let kept = self.prune_snapshots(SNAPSHOT_KEEP)?;
                if kept > 0 {
                    eprintln!("[TokenBuddy] sync_full: pruned {kept} old snapshot(s)");
                }
                self.write_state("full", &result);
                Ok(result)
            }
            Err(e) => {
                if let Some(snap) = snapshot {
                    eprintln!(
                        "[TokenBuddy] sync_full failed ({e}); restoring {}",
                        snap.display()
                    );
                    if let Err(restore) = std::fs::rename(&snap, &self.parquet_path) {
                        eprintln!(
                            "[TokenBuddy] sync_full: restore failed, data is still at {}: {restore}",
                            snap.display()
                        );
                    }
                }
                Err(e)
            }
        }
    }

    /// Move the current `data.parquet` aside, returning where it went — or
    /// `None` when there was no file to preserve.
    fn snapshot_parquet(&self) -> Result<Option<PathBuf>> {
        if !self.parquet_path.exists() {
            return Ok(None);
        }
        let stamp = chrono::Local::now().format("%Y%m%d-%H%M%S");
        let name = format!("data.{}.snap.parquet", stamp);
        let dest = self.parquet_path.with_file_name(name);
        std::fs::rename(&self.parquet_path, &dest)?;
        eprintln!(
            "[TokenBuddy] sync_full: snapshot kept at {}",
            dest.display()
        );
        Ok(Some(dest))
    }

    /// Keep only the newest `keep` snapshots; returns how many were removed.
    fn prune_snapshots(&self, keep: usize) -> Result<usize> {
        let dir = self
            .parquet_path
            .parent()
            .map(|p| p.to_path_buf())
            .unwrap_or_else(|| PathBuf::from("."));
        let mut snaps: Vec<PathBuf> = std::fs::read_dir(&dir)?
            .filter_map(|e| e.ok().map(|e| e.path()))
            .filter(|p| {
                let n = p.file_name().and_then(|s| s.to_str()).unwrap_or("");
                n.starts_with("data.") && n.ends_with(".snap.parquet")
            })
            .collect();
        // Timestamped names sort lexicographically == chronologically.
        snaps.sort();
        let mut removed = 0usize;
        if snaps.len() > keep {
            for path in snaps.iter().take(snaps.len() - keep) {
                if std::fs::remove_file(path).is_ok() {
                    removed += 1;
                }
            }
        }
        Ok(removed)
    }

    pub fn query_summary(
        &self,
        source: Option<&str>,
        model: Option<&str>,
        date_start: Option<i64>,
        date_end: Option<i64>,
    ) -> Result<Summary> {
        let date_end = bounded_de(date_end);
        let mut summary = if !self.parquet_path.exists() {
            empty_summary()
        } else {
            let batches = rust_read_agg_columns(&self.parquet_path)?;
            rust_compute_summary(&batches, source, model, date_start, date_end)?
        };
        // issue #110:本机读路径自报「requests 是行数」——与 Fleet 侧
        // by_host[].requests_are_row_counts(#98)对称。token 数不受影响,
        // 错的只是把聚合行数当成了请求次数,必须让消费方看得见。
        summary.requests_are_row_counts = self.requests_are_row_counts();
        Ok(summary)
    }

    /// 账本最早一笔的时间戳;空账本给 None。复盘回填(issue #77)拿它当
    /// 下界:早于第一笔数据的封口周期不可能有内容,不为其空转渲染。
    pub fn query_first_ts(&self) -> Result<Option<i64>> {
        if !self.parquet_path.exists() {
            return Ok(None);
        }
        let batches = rust_read_agg_columns(&self.parquet_path)?;
        let mut first: Option<i64> = None;
        for batch in &batches {
            let n = batch.num_rows();
            for i in 0..n {
                let ts = col_i64(batch, "timestamp", i);
                if first.map(|f| ts < f).unwrap_or(true) {
                    first = Some(ts);
                }
            }
        }
        Ok(first)
    }

    /// `pad_daily`: 该窗口是否承诺「精确 N 个中国自然日」(#35)——安静日以
    /// 空桶出现。只有 timeRange=Nd 派生的日历窗口（REST timeline、digest
    /// 本期窗口）与 MCP 的 days 窗口置 true；`all` 与显式 start/end 的调用方
    /// 保持稀疏有数据形态。
    /// #111:补零判据**不能**再挂在 `date_end.is_none()` 上——#108 给有界
    /// 窗口补了上界(封到当下)之后,那个旧闸门在 REST 路径恒为假,补零整条
    /// 路径被静默关掉(30d→27 桶)。上界照留:补零封顶在
    /// `min(今天, date_end 前一秒所在日)`,未来桶不补。
    pub fn query_timeline(
        &self,
        mode: TimelineMode,
        source: Option<&str>,
        model: Option<&str>,
        date_start: Option<i64>,
        date_end: Option<i64>,
        pad_daily: bool,
    ) -> Result<Vec<TimelineBucket>> {
        let date_end = bounded_de(date_end);
        let buckets = if !self.parquet_path.exists() {
            vec![]
        } else {
            let batches = rust_read_agg_columns(&self.parquet_path)?;
            rust_compute_timeline(
                &batches, mode, source, model, date_start, date_end, pad_daily,
            )?
        };
        Ok(buckets)
    }

    /// Aggregate metrics (cache hit rate, avg duration, TTFT, output/input
    /// ratio, average tokens per request) for each source plus combined totals.
    pub fn query_metrics(
        &self,
        source: Option<&str>,
        model: Option<&str>,
        date_start: Option<i64>,
        date_end: Option<i64>,
    ) -> Result<Metrics> {
        let date_end = bounded_de(date_end);
        // Latency and cache metrics need per-row percentiles, so this scans the
        // parquet directly instead of going through SQL.
        let batches = rust_read_agg_columns(&self.parquet_path)?;
        let mut metrics = rust_compute_metrics(&batches, source, model, date_start, date_end)?;
        // issue #157:#98 的降级信号只接了 summary 族,metrics 的
        // avg_*_per_req 除以同一不可信分母却无任何提示。
        let flag = self.requests_are_row_counts();
        metrics.totals.requests_are_row_counts = flag;
        // issue #165:by_source 行同字段——单文件全源同值,消费方按行读也可见。
        for row in &mut metrics.by_source {
            row.requests_are_row_counts = flag;
        }
        Ok(metrics)
    }

    /// Deep-analysis panels: hour-of-day rhythm, daily cache efficiency,
    /// top sessions and the context-window fill trend. One pass over the
    /// parquet; `session_limit` caps the session leaderboard (default 20).
    /// After the parquet pass, Qoder runtime-log counts (prompts / turns /
    /// tool calls) are merged into its sessions, and sessions that exist
    /// only in the runtime log — BYOK, billed by nobody — are appended so
    /// they stay visible instead of vanishing for having no billable row.
    pub fn query_insights(
        &self,
        source: Option<&str>,
        model: Option<&str>,
        date_start: Option<i64>,
        date_end: Option<i64>,
        session_limit: usize,
    ) -> Result<Insights> {
        let date_end = bounded_de(date_end);
        let batches = rust_read_with_sessions(&self.parquet_path)?;
        let mut insights = rust_compute_insights(&batches, source, model, date_start, date_end)?;
        // issue #188:requests 分母的降级信号
        insights.requests_are_row_counts = self.requests_are_row_counts();

        let runtime = crate::qoder::runtime_session_counts();
        let qoder_filtered = source.is_some_and(|s| s != "qoder");
        if !runtime.is_empty() {
            for row in insights.sessions.iter_mut() {
                if row.source == "qoder" {
                    if let Some(&(responses, prompts, turns, tools)) =
                        runtime.get(row.session_id.as_str())
                    {
                        // Runtime responses also count sidechain subagent
                        // calls, so the billable `requests` figure from the
                        // parquet stays authoritative when both exist.
                        let _ = responses;
                        row.user_prompts = Some(prompts);
                        row.turns = Some(turns);
                        row.tool_calls = Some(tools);
                    }
                }
            }
            if !qoder_filtered {
                for (sid, &(responses, prompts, turns, tools)) in runtime.iter() {
                    if insights
                        .sessions
                        .iter()
                        .any(|s| s.source == "qoder" && s.session_id == *sid)
                    {
                        continue;
                    }
                    if responses == 0 && prompts == 0 && turns == 0 && tools == 0 {
                        continue;
                    }
                    insights.sessions.push(SessionRow {
                        archetype: "单发".to_string(),
                        source: "qoder".to_string(),
                        session_id: sid.clone(),
                        requests: responses,
                        input_tokens: 0,
                        output_tokens: 0,
                        cache_read_tokens: 0,
                        cache_creation_tokens: 0,
                        total_tokens: 0,
                        credits: 0.0,
                        avg_context_ratio: None,
                        first_ts: 0,
                        last_ts: 0,
                        user_prompts: Some(prompts),
                        turns: Some(turns),
                        tool_calls: Some(tools),
                        from_runtime: true,
                        // Runtime-log rows carry no token counts at all, so
                        // there is no output to divide and no span to divide
                        // it by.
                        output_tok_per_s: None,
                        speed_requests: 0,
                    });
                }
                insights.sessions.sort_by(|a, b| {
                    b.total_tokens
                        .cmp(&a.total_tokens)
                        .then(b.credits.total_cmp(&a.credits))
                        .then(b.tool_calls.unwrap_or(0).cmp(&a.tool_calls.unwrap_or(0)))
                        .then(a.source.cmp(&b.source))
                        .then(a.session_id.cmp(&b.session_id))
                });
            }
        }
        // The compute pass deliberately leaves the list untruncated so the
        // runtime merge can reorder it; the cap applies to the final result
        // whichever branch ran.
        insights.sessions.truncate(session_limit.max(1));
        Ok(insights)
    }

    /// Heatmap of model × source or model × day, configurable metric.
    /// `metric` ∈ { "total_tokens", "requests", "avg_duration_ms" }.
    /// `mode` ∈ { "model_x_source", "model_x_day" }.
    pub fn query_heatmap(
        &self,
        mode: &str,
        metric: &str,
        source: Option<&str>,
        model: Option<&str>,
        date_start: Option<i64>,
        date_end: Option<i64>,
    ) -> Result<Heatmap> {
        let date_end = bounded_de(date_end);
        let batches = rust_read_agg_columns(&self.parquet_path)?;
        rust_compute_heatmap(&batches, mode, metric, source, model, date_start, date_end)
    }

    /// Per-model comparison report: volume, latency percentiles, throughput
    /// and cache efficiency for every model in the filter window.
    /// Aggregates in memory for the same reason as
    /// `query_metrics`: the per-row percentiles are cheaper than SQL.
    /// R8: subscription-window facts from local rows only. Reads
    /// (timestamp, four token columns) for the last 28 days and segments
    /// them into 5h windows. See [`WindowsFacts`].
    pub fn query_windows(&self) -> Result<WindowsFacts> {
        self.query_windows_for(None)
    }

    /// Same 5h-window facts, restricted to one `source`. The gateway panel
    /// needs "how much did *the gateway* burn in the open window" — the window
    /// maths must stay identical to the global one or the two panels would
    /// disagree about what a window is, so this filters rows and defers to
    /// the same code path rather than re-deriving segments.
    pub fn query_windows_for(&self, source: Option<&str>) -> Result<WindowsFacts> {
        const HISTORY: i64 = WINDOW_HISTORY_DAYS * 86_400;
        // issue #225:降级标志从 store 统一取,空账本同语义。
        let flag = self.requests_are_row_counts();
        let empty = || WindowsFacts {
            data_now: 0,
            open_window: None,
            week_tokens: 0,
            week_requests: 0,
            p90_5h_tokens: 0,
            max_5h_tokens: 0,
            p90_ratio: None,
            hours_to_p90: None,
            requests_are_row_counts: flag,
        };
        if !self.parquet_path.exists() {
            return Ok(empty());
        }
        let batches = rust_read_agg_columns(&self.parquet_path)?;
        // issue #115:行带请求权重 (ts, tokens, requests)——与 #99 修 token
        // 维度同一条裸列通路,请求维度此前只数行,week_requests 与加权
        // 口径差 50×。缺 request_count 列(老 schema)按 1 兜底=行数语义,
        // 与 row_requests/#74 约定一致。
        let mut rows: Vec<(i64, u64, u64)> = Vec::new();
        for b in &batches {
            let ts = b
                .column(b.schema().index_of("timestamp")?)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("timestamp is i64");
            // Only pay for the source column when a filter is actually asked for.
            let src = source.map(|_| {
                b.column(b.schema().index_of("source").expect("source column"))
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .expect("source is string")
            });
            let inp = int_col_named(b, "input_tokens")?;
            let out = int_col_named(b, "output_tokens")?;
            let cr = int_col_named(b, "cache_read_tokens")?;
            let cw = int_col_named(b, "cache_creation_tokens")?;
            for i in 0..b.num_rows() {
                if let (Some(want), Some(col)) = (source, src) {
                    if col.value(i) != want {
                        continue;
                    }
                }
                // issue #99:五列之和——这条通路读 parquet 裸列、不经 SourceRow,
                // #97 的 source_row_total() 收口覆盖不到;unsplit 走 col_i64,
                // 老账本缺列按 0(int_col_named 对缺列会报错)。
                let t = inp.value(i).max(0) as u64
                    + out.value(i).max(0) as u64
                    + cr.value(i).max(0) as u64
                    + cw.value(i).max(0) as u64
                    + col_i64(b, "unsplit_tokens", i).max(0) as u64;
                let req = row_requests(b, i);
                rows.push((ts.value(i), t, req));
            }
        }
        if rows.is_empty() {
            return Ok(empty());
        }
        // issue #108:#104 把未来日期的行(锚到该日 CN 00:00)放回账本后,
        // 分段前必须先剔掉未来行——否则 segment_windows 产出「还没开始」的
        // 窗口,open 判据 start + WINDOW_SECS > now 对未来 start 恒真,
        // 它顶着 open_window 之名把 hours_to_p90 推成负数。
        let now_cap = crate::now_ts();
        rows.retain(|(ts, _, _)| *ts <= now_cap);
        if rows.is_empty() {
            return Ok(empty());
        }
        rows.sort_by_key(|(ts, _, _)| *ts);
        // issue #101:钳到墙钟——账本里若混入未来行(写侧曾由 catpaw 正午锚
        // 产生),它不该把 data_now/滚动窗锚点推到未来,把真实历史挤出窗口。
        let data_now = rows.last().map(|(ts, _, _)| *ts).unwrap_or(0);
        let horizon = data_now - HISTORY;

        let windows = segment_windows(&rows);
        let recent: Vec<(i64, u64, u64)> = windows
            .iter()
            .copied()
            .filter(|(start, _, _)| *start >= horizon)
            .collect();

        // Trailing week = requests in [data_now - 168h, data_now].
        let week_start = data_now - 168 * 3600;
        let week: (u64, u64) = rows
            .iter()
            .filter(|(ts, _, _)| *ts >= week_start)
            .fold((0, 0), |(t, c), (_, tok, r)| (t + tok, c + r));

        // issue #93:「开放窗口」必须真的开着——锚点是最后一条数据的时间戳,
        // 数据停更 19 小时后 recent.last() 仍是一个早已过期的窗口,却顶着
        // open_window 之名产出误导性的 hours_to_p90。过期即 None。
        let now = crate::now_ts();
        let open = recent
            .last()
            .copied()
            .filter(|(start, _, _)| start + WINDOW_SECS > now);
        let open_window = open.map(|(start, tokens, requests)| {
            // Issue #33: tokens averaged over the *full* 5h window, not over
            // the seconds elapsed so far — a window that opened seconds ago
            // with one large burst divided by a 3s denominator and reported a
            // burn rate 6000x reality, dragging hours_to_p90 with it. The
            // full-window average is deterministic and recomputable from
            // (window_tokens, window_end - window_start).
            let hours = WINDOW_SECS as f64 / 3600.0;
            WindowFact {
                window_start: start,
                window_end: start + WINDOW_SECS,
                window_tokens: tokens,
                window_requests: requests,
                burn_per_hour: tokens as f64 / hours,
                requests_are_row_counts: flag,
            }
        });

        let mut sums: Vec<u64> = recent.iter().map(|(_, t, _)| *t).collect();
        let p90 = percentile90(&mut sums);
        let max = sums.last().copied().unwrap_or(0);
        let (p90_ratio, hours_to_p90) = match (&open_window, p90) {
            (Some(w), p) if p > 0 => {
                let ratio = Some(w.window_tokens as f64 / p as f64);
                let hours = if w.burn_per_hour > 0.0 {
                    Some((p as f64 - w.window_tokens as f64) / w.burn_per_hour)
                } else {
                    None
                };
                (ratio, hours)
            }
            (Some(_), 0) => (None, None),
            _ => (None, None),
        };

        Ok(WindowsFacts {
            data_now,
            open_window,
            week_tokens: week.0,
            week_requests: week.1,
            requests_are_row_counts: flag,
            p90_5h_tokens: p90,
            max_5h_tokens: max,
            p90_ratio,
            hours_to_p90,
        })
    }

    /// R11: audit the last 56 days for daily usage anomalies. Days are
    /// bucketed on China-local midnight (the same labels the dashboard uses).
    ///
    /// issue #28:窗口按日历补零(没记录 = 0,不是「这天不存在」),所以
    /// checked_days 就是完整的 56 减去未闭合的今天;今天只汇报不判定——
    /// 半天量对整日基线,要么偏「低于基线」漏报,要么被 MAD 放大成误报。
    pub fn query_anomalies(&self) -> Result<AnomalyReport> {
        let mut report = if !self.parquet_path.exists() {
            AnomalyReport::default()
        } else {
            let batches = rust_read_agg_columns(&self.parquet_path)?;
            let horizon = crate::cn_midnight(ANOMALY_HISTORY_DAYS as i64);
            let mut by_day: std::collections::BTreeMap<String, u64> =
                std::collections::BTreeMap::new();
            for b in &batches {
                let ts = b
                    .column(b.schema().index_of("timestamp")?)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .expect("timestamp is i64");
                let inp = int_col_named(b, "input_tokens")?;
                let out = int_col_named(b, "output_tokens")?;
                let cr = int_col_named(b, "cache_read_tokens")?;
                let cw = int_col_named(b, "cache_creation_tokens")?;
                for i in 0..b.num_rows() {
                    let t = ts.value(i);
                    if t < horizon {
                        continue;
                    }
                    // issue #97:五列之和(unsplit 走 col_i64,老账本缺列按 0)。
                    *by_day.entry(crate::cn_day_label(t)).or_insert(0) += (inp.value(i).max(0)
                        + out.value(i).max(0)
                        + cr.value(i).max(0)
                        + cw.value(i).max(0)
                        + col_i64(b, "unsplit_tokens", i).max(0))
                        as u64;
                }
            }
            // 补零成完整日历:静默日(0)是基线的一部分,缺了它 MAD 会被
            // 少数活跃日抬高,低活跃日反而测不出异常。
            let today_label = crate::cn_day_label(crate::now_ts());
            let today_tokens = by_day.get(&today_label).copied().unwrap_or(0);
            let mut days: Vec<(String, u64)> = Vec::with_capacity(ANOMALY_HISTORY_DAYS);
            for d in 0..ANOMALY_HISTORY_DAYS {
                let label = crate::cn_day_label(crate::cn_midnight(
                    ANOMALY_HISTORY_DAYS as i64 - d as i64 - 1,
                ));
                if label == today_label {
                    continue; // 未闭合,不参与判定
                }
                let tokens = by_day.get(&label).copied().unwrap_or(0);
                days.push((label, tokens));
            }
            let mut r = detect_daily_anomalies(&days);
            r.today_excluded = true;
            r.today_tokens = today_tokens;
            // issue #71:今天追加进判定窗跑同一判据——今天的基线只来自更早
            // 的同星期样本,追加不影响 flagged 里其它天的判定。
            let mut with_today = days.clone();
            with_today.push((today_label.clone(), today_tokens));
            r.today_flagged = detect_daily_anomalies(&with_today)
                .flagged
                .into_iter()
                .find(|d| d.date == today_label);
            r.today = today_label;
            r
        };
        report.window_days = ANOMALY_HISTORY_DAYS;
        Ok(report)
    }

    /// R14: project × model attribution grid. Only rows whose source log
    /// named a project appear; the caller decides how to present the blank
    /// slice. Sorted by tokens descending.
    pub fn query_pivot(&self, date_start: Option<i64>, date_end: Option<i64>) -> Result<Pivot> {
        let date_end = bounded_de(date_end);
        let mut grid: std::collections::HashMap<(String, String), (u64, u64)> =
            std::collections::HashMap::new();
        if self.parquet_path.exists() {
            let batches = rust_read_agg_columns(&self.parquet_path)?;
            for b in &batches {
                let ts = b
                    .column(b.schema().index_of("timestamp")?)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .expect("timestamp is i64");
                let proj = opt_string_col(b, "project")?;
                let model = b
                    .column(b.schema().index_of("model")?)
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .expect("model is utf8");
                let inp = int_col_named(b, "input_tokens")?;
                let out = int_col_named(b, "output_tokens")?;
                let cr = int_col_named(b, "cache_read_tokens")?;
                let cw = int_col_named(b, "cache_creation_tokens")?;
                for i in 0..b.num_rows() {
                    if let Some(s) = date_start {
                        if ts.value(i) < s {
                            continue;
                        }
                    }
                    if let Some(e) = date_end {
                        if ts.value(i) >= e {
                            continue;
                        }
                    }
                    // issue #67：缺 project 列的账本按「无标签」逐行降级。
                    let project = match proj {
                        Some(a) if !a.is_null(i) => a.value(i),
                        _ => "",
                    };
                    if project.is_empty() {
                        continue;
                    }
                    // issue #97:含 unsplit(catpaw 行 project 为空仍会被上面的
                    // 空工程跳过——pivot 是工程维度网格,无工程无处安放)。
                    let tokens = (inp.value(i).max(0)
                        + out.value(i).max(0)
                        + cr.value(i).max(0)
                        + cw.value(i).max(0)
                        + col_i64(b, "unsplit_tokens", i).max(0))
                        as u64;
                    let e = grid
                        .entry((project.to_string(), model.value(i).to_string()))
                        .or_insert((0, 0));
                    e.0 += tokens;
                    e.1 += 1;
                }
            }
        }
        let mut rows: Vec<PivotRow> = grid
            .into_iter()
            .map(|((project, model), (tokens, requests))| PivotRow {
                project,
                model,
                tokens,
                requests,
            })
            .collect();
        rows.sort_by_key(|r| std::cmp::Reverse(r.tokens));
        Ok(Pivot { rows })
    }

    /// R39 — active time (投入时长): how long you were actually *with* the
    /// agents, derived from request timestamps alone — no new collection, no
    /// clocks of our own. A burst opens at a request and stays open while
    /// gaps stay ≤ `ACTIVE_BURST_GAP_SECS` (WakaTime's heartbeat-timeout
    /// convention); its span is last-minus-first. Honesty note: the
    /// per-source / per-project splits segment each key independently, so
    /// two agents running in parallel are each counted their own span — the
    /// day total is what the merged timeline says, and it is the only number
    /// claimed to be "wall time".
    pub fn query_active_time(
        &self,
        date_start: Option<i64>,
        date_end: Option<i64>,
    ) -> Result<ActiveTime> {
        let date_end = bounded_de(date_end);
        let mut rows: Vec<(i64, String, String)> = Vec::new();
        if self.parquet_path.exists() {
            let batches = rust_read_agg_columns(&self.parquet_path)?;
            for b in &batches {
                let ts = b
                    .column(b.schema().index_of("timestamp")?)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .expect("timestamp is i64");
                let src = b
                    .column(b.schema().index_of("source")?)
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .expect("source is utf8");
                let proj = opt_string_col(b, "project")?;
                for i in 0..b.num_rows() {
                    let t = ts.value(i);
                    if let Some(s) = date_start {
                        if t < s {
                            continue;
                        }
                    }
                    if let Some(e) = date_end {
                        if t > e {
                            continue;
                        }
                    }
                    // issue #67：同 pivot，缺列逐行降级为空标签。
                    let project = match proj {
                        Some(a) if !a.is_null(i) => a.value(i).to_string(),
                        _ => String::new(),
                    };
                    rows.push((t, src.value(i).to_string(), project));
                }
            }
        }
        rows.sort_by_key(|(t, _, _)| *t);

        // Merged-timeline bursts → per-day wall time.
        let mut days: std::collections::BTreeMap<String, (u64, u32)> =
            std::collections::BTreeMap::new();
        let mut burst: Option<(i64, i64)> = None; // (first, last)
        for &(t, _, _) in &rows {
            match burst {
                Some((first, last)) if t - last <= ACTIVE_BURST_GAP_SECS => {
                    burst = Some((first, t));
                }
                Some((first, last)) => {
                    let e = days.entry(crate::cn_day_label(first)).or_insert((0, 0));
                    e.0 += (last - first) as u64;
                    e.1 += 1;
                    burst = Some((t, t));
                }
                None => burst = Some((t, t)),
            }
        }
        if let Some((first, last)) = burst {
            let e = days.entry(crate::cn_day_label(first)).or_insert((0, 0));
            e.0 += (last - first) as u64;
            e.1 += 1;
        }

        // Per-key splits: same segmentation, computed independently per key.
        let split = |pick: fn(&(i64, String, String)) -> &str| -> Vec<ActiveSlice> {
            let mut keys: std::collections::BTreeMap<&str, (u64, u32)> =
                std::collections::BTreeMap::new();
            let mut per_key: std::collections::BTreeMap<&str, Option<(i64, i64)>> =
                std::collections::BTreeMap::new();
            for r in &rows {
                let k: &str = pick(r);
                let b = per_key.entry(k).or_insert(None);
                match *b {
                    Some((f, l)) if r.0 - l <= ACTIVE_BURST_GAP_SECS => *b = Some((f, r.0)),
                    Some((f, l)) => {
                        let e = keys.entry(k).or_insert((0, 0));
                        e.0 += (l - f) as u64;
                        e.1 += 1;
                        *b = Some((r.0, r.0));
                    }
                    None => *b = Some((r.0, r.0)),
                }
            }
            for (k, b) in &per_key {
                if let Some((f, l)) = b {
                    let e = keys.entry(k).or_insert((0, 0));
                    e.0 += (l - f) as u64;
                    e.1 += 1;
                }
            }
            keys.into_iter()
                .map(|(key, (active_secs, bursts))| ActiveSlice {
                    key: if key.is_empty() {
                        "—".into()
                    } else {
                        key.to_string()
                    },
                    active_secs,
                    bursts,
                })
                .filter(|s| s.active_secs > 0)
                .collect()
        };

        let by_source = split(|r| &r.1);
        let by_project = split(|r| &r.2);
        let wall_total: u64 = days.values().map(|(s, _)| *s).sum();
        let source_sum: u64 = by_source.iter().map(|s| s.active_secs).sum();
        let overlap_secs = source_sum.saturating_sub(wall_total);
        let unattributed = by_project
            .iter()
            .filter(|s| s.key == "—")
            .map(|s| s.active_secs)
            .sum::<u64>();
        let unattributed_pct = if wall_total > 0 {
            Some(unattributed as f64 / wall_total as f64 * 100.0)
        } else {
            None
        };
        // Issue #40: a 100% unattributed window means the sources carry no
        // project hints at all — say so instead of leaving a panel that looks
        // broken. The upstream (Hermes chat/cron) not writing cwd is a data
        // gap, not a statistics failure.
        let attribution_note = if unattributed_pct == Some(100.0) {
            Some(
                "本机所有会话均无项目线索(来源日志的 cwd/project 字段为空)——这不是统计错误;归因只能等上游补写 cwd".to_string(),
            )
        } else {
            None
        };
        Ok(ActiveTime {
            days: {
                // issue #207:日轴补零——#148 的同一契约,heatmap/insights 两
                // 个兄弟端点曾因「只回有流量的日」按位置 join 错位、日均被
                // 高估;本端点 days=365 只回 80 桶、首桶比 window_start 晚
                // 217 天,同一病。窗口内每个 CN 自然日占一桶,静默日 = 0。
                let mut by_day = days;
                for label in cn_day_series(
                    date_start.unwrap_or_else(|| crate::cn_midnight(6)),
                    date_end.unwrap_or_else(crate::now_ts),
                ) {
                    by_day.entry(label).or_insert((0, 0));
                }
                by_day
                    .into_iter()
                    .map(|(day, (active_secs, bursts))| ActiveDay {
                        day,
                        active_secs,
                        bursts,
                    })
                    .collect()
            },
            by_source,
            by_project,
            burst_gap_secs: ACTIVE_BURST_GAP_SECS,
            overlap_secs,
            unattributed_pct,
            attribution_note,
        })
    }

    /// R47 — context health: the newest context-fill reading per source.
    /// Averages hide the present: an agent at 82% of its window needs a
    /// warning now, not the week's mean. Zero-ratio rows (not reported)
    /// never participate.
    pub fn query_context_latest(&self) -> Result<Vec<ContextLatest>> {
        let mut best: std::collections::BTreeMap<String, ContextLatest> =
            std::collections::BTreeMap::new();
        if self.parquet_path.exists() {
            let batches = rust_read_agg_columns(&self.parquet_path)?;
            for b in &batches {
                let ts = b
                    .column(b.schema().index_of("timestamp")?)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .expect("timestamp is i64");
                let src = b
                    .column(b.schema().index_of("source")?)
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .expect("source is utf8");
                let mdl = b
                    .column(b.schema().index_of("model")?)
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .expect("model is utf8");
                let ratio = b
                    .column(b.schema().index_of("context_ratio")?)
                    .as_any()
                    .downcast_ref::<Float64Array>()
                    .expect("context_ratio is f64");
                for i in 0..b.num_rows() {
                    let r = ratio.value(i);
                    if r <= 0.0 {
                        continue;
                    }
                    let source = src.value(i).to_string();
                    let t = ts.value(i);
                    let replace = match best.get(&source) {
                        Some(cur) => t > cur.ts,
                        None => true,
                    };
                    if replace {
                        best.insert(
                            source,
                            ContextLatest {
                                source: src.value(i).to_string(),
                                model: mdl.value(i).to_string(),
                                ratio: r.clamp(0.0, 1.0),
                                ts: t,
                            },
                        );
                    }
                }
            }
        }
        Ok(best.into_values().collect())
    }

    /// R69 — week-end forecast (周终外推): where the *calendar* week
    /// (Monday..Sunday, CN) lands if the rest of the week keeps a given
    /// pace. Two honest frames, both labeled: the prior-28-day median
    /// daily (your own rhythm, the P90 family) and the current week's
    /// actual daily average so far. Pure arithmetic over daily sums — no
    /// model, no invented clocks, no official-quota claims.
    pub fn query_week_forecast(&self) -> Result<WeekForecast> {
        let week_start = crate::cn_midnight(0) - cn_weekday_offset(crate::now_ts()) * 86_400;
        let days_elapsed = cn_weekday_offset(crate::now_ts()) + 1; // Mon=1..Sun=7

        let mut daily: std::collections::BTreeMap<String, u64> = std::collections::BTreeMap::new();
        let mut week_so_far: u64 = 0;
        if self.parquet_path.exists() {
            let batches = rust_read_agg_columns(&self.parquet_path)?;
            for b in &batches {
                let ts = b
                    .column(b.schema().index_of("timestamp")?)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .expect("timestamp is i64");
                let inp = int_col_named(b, "input_tokens")?;
                let out = int_col_named(b, "output_tokens")?;
                let cr = int_col_named(b, "cache_read_tokens")?;
                let cw = int_col_named(b, "cache_creation_tokens")?;
                for i in 0..b.num_rows() {
                    let t = ts.value(i);
                    if t < week_start - 28 * 86_400 {
                        continue;
                    }
                    // issue #97:含 unsplit(col_i64 对老账本缺列按 0)。
                    let total = (inp.value(i)
                        + out.value(i)
                        + cr.value(i)
                        + cw.value(i)
                        + col_i64(b, "unsplit_tokens", i).max(0))
                        as u64;
                    if total == 0 {
                        continue;
                    }
                    let day = crate::cn_day_label(t);
                    *daily.entry(day).or_insert(0) += total;
                    // issue #112:「本周至今」的上界——未来行的 ts(写侧 #104
                    // 允许)也 >= week_start,不封会把还没发生的账推进外推。
                    if t >= week_start && t <= crate::now_ts() {
                        week_so_far += total;
                    }
                }
            }
        }

        // 前 28 天(不含本周)的中位日用量——P90 家族的稳健统计。
        // 安静日=0,是事实不是缺口。
        // Issue #45: quiet days ARE data — the documented contract is "安静日=0,
        // 是事实不是缺口", so a day with no ledger entry enters the median as 0
        // instead of being dropped (filter_map shrank the sample to only the
        // days that happened to have traffic).
        let prior: Vec<u64> = (1..=28)
            .map(|i| {
                daily
                    .get(&crate::cn_day_label(week_start - i as i64 * 86_400))
                    .copied()
                    .unwrap_or(0)
            })
            .collect();
        let prior_median = median_u64(&prior);

        let days_left = 7 - days_elapsed;
        // 两种口径:自己的节奏(前 28 天中位)vs 本期实际日均。
        let projected_own_rhythm = week_so_far + prior_median * days_left as u64;
        let actual_daily = if days_elapsed > 1 {
            week_so_far / days_elapsed as u64
        } else {
            week_so_far
        };
        let projected_actual = week_so_far + actual_daily * days_left as u64;

        Ok(WeekForecast {
            week_start,
            days_elapsed,
            week_so_far,
            prior_28d_median_daily: prior_median,
            projected_own_rhythm,
            projected_actual,
            days_left,
        })
    }

    pub fn query_models(
        &self,
        source: Option<&str>,
        model: Option<&str>,
        date_start: Option<i64>,
        date_end: Option<i64>,
    ) -> Result<ModelComparison> {
        let date_end = bounded_de(date_end);
        let batches = rust_read_agg_columns(&self.parquet_path)?;
        let mut cmp = rust_compute_models(&batches, source, model, date_start, date_end)?;
        // issue #184:models 族补降级标志(summary/#98 同族)
        cmp.requests_are_row_counts = self.requests_are_row_counts();
        Ok(cmp)
    }

    /// Hosts with locally pulled fleet data, sorted for a stable UI order.
    pub fn fleet_hosts(&self) -> Vec<String> {
        fleet_paths().into_iter().map(|(h, _)| h).collect()
    }

    /// Fleet-wide totals plus per-host rows and the host × source matrix.
    /// The pulled parquets are read with the usual aggregation columns plus
    /// an in-memory `host` column, so the single-machine aggregators do all
    /// the arithmetic; a host filter just narrows which files are read.
    pub fn query_fleet_summary(
        &self,
        host: Option<&str>,
        source: Option<&str>,
        model: Option<&str>,
        date_start: Option<i64>,
        date_end: Option<i64>,
        exclude_hosts: &[String],
    ) -> Result<FleetSummary> {
        query_fleet_summary_in(
            &fleet_base(),
            host,
            source,
            model,
            date_start,
            date_end,
            exclude_hosts,
        )
    }

    /// Fleet-wide metrics keyed by host. Per host, the same aggregation as
    /// the local endpoint runs over that host's batches; the totals run
    /// over all of them combined.
    pub fn query_fleet_metrics(
        &self,
        host: Option<&str>,
        source: Option<&str>,
        model: Option<&str>,
        date_start: Option<i64>,
        date_end: Option<i64>,
        exclude_hosts: &[String],
    ) -> Result<FleetMetrics> {
        query_fleet_metrics_in(
            &fleet_base(),
            host,
            source,
            model,
            date_start,
            date_end,
            exclude_hosts,
        )
    }

    /// Fleet-wide per-model comparison; identical semantics to the local
    /// one, with the hosts that used each model attached.
    pub fn query_fleet_models(
        &self,
        host: Option<&str>,
        source: Option<&str>,
        model: Option<&str>,
        date_start: Option<i64>,
        date_end: Option<i64>,
        exclude_hosts: &[String],
    ) -> Result<ModelComparison> {
        let base = fleet_base();
        let date_end = bounded_de(date_end);
        let hosts = read_fleet_batches(&base, host, exclude_hosts)?;
        // issue #184:任一主机降级即整族标志为真(单文件模型行混着降级
        // 主机的行数与正常权重,无法逐行拆分)。
        let any_row_counts = hosts.iter().any(|h| h.requests_are_row_counts);
        let combined: Vec<RecordBatch> = hosts
            .iter()
            .flat_map(|h| h.batches.iter().cloned())
            .collect();
        let mut cmp = rust_compute_models(&combined, source, model, date_start, date_end)?;
        cmp.requests_are_row_counts = any_row_counts;
        Ok(cmp)
    }
}

/// issue #112/#113:上界是**查询层的属性**,不是参数解析层的——`date_end`
/// 缺省一律封到当下。#104 的写侧允许未来日期的行合法存在(catpaw 未来日锚
/// 该日 CN 00:00),但那不是「已发生的用量」,任何读路径都不得计入。#108 曾把
/// 闸门加在 filters_from 一个入口上,brief/forecast/CLI/MCP 等自造窗口的
/// 调用点(`query_*(..., Some(start), None)`)整批漏网(#112 实测 brief 与
/// summary 差 385×)。store 层统一兜底后,调用点写 None 也是封的;`all`
/// 路径随之与有界路径同口径,#113 的「window_end 盖墙钟而内容含未来行」
/// 的声明矛盾一并消解(with_window 的 unwrap_or(墙钟) 变成真话)。
fn bounded_de(date_end: Option<i64>) -> Option<i64> {
    Some(date_end.unwrap_or_else(crate::now_ts))
}

fn empty_summary() -> Summary {
    Summary {
        total_requests: 0,
        total_input_tokens: 0,
        total_output_tokens: 0,
        total_cache_read_tokens: 0,
        total_cache_creation_tokens: 0,
        total_unsplit_tokens: 0,
        total_tokens: 0,
        total_credits: 0.0,
        avg_context_ratio: None,
        subagent_tokens: 0,
        subagent_requests: 0,
        requests_are_row_counts: false,
        by_source: vec![],
        by_model: vec![],
    }
}

/// Rewrite `data.parquet` when it was written by an older schema so the
/// aggregators, which name every column, work before the next sync.
fn migrate_parquet_schema(path: &Path) -> Result<()> {
    if !path.exists() {
        return Ok(());
    }
    let want = parquet_schema();
    let batches = rust_read_parquet(path)?;
    let outdated = batches.iter().any(|b| {
        b.schema()
            .fields()
            .iter()
            .map(|f| f.name())
            .ne(want.fields().iter().map(|f| f.name()))
    });
    if !outdated {
        return Ok(());
    }
    eprintln!("[TokenBuddy] Migrating data.parquet to the current schema");
    // #74: 迁移是唯一会破坏性覆写账本的代码路径。覆写前在同目录留快照,
    // 命名沿用 data.parquet.bak-20261007-030826 的手工备份惯例。备份失败
    // 不硬着头皮覆写 —— 跳过迁移退回旧 schema(查询路径对缺列有兜底),
    // 但要把话说完,不能静默。
    let stamp = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    let backup = path.with_extension(format!("parquet.bak-{stamp}"));
    if let Err(e) = std::fs::copy(path, &backup) {
        eprintln!(
            "[TokenBuddy] schema migration skipped: backup to {} failed: {e}",
            backup.display()
        );
        return Ok(());
    }
    let aligned: Vec<RecordBatch> = batches
        .iter()
        .map(|b| align_batch(b, &want))
        .collect::<Result<_>>()?;
    write_parquet(path, &concat_batches(&want, &aligned)?)
}

/// issue #110:迁移备份 `.bak-*` 的保留上限。名字里的 epoch 秒定宽,
/// 字典序 == 时间序,删最旧即可。返回删除数(测试用)。
fn prune_migration_backups(path: &Path, keep: usize) -> Result<usize> {
    let dir = path
        .parent()
        .map(|p| p.to_path_buf())
        .unwrap_or_else(|| PathBuf::from("."));
    let mut baks: Vec<PathBuf> = std::fs::read_dir(&dir)?
        .filter_map(|e| e.ok().map(|e| e.path()))
        .filter(|p| {
            p.file_name()
                .and_then(|s| s.to_str())
                .map(|n| n.starts_with("data.parquet.bak-"))
                .unwrap_or(false)
        })
        .collect();
    baks.sort();
    let mut removed = 0usize;
    if baks.len() > keep {
        for p in baks.iter().take(baks.len() - keep) {
            if std::fs::remove_file(p).is_ok() {
                removed += 1;
            }
        }
    }
    Ok(removed)
}

fn get_store_dir() -> PathBuf {
    crate::data_dir()
}

// ============================================================
// Rust parquet store — pure Rust aggregation, no SQL engine
// ============================================================

fn rust_read_parquet(path: &Path) -> Result<Vec<RecordBatch>> {
    if !path.exists() {
        return Ok(vec![]);
    }
    let file = std::fs::File::open(path)?;
    let reader = ParquetRecordBatchReaderBuilder::try_new(file)?.build()?;
    let mut batches = Vec::new();
    for batch in reader {
        batches.push(batch?);
    }
    Ok(batches)
}

/// Read only the columns the in-memory aggregators consume. `session_id` and
/// `message_id` are by far the widest fields and nothing in metrics, heatmap or
/// model comparison reads them, so projecting them out is where the memory
/// actually goes — a date filter applied after the full read would not.
fn rust_read_agg_columns(path: &Path) -> Result<Vec<RecordBatch>> {
    if !path.exists() {
        return Ok(vec![]);
    }
    let file = std::fs::File::open(path)?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(file)?;
    let keep: Vec<usize> = builder
        .schema()
        .fields()
        .iter()
        .enumerate()
        .filter(|(_, f)| !matches!(f.name().as_str(), "session_id" | "message_id"))
        .map(|(i, _)| i)
        .collect();
    let mask = ProjectionMask::roots(builder.parquet_schema(), keep);
    let reader = builder.with_projection(mask).build()?;
    let mut batches = Vec::new();
    for batch in reader {
        batches.push(batch?);
    }
    Ok(batches)
}

/// Like [`rust_read_agg_columns`] but keeps `session_id` for the session
/// leaderboard; only `message_id` (the widest, still-unused column) is
/// projected out. Only the insights endpoint needs it.
fn rust_read_with_sessions(path: &Path) -> Result<Vec<RecordBatch>> {
    if !path.exists() {
        return Ok(vec![]);
    }
    let file = std::fs::File::open(path)?;
    let builder = ParquetRecordBatchReaderBuilder::try_new(file)?;
    let keep: Vec<usize> = builder
        .schema()
        .fields()
        .iter()
        .enumerate()
        .filter(|(_, f)| f.name() != "message_id")
        .map(|(i, _)| i)
        .collect();
    let mask = ProjectionMask::roots(builder.parquet_schema(), keep);
    let reader = builder.with_projection(mask).build()?;
    let mut batches = Vec::new();
    for batch in reader {
        batches.push(batch?);
    }
    Ok(batches)
}

/// issue #59 —— 「会话 → 工程」映射,产物视图给收据行归因的同一口 径来源。
///
/// data.parquet 的每行请求都带 `session_id` 与 `project`(R14,来源日志的
/// cwd / workspace);这里按会话折叠:一个会话多次请求报的 project 不同时,
/// 取**时间戳最新的非空值**(工具中途换目录以最新为准)。只在 `since` 之后
/// 的行里找,与产物窗口同界。投影只读三列;文件缺失/列缺失(旧 parquet)/
/// 打不开一律返回空映射——归因是增强不是前提,调用方必须能把空映射当
/// 「全部未归因」处理。
pub fn session_projects_from(path: &Path, since: i64) -> std::collections::HashMap<String, String> {
    use arrow::array::StringArray;
    let mut latest: std::collections::HashMap<String, (i64, String)> =
        std::collections::HashMap::new();
    let Ok(file) = std::fs::File::open(path) else {
        return Default::default();
    };
    let Ok(builder) = ParquetRecordBatchReaderBuilder::try_new(file) else {
        return Default::default();
    };
    let schema = builder.schema().clone();
    let (Ok(si), Ok(pi), Ok(ti)) = (
        schema.index_of("session_id"),
        schema.index_of("project"),
        schema.index_of("timestamp"),
    ) else {
        return Default::default();
    };
    let mask = ProjectionMask::roots(builder.parquet_schema(), [si, pi, ti]);
    let reader = match builder.with_projection(mask).build() {
        Ok(r) => r,
        Err(_) => return Default::default(),
    };
    for batch in reader {
        let Ok(batch) = batch else { continue };
        let (Some(sids), Some(projs)) = (
            batch.column_by_name("session_id"),
            batch.column_by_name("project"),
        ) else {
            continue;
        };
        let (Some(sids), Some(projs)) = (
            sids.as_any().downcast_ref::<StringArray>(),
            projs.as_any().downcast_ref::<StringArray>(),
        ) else {
            continue;
        };
        let tss = batch
            .column_by_name("timestamp")
            .and_then(|c| c.as_any().downcast_ref::<Int64Array>());
        for i in 0..batch.num_rows() {
            if sids.is_null(i) || projs.is_null(i) {
                continue;
            }
            let ts = tss.map_or(0, |a| if a.is_null(i) { 0 } else { a.value(i) });
            if ts < since {
                continue; // 窗口同界:since 之前的行不参与归因
            }
            let project = projs.value(i);
            if project.is_empty() {
                continue;
            }
            let sid = sids.value(i);
            match latest.get_mut(sid) {
                Some((best_ts, best)) => {
                    if ts >= *best_ts {
                        *best_ts = ts;
                        *best = project.to_string();
                    }
                }
                None => {
                    latest.insert(sid.to_string(), (ts, project.to_string()));
                }
            }
        }
    }
    latest.into_iter().map(|(k, (_, v))| (k, v)).collect()
}

fn rust_compute_insights(
    batches: &[RecordBatch],
    source_filter: Option<&str>,
    model_filter: Option<&str>,
    ds: Option<i64>,
    de: Option<i64>,
) -> Result<Insights> {
    #[derive(Default)]
    struct CacheAcc {
        inp: u64,
        cr: u64,
    }
    #[derive(Default)]
    struct FillAcc {
        sum: f64,
        n: u64,
    }
    #[derive(Default)]
    struct SessionAcc {
        requests: u64,
        inp: u64,
        out: u64,
        cr: u64,
        cw: u64,
        /// issue #19:没有拆分的 token 总量(妙手 CatPaw)。
        unsplit: u64,
        credits: f64,
        ratio_sum: f64,
        ratio_n: u64,
        first_ts: i64,
        last_ts: i64,
        /// Output tokens of the requests that reported a span. Kept apart
        /// from `out` because only these may enter the speed numerator — a
        /// request with no span has no decode window, so counting its output
        /// against someone else's window inflates the rate.
        speed_out: u64,
        /// Whole-request spans, over the requests that reported both ends.
        dur_sum: u128,
        ttft_sum: u128,
        /// Requests with a usable span, i.e. `duration > ttft`.
        speed_n: u64,
    }

    /// Shortest summed decode window that still yields a meaningful rate.
    ///
    /// A batched provider response delivers a whole message in one chunk, so
    /// its own decode window can be tens of milliseconds while the request
    /// took seconds. Summed across a session that is harmless; this floor is
    /// for the opposite case, a session whose entire decode window is under a
    /// second, where a couple of hundred tokens would otherwise report
    /// thousands of tok/s off a handful of roundings.
    const MIN_DECODE_WINDOW_MS: u128 = 1_000;

    /// A request's generation phase must be at least this fraction of the
    /// whole call for the call to have a measurable decode window at all.
    ///
    /// `ttft_ms` is "time to first token", and a provider that does not
    /// stream returns the first token at (or within milliseconds of) the end,
    /// leaving a near-zero window that was never real generation. Measured
    /// across the ledger: zcode sits at a median decode share of 0.77 and
    /// MiniMax at 0.54, while opencode sits at 0.018 with 23% of its rows
    /// under 50ms — its `streamed` timestamp tracks completion, not the first
    /// token, so its "speed" is an artifact. At 5% the healthy sources lose
    /// almost nothing and the unmeasurable ones drop out instead of
    /// reporting tens of thousands of tok/s.
    const MIN_DECODE_SHARE_PCT: u64 = 5;

    let mut rhythm = vec![
        HourBucket {
            hour: 0,
            tokens: 0,
            requests: 0
        };
        24
    ];
    // BTreeMap keeps both day series ordered by label without a sort pass.
    let mut cache_days: std::collections::BTreeMap<String, CacheAcc> = Default::default();
    let mut fill_days: std::collections::BTreeMap<String, FillAcc> = Default::default();
    let mut sessions: HashMap<(String, String), SessionAcc> = HashMap::new();
    let mut cache_served_total: u64 = 0;

    for batch in batches {
        let n = batch.num_rows();
        for i in 0..n {
            let src = col_str(batch, "source", i);
            let mdl = col_str(batch, "model", i);
            let ts = col_i64(batch, "timestamp", i);
            if !row_passes(src, mdl, ts, source_filter, model_filter, ds, de) {
                continue;
            }
            let inp = col_i64(batch, "input_tokens", i) as u64;
            let out = col_i64(batch, "output_tokens", i) as u64;
            let cr = col_i64(batch, "cache_read_tokens", i) as u64;
            let cw = col_i64(batch, "cache_creation_tokens", i) as u64;
            let unsplit = col_i64(batch, "unsplit_tokens", i) as u64;
            let credits = col_f64(batch, "credits", i);
            let ratio = col_f64(batch, "context_ratio", i);
            let total = inp + out + cr + cw + unsplit;

            // Hour-of-day in China time: the day boundary logic does not
            // matter here, only the local clock hour.
            let hour = (((ts + crate::CN_OFFSET_SECS).rem_euclid(86_400)) / 3_600) as usize;
            let reqc = row_requests(batch, i);
            rhythm[hour].tokens += total;
            rhythm[hour].requests += reqc;

            let day = crate::cn_day_label(ts);
            let c = cache_days.entry(day.clone()).or_default();
            c.inp += inp;
            c.cr += cr;
            cache_served_total += cr;

            if ratio > 0.0 {
                let f = fill_days.entry(day).or_default();
                f.sum += ratio;
                f.n += 1;
            }

            if let Some(sid) = batch
                .column_by_name("session_id")
                .and_then(|c| c.as_any().downcast_ref::<StringArray>())
                .filter(|a| !a.is_null(i))
                .map(|a| a.value(i))
            {
                if !sid.is_empty() {
                    let s = sessions
                        .entry((src.to_string(), sid.to_string()))
                        .or_default();
                    s.requests += reqc;
                    s.inp += inp;
                    s.out += out;
                    s.cr += cr;
                    s.cw += cw;
                    // issue #103:字段声明了却从未累加——按会话维度把妙手
                    // (unsplit-only)抹成 0,同一响应内 rhythm 却认了这笔账。
                    s.unsplit += unsplit;
                    s.credits += credits;
                    if ratio > 0.0 {
                        s.ratio_sum += ratio;
                        s.ratio_n += 1;
                    }
                    // Decode window = whole request minus the wait for the
                    // first token. Both ends must be present and ordered, and
                    // generation must be a real phase of the call, or the
                    // request simply does not count toward speed. Its output
                    // is summed alongside, so numerator and denominator
                    // always describe the same set of requests.
                    if let (Some(dur), Some(ttft)) = (
                        col_i64_opt(batch, "duration_ms", i),
                        col_i64_opt(batch, "ttft_ms", i),
                    ) {
                        if dur > ttft
                            && dur > 0
                            && (dur - ttft) as u64 * 100 >= dur as u64 * MIN_DECODE_SHARE_PCT
                        {
                            s.dur_sum += dur as u128;
                            s.ttft_sum += ttft as u128;
                            s.speed_out += out;
                            s.speed_n += 1;
                        }
                    }
                    if s.first_ts == 0 || ts < s.first_ts {
                        s.first_ts = ts;
                    }
                    if ts >= s.last_ts {
                        s.last_ts = ts;
                    }
                }
            }
        }
    }

    // The buckets were pre-allocated with hour=0; stamp the real hour in
    // (array index) so the serialized field is meaningful, not just position.
    for (i, b) in rhythm.iter_mut().enumerate() {
        b.hour = i as u32;
    }

    let mut session_rows: Vec<SessionRow> = sessions
        .into_iter()
        .map(|((source, session_id), s)| SessionRow {
            archetype: session_archetype(s.first_ts, s.last_ts, s.requests).to_string(),
            source,
            session_id,
            requests: s.requests,
            input_tokens: s.inp,
            output_tokens: s.out,
            cache_read_tokens: s.cr,
            cache_creation_tokens: s.cw,
            total_tokens: s.inp + s.out + s.cr + s.cw + s.unsplit,
            credits: s.credits,
            avg_context_ratio: if s.ratio_n == 0 {
                None
            } else {
                Some(s.ratio_sum / s.ratio_n as f64)
            },
            first_ts: s.first_ts,
            last_ts: s.last_ts,
            user_prompts: None,
            turns: None,
            tool_calls: None,
            from_runtime: false,
            output_tok_per_s: {
                let decode_ms = s.dur_sum.saturating_sub(s.ttft_sum);
                if s.speed_n > 0 && decode_ms >= MIN_DECODE_WINDOW_MS {
                    Some(s.speed_out as f64 / (decode_ms as f64 / 1_000.0))
                } else {
                    None
                }
            },
            speed_requests: s.speed_n,
        })
        .collect();
    // Credits break the token ties so masked sources (Qoder) still rank by
    // their real consumption instead of dropping to the bottom on 0 tokens;
    // tool activity is the last resort so BYOK sessions (no billing at all,
    // only runtime-log counts) sort above long-dead empty rows.
    session_rows.sort_by(|a, b| {
        b.total_tokens
            .cmp(&a.total_tokens)
            .then(b.credits.total_cmp(&a.credits))
            .then(b.tool_calls.unwrap_or(0).cmp(&a.tool_calls.unwrap_or(0)))
            .then(a.source.cmp(&b.source))
            .then(a.session_id.cmp(&b.session_id))
    });

    let mut cache_trend: Vec<CacheDay> = cache_days
        .into_iter()
        .map(|(label, a)| CacheDay {
            cache_hit_rate: if a.inp + a.cr > 0 {
                Some(a.cr as f64 / (a.inp + a.cr) as f64)
            } else {
                None
            },
            cache_read_tokens: a.cr,
            input_tokens: a.inp,
            label,
        })
        .collect();
    // issue #148:cache_trend 与 timeline 同一补零契约——窗口内每个 CN
    // 自然日占一位,安静日 0 token/命中率 None。此前只回有流量的日,
    // 按位置 join 错位 45/47、按点数求日均高估 1.9×。
    if let Some(start) = ds {
        let present: std::collections::HashSet<String> =
            cache_trend.iter().map(|d| d.label.clone()).collect();
        for label in cn_day_series(start, de.unwrap_or_else(crate::now_ts)) {
            if !present.contains(&label) {
                cache_trend.push(CacheDay {
                    cache_hit_rate: None,
                    cache_read_tokens: 0,
                    input_tokens: 0,
                    label,
                });
            }
        }
        cache_trend.sort_by(|a, b| a.label.cmp(&b.label));
    }

    let mut context_fill_trend: Vec<ContextFillDay> = fill_days
        .into_iter()
        .map(|(label, f)| ContextFillDay {
            avg_ratio: Some(f.sum / f.n as f64),
            requests: f.n,
            label,
        })
        .collect();
    // issue #156:#148 只接了 cache_trend,同形状的 fill_days→
    // context_fill_trend 通路仍是「有行才建桶」——正文第 5 项自己点名
    // 「本机测不出差异」的那处。同一补零契约:窗口内每个 CN 自然日占位,
    // 安静日 0 请求/占比 None。
    if let Some(start) = ds {
        let present: std::collections::HashSet<String> =
            context_fill_trend.iter().map(|d| d.label.clone()).collect();
        for label in cn_day_series(start, de.unwrap_or_else(crate::now_ts)) {
            if !present.contains(&label) {
                context_fill_trend.push(ContextFillDay {
                    avg_ratio: None,
                    requests: 0,
                    label,
                });
            }
        }
        context_fill_trend.sort_by(|a, b| a.label.cmp(&b.label));
    }
    let fill_total: (f64, u64) = context_fill_trend.iter().fold((0.0, 0), |(s, n), d| {
        (
            s + d.avg_ratio.unwrap_or(0.0) * d.requests as f64,
            n + d.requests,
        )
    });
    let context_fill_avg = if fill_total.1 > 0 {
        Some(fill_total.0 / fill_total.1 as f64)
    } else {
        None
    };

    // R55:工作形态分布——窗口内会话按分型计数,次数降序。
    let mut archetype_counts: std::collections::BTreeMap<String, u64> =
        std::collections::BTreeMap::new();
    for row in &session_rows {
        *archetype_counts.entry(row.archetype.clone()).or_insert(0) += 1;
    }
    let mut archetypes: Vec<(String, u64)> = archetype_counts.into_iter().collect();
    archetypes.sort_by(|a, b| b.1.cmp(&a.1).then(a.0.cmp(&b.0)));

    Ok(Insights {
        requests_are_row_counts: false,
        archetypes,
        rhythm,
        cache_trend,
        cache_served_tokens: cache_served_total,
        sessions: session_rows,
        context_fill_trend,
        context_fill_avg,
    })
}

#[inline]
/// Boolean column reader; a missing column (old parquet) reads as `false`
/// — the align path normally guarantees presence, this is the belt.
fn col_bool(b: &RecordBatch, name: &str, i: usize) -> bool {
    b.column_by_name(name)
        .and_then(|c| c.as_any().downcast_ref::<BooleanArray>())
        .map(|a| !a.is_null(i) && a.value(i))
        .unwrap_or(false)
}

/// Request weight of one ledger row (issue #42): hermes rows aggregate
/// `api_call_count` upstream calls, every other source is 1. Files written
/// before the `request_count` column existed have no column to read — they
/// weight 1, which is exactly what those rows mean.
fn row_requests(batch: &RecordBatch, i: usize) -> u64 {
    batch
        .column_by_name("request_count")
        .and_then(|c| c.as_any().downcast_ref::<Int64Array>())
        .map(|a| a.value(i).max(1) as u64)
        .unwrap_or(1)
}

fn col_str<'a>(batch: &'a RecordBatch, name: &str, i: usize) -> &'a str {
    batch
        .column_by_name(name)
        .and_then(|c| c.as_any().downcast_ref::<StringArray>())
        .map(|a| a.value(i))
        .unwrap_or("")
}

#[inline]
fn col_i64_opt(batch: &RecordBatch, name: &str, i: usize) -> Option<i64> {
    batch
        .column_by_name(name)
        .and_then(|c| c.as_any().downcast_ref::<Int64Array>())
        .and_then(|a| if a.is_null(i) { None } else { Some(a.value(i)) })
}

#[inline]
fn col_i64(batch: &RecordBatch, name: &str, i: usize) -> i64 {
    batch
        .column_by_name(name)
        .and_then(|c| c.as_any().downcast_ref::<Int64Array>())
        .map(|a| a.value(i))
        .unwrap_or(0)
}

#[inline]
fn col_f64(batch: &RecordBatch, name: &str, i: usize) -> f64 {
    batch
        .column_by_name(name)
        .and_then(|c| c.as_any().downcast_ref::<Float64Array>())
        .map(|a| a.value(i))
        .unwrap_or(0.0)
}

// --- Summary (totals + by source + by source×model) ---

/// Row filter shared by the engine-free aggregations: source equality,
/// substring model match (what the dashboard's model filter sends), and the
/// [start, end) timestamp window the HTTP filters describe.
#[inline]
fn row_passes(
    src: &str,
    mdl: &str,
    ts: i64,
    source: Option<&str>,
    model: Option<&str>,
    ds: Option<i64>,
    de: Option<i64>,
) -> bool {
    if let Some(s) = source {
        if src != s {
            return false;
        }
    }
    if let Some(m) = model {
        // issue #84:精确匹配(曾为子串,前缀名互相污染账单);issue #147:
        // 大小写不敏感——真实模型名常带大写(MiniMax-M3.1-Flash),手输小写
        // 曾把整本账静默清零,与 source 的 #30 纪律对齐。
        if !mdl.eq_ignore_ascii_case(m) {
            return false;
        }
    }
    if let Some(d) = ds {
        if ts < d {
            return false;
        }
    }
    if let Some(d) = de {
        if ts >= d {
            return false;
        }
    }
    true
}

#[derive(Default)]
struct SumAcc {
    requests: u64,
    input_tokens: u64,
    output_tokens: u64,
    cache_read_tokens: u64,
    cache_creation_tokens: u64,
    /// issue #19:没有拆分的 token 总量(妙手 CatPaw)。进总量口径,
    /// 但不冒充 input_tokens。
    unsplit_tokens: u64,
    credits: f64,
    ratio_sum: f64,
    ratio_count: u64,
    /// R64:子代理拆分,仅顶层 total 使用(by_source/by_model 不拆)。
    sidechain_tokens: u64,
    sidechain_requests: u64,
}

impl SumAcc {
    #[inline]
    #[allow(clippy::too_many_arguments)]
    fn add(
        &mut self,
        inp: u64,
        out: u64,
        cr: u64,
        cw: u64,
        unsplit: u64,
        credits: f64,
        ratio: f64,
        requests: u64,
    ) {
        self.requests += requests;
        self.input_tokens += inp;
        self.output_tokens += out;
        self.cache_read_tokens += cr;
        self.cache_creation_tokens += cw;
        self.unsplit_tokens += unsplit;
        self.credits += credits;
        if ratio > 0.0 {
            self.ratio_sum += ratio;
            self.ratio_count += 1;
        }
    }
    fn total_tokens(&self) -> u64 {
        self.input_tokens
            + self.output_tokens
            + self.cache_read_tokens
            + self.cache_creation_tokens
            + self.unsplit_tokens
    }
    fn avg_context_ratio(&self) -> Option<f64> {
        if self.ratio_count == 0 {
            None
        } else {
            Some(self.ratio_sum / self.ratio_count as f64)
        }
    }
}

fn rust_compute_summary(
    batches: &[RecordBatch],
    source_filter: Option<&str>,
    model_filter: Option<&str>,
    ds: Option<i64>,
    de: Option<i64>,
) -> Result<Summary> {
    let mut total = SumAcc::default();
    // BTreeMap: the API contract is rows ordered by source, matching the
    // ORDER BY the SQL path had.
    let mut by_source: std::collections::BTreeMap<String, SumAcc> =
        std::collections::BTreeMap::new();
    let mut by_model: HashMap<(String, String), SumAcc> = HashMap::new();

    for batch in batches {
        let n = batch.num_rows();
        for i in 0..n {
            let src = col_str(batch, "source", i);
            let mdl = col_str(batch, "model", i);
            let ts = col_i64(batch, "timestamp", i);
            if !row_passes(src, mdl, ts, source_filter, model_filter, ds, de) {
                continue;
            }
            let inp = col_i64(batch, "input_tokens", i) as u64;
            let out = col_i64(batch, "output_tokens", i) as u64;
            let cr = col_i64(batch, "cache_read_tokens", i) as u64;
            let cw = col_i64(batch, "cache_creation_tokens", i) as u64;
            let unsplit = col_i64(batch, "unsplit_tokens", i) as u64;
            let credits = col_f64(batch, "credits", i);
            let ratio = col_f64(batch, "context_ratio", i);
            let sidechain = col_bool(batch, "sidechain", i);
            let reqc = row_requests(batch, i);
            total.add(inp, out, cr, cw, unsplit, credits, ratio, reqc);
            if sidechain {
                total.sidechain_tokens += inp + out + cr + cw;
                total.sidechain_requests += reqc;
            }
            by_source
                .entry(src.to_string())
                .or_default()
                .add(inp, out, cr, cw, unsplit, credits, ratio, reqc);
            by_model
                .entry((src.to_string(), mdl.to_string()))
                .or_default()
                .add(inp, out, cr, cw, unsplit, credits, ratio, reqc);
        }
    }

    let mut model_rows: Vec<ModelRow> = by_model
        .into_iter()
        .map(|((source, model), a)| ModelRow {
            source,
            model,
            requests: a.requests,
            input_tokens: a.input_tokens,
            output_tokens: a.output_tokens,
            cache_read_tokens: a.cache_read_tokens,
            cache_creation_tokens: a.cache_creation_tokens,
            unsplit_tokens: a.unsplit_tokens,
            total_tokens: a.total_tokens(),
            credits: a.credits,
        })
        .collect();
    // Total-volume desc, the SQL path's ORDER BY; the tie-break keeps the
    // order stable where the engine never promised one.
    model_rows.sort_by(|a, b| {
        b.total_tokens
            .cmp(&a.total_tokens)
            .then(a.source.cmp(&b.source))
            .then(a.model.cmp(&b.model))
    });

    Ok(Summary {
        total_requests: total.requests,
        total_input_tokens: total.input_tokens,
        total_output_tokens: total.output_tokens,
        total_cache_read_tokens: total.cache_read_tokens,
        total_cache_creation_tokens: total.cache_creation_tokens,
        total_unsplit_tokens: total.unsplit_tokens,
        total_tokens: total.total_tokens(),
        total_credits: total.credits,
        avg_context_ratio: total.avg_context_ratio(),
        subagent_tokens: total.sidechain_tokens,
        subagent_requests: total.sidechain_requests,
        // query_summary 会以 store 级快照覆写(#110);这里先给 false。
        requests_are_row_counts: false,
        by_source: by_source
            .into_iter()
            .map(|(source, a)| SourceRow {
                source,
                requests: a.requests,
                input_tokens: a.input_tokens,
                output_tokens: a.output_tokens,
                cache_read_tokens: a.cache_read_tokens,
                cache_creation_tokens: a.cache_creation_tokens,
                unsplit_tokens: a.unsplit_tokens,
                credits: a.credits,
                avg_context_ratio: a.avg_context_ratio(),
            })
            .collect(),
        by_model: model_rows,
    })
}

// --- Timeline buckets ---

/// The per-source split the timeline carries, in `TimelineBucket` field
/// order; the index into `Acc.src` comes from `TIMELINE_SOURCES`.
// issue #214:名册必须覆盖 SOURCE_NAMES——#41 的修法只把手工名册从 9 扩到
// 18,此后新增的 mirasim/dsh/catpaw 各自进了 /api/sources 白名单却没进这里,
// token 计入 total_tokens 却没有任何来源列承载(Σper-source≠total)。回归
// 测试 timeline_roster_covers_source_names 把「名册=白名单」钉成不变量。
const TIMELINE_SOURCES: [&str; 21] = [
    "claude",
    "codex",
    "gemini",
    "qwen",
    "opencode",
    "mimo",
    "zcode",
    "pi",
    "qoder",
    "workbuddy",
    "minimax",
    "hermes",
    "cline",
    "roocode",
    "kilo",
    "kimi",
    "amp",
    "gateway",
    "mirasim",
    "dsh",
    "catpaw",
];

#[derive(Default)]
struct TimelineAcc {
    requests: u64,
    input_tokens: u64,
    output_tokens: u64,
    cache_read_tokens: u64,
    cache_creation_tokens: u64,
    /// issue #19:没有拆分的 token 总量(妙手 CatPaw)。
    unsplit_tokens: u64,
    src: [u64; 21],
}

/// Bucket label for one granularity: the epoch shifts to China time before
/// formatting so buckets break at 00:00 CST. Weekly follows **ISO-8601**
/// (issue #152):此前是 strftime `%W` 语义(年初零周 W00、周号比 ISO 差 1)
/// 却套 `YYYY-Www` 的 ISO 标签格式——同一周差 1 周(W40 实为 ISO W41),
/// 跨年还被劈成 `2025-W52 + 2026-W00`(W00 不是合法 ISO 周号)。ISO 周
/// 同样周一起始,桶边界不变,只有标签文本换成语义正确的 ISO 年+周号,
/// 跨年周拿到单一标签。
fn bucket_label(mode: TimelineMode, ts: i64) -> String {
    use chrono::{Datelike, Timelike};
    let shifted = ts + crate::CN_OFFSET_SECS;
    let t = chrono::DateTime::from_timestamp(shifted, 0)
        .unwrap_or_else(|| chrono::DateTime::from_timestamp(0, 0).expect("epoch is valid"))
        .naive_utc();
    match mode {
        TimelineMode::Hourly => format!("{} {:02}:00", t.format("%Y-%m-%d"), t.hour()),
        TimelineMode::Daily => t.format("%Y-%m-%d").to_string(),
        TimelineMode::Weekly => {
            let iso = t.iso_week();
            format!("{}-W{:02}", iso.year(), iso.week())
        }
        TimelineMode::Monthly => t.format("%Y-%m").to_string(),
    }
}

fn rust_compute_timeline(
    batches: &[RecordBatch],
    mode: TimelineMode,
    source_filter: Option<&str>,
    model_filter: Option<&str>,
    ds: Option<i64>,
    de: Option<i64>,
    pad_daily: bool,
) -> Result<Vec<TimelineBucket>> {
    let mut map: HashMap<String, TimelineAcc> = HashMap::new();
    for batch in batches {
        let n = batch.num_rows();
        for i in 0..n {
            let src = col_str(batch, "source", i);
            let mdl = col_str(batch, "model", i);
            let ts = col_i64(batch, "timestamp", i);
            if !row_passes(src, mdl, ts, source_filter, model_filter, ds, de) {
                continue;
            }
            let inp = col_i64(batch, "input_tokens", i) as u64;
            let out = col_i64(batch, "output_tokens", i) as u64;
            let cr = col_i64(batch, "cache_read_tokens", i) as u64;
            let cw = col_i64(batch, "cache_creation_tokens", i) as u64;
            let unsplit = col_i64(batch, "unsplit_tokens", i) as u64;
            let slot = TIMELINE_SOURCES.iter().position(|s| *s == src);
            let acc = map.entry(bucket_label(mode, ts)).or_default();
            acc.requests += row_requests(batch, i);
            acc.input_tokens += inp;
            acc.output_tokens += out;
            acc.cache_read_tokens += cr;
            acc.cache_creation_tokens += cw;
            acc.unsplit_tokens += unsplit;
            if let Some(k) = slot {
                acc.src[k] += inp + out + cr + cw + unsplit;
            }
        }
    }
    // Issue #35: an Nd window promises exactly N calendar days, but only
    // days with traffic produced buckets — 7d answered with 6 points and the
    // missing day looked like zero traffic *in the chart's own frame* only by
    // accident of adjacency. Pad the caller-marked daily window (#35 的
    // timeRange=Nd、#111 补上的 digest 本期窗口) with empty buckets so quiet
    // days still appear; `all` and explicit start/end keep the sparse
    // has-data shape. #111:闸门是显式的 `pad_daily`,不再挂 `de.is_none()` —
    // — #108 给有界窗口封了上界之后,旧闸门在 REST 路径恒为假,30d 只回 27
    // 桶。补零上限取 `min(今天, 排他上界前一秒所在日)`:安静桶补到窗口末
    // 为止,未来桶不补(#108 的意图原样保留)。
    if mode != TimelineMode::Hourly && ds.is_some() && pad_daily {
        // issue #160:补零推广到 weekly/monthly——此前闸门写死 Daily,同一
        // timeRange=Nd 下 daily 严格 N 桶、weekly 365d 只回 21/53 周(首 32
        // 周整段消失)、monthly 丢 7 个月。按日历日逐日生成所属期的 label
        // (周/月边界由 bucket_label 统一定义),安静期是 0 不是缺列。
        let today = crate::cn_midnight(0);
        let last = de
            .map(|d| crate::cn_midnight_of(d.saturating_sub(1)).min(today))
            .unwrap_or(today);
        let mut day = crate::cn_midnight_of(ds.unwrap_or(0));
        while day <= last {
            map.entry(bucket_label(mode, day)).or_default();
            day += 86_400;
        }
    }
    // Label sort == chronological sort for every granularity's format.
    let mut labeled: Vec<(String, TimelineAcc)> = map.into_iter().collect();
    labeled.sort_by(|a, b| a.0.cmp(&b.0));
    Ok(labeled
        .into_iter()
        .map(|(label, a)| TimelineBucket {
            label,
            requests: a.requests,
            input_tokens: a.input_tokens,
            output_tokens: a.output_tokens,
            cache_read_tokens: a.cache_read_tokens,
            cache_creation_tokens: a.cache_creation_tokens,
            total_tokens: a.input_tokens
                + a.output_tokens
                + a.cache_read_tokens
                + a.cache_creation_tokens
                + a.unsplit_tokens,
            claude_tokens: a.src[0],
            codex_tokens: a.src[1],
            gemini_tokens: a.src[2],
            qwen_tokens: a.src[3],
            opencode_tokens: a.src[4],
            mimo_tokens: a.src[5],
            zcode_tokens: a.src[6],
            pi_tokens: a.src[7],
            qoder_tokens: a.src[8],
            workbuddy_tokens: a.src[9],
            minimax_tokens: a.src[10],
            hermes_tokens: a.src[11],
            cline_tokens: a.src[12],
            roocode_tokens: a.src[13],
            kilo_tokens: a.src[14],
            kimi_tokens: a.src[15],
            amp_tokens: a.src[16],
            gateway_tokens: a.src[17],
            mirasim_tokens: a.src[18],
            dsh_tokens: a.src[19],
            catpaw_tokens: a.src[20],
        })
        .collect())
}

// --- Per-source aggregate metrics ---

struct SourceAcc {
    requests: u64,
    dur_sum: u128,
    dur_count: u64,
    ttft_sum: u128,
    ttft_count: u64,
    inp_sum: u128,
    out_sum: u128,
    cache_read_sum: u128,
    cache_in_total: u128, // cache_read_sum + inp_sum (input-side tokens)
    ratio_sum: f64,
    ratio_count: u64,
}

impl SourceAcc {
    fn new() -> Self {
        Self {
            requests: 0,
            dur_sum: 0,
            dur_count: 0,
            ttft_sum: 0,
            ttft_count: 0,
            inp_sum: 0,
            out_sum: 0,
            cache_read_sum: 0,
            cache_in_total: 0,
            ratio_sum: 0.0,
            ratio_count: 0,
        }
    }
    fn avg_duration(&self) -> Option<f64> {
        if self.dur_count == 0 {
            None
        } else {
            Some(self.dur_sum as f64 / self.dur_count as f64)
        }
    }
    fn avg_ttft(&self) -> Option<f64> {
        if self.ttft_count == 0 {
            None
        } else {
            Some(self.ttft_sum as f64 / self.ttft_count as f64)
        }
    }
    fn cache_hit_rate(&self) -> Option<f64> {
        if self.cache_in_total == 0 {
            None
        } else {
            Some(self.cache_read_sum as f64 / self.cache_in_total as f64)
        }
    }
    fn out_in_ratio(&self) -> Option<f64> {
        if self.inp_sum == 0 {
            None
        } else {
            Some(self.out_sum as f64 / self.inp_sum as f64)
        }
    }
    fn avg_input(&self) -> f64 {
        if self.requests == 0 {
            0.0
        } else {
            self.inp_sum as f64 / self.requests as f64
        }
    }
    fn avg_output(&self) -> f64 {
        if self.requests == 0 {
            0.0
        } else {
            self.out_sum as f64 / self.requests as f64
        }
    }
    fn avg_cache_read(&self) -> f64 {
        if self.requests == 0 {
            0.0
        } else {
            self.cache_read_sum as f64 / self.requests as f64
        }
    }
    fn avg_context_ratio(&self) -> Option<f64> {
        if self.ratio_count == 0 {
            None
        } else {
            Some(self.ratio_sum / self.ratio_count as f64)
        }
    }
}

// Internal aggregation helper on the hot read path; the argument list mirrors
// the parquet column order, a params struct would add a construction cost per
// row for no clarity gain.
#[allow(clippy::too_many_arguments)]
fn acc_record(
    acc: &mut SourceAcc,
    src: &str,
    mdl: &str,
    ts: i64,
    inp: u64,
    out: u64,
    cr: u64,
    cw: u64,
    dur: Option<i64>,
    ttft: Option<i64>,
    ratio: f64,
    reqc: u64,
    source_filter: Option<&str>,
    model_filter: Option<&str>,
    ds: Option<i64>,
    de: Option<i64>,
) -> bool {
    if let Some(s) = source_filter {
        if src != s {
            return false;
        }
    }
    if let Some(m) = model_filter {
        // issue #84:精确匹配,不是子串——`MiniMax-M3` 是
        // `MiniMax-M3.1-Flash-Preview` 的前缀,子串语义把 B 模型的账算给 A
        //(实测多算 12% token),且 by_model 里两行并列、HTTP 200 无提示。
        // issue #147:大小写不敏感(与 row_passes 同口径)。
        if !mdl.eq_ignore_ascii_case(m) {
            return false;
        }
    }
    if let Some(d) = ds {
        if ts < d {
            return false;
        }
    }
    if let Some(d) = de {
        if ts >= d {
            return false;
        }
    }
    acc.requests += reqc;
    acc.inp_sum += inp as u128;
    acc.out_sum += out as u128;
    acc.cache_read_sum += cr as u128;
    acc.cache_in_total += (cr + inp) as u128;
    if let Some(d) = dur {
        if d >= 0 {
            acc.dur_sum += d as u128;
            acc.dur_count += 1;
        }
    }
    if let Some(t) = ttft {
        if t >= 0 {
            acc.ttft_sum += t as u128;
            acc.ttft_count += 1;
        }
    }
    if ratio > 0.0 {
        acc.ratio_sum += ratio;
        acc.ratio_count += 1;
    }
    let _ = cw; // not used in current metrics
    true
}

fn finalize_metrics(map: HashMap<String, SourceAcc>) -> Vec<SourceMetrics> {
    // issue #70：被 source/model/时间窗过滤掉的来源仍会以 requests=0 的幽灵行
    // 出现（map 的 entry 在见到行时就建了，acc_record 对不匹配行提前返回）。
    // 与 /api/summary 的「过滤掉即移除」口径对齐：全零行不进 by_source。
    let mut rows: Vec<SourceMetrics> = map
        .into_iter()
        .filter(|(_, a)| a.requests > 0 || a.inp_sum + a.out_sum > 0)
        .map(|(src, a)| SourceMetrics {
            requests_are_row_counts: false,
            source: src,
            requests: a.requests,
            avg_duration_ms: a.avg_duration(),
            avg_ttft_ms: a.avg_ttft(),
            cache_hit_rate: a.cache_hit_rate(),
            output_input_ratio: a.out_in_ratio(),
            avg_input_per_req: a.avg_input(),
            avg_output_per_req: a.avg_output(),
            avg_cache_read_per_req: a.avg_cache_read(),
            avg_context_ratio: a.avg_context_ratio(),
        })
        .collect();
    rows.sort_by(|a, b| a.source.cmp(&b.source));
    rows
}

fn combine_totals(map: &HashMap<String, SourceAcc>) -> TotalsMetrics {
    let mut t = SourceAcc::new();
    for a in map.values() {
        t.requests += a.requests;
        t.inp_sum += a.inp_sum;
        t.out_sum += a.out_sum;
        t.cache_read_sum += a.cache_read_sum;
        t.cache_in_total += a.cache_in_total;
        t.dur_sum += a.dur_sum;
        t.dur_count += a.dur_count;
        t.ttft_sum += a.ttft_sum;
        t.ttft_count += a.ttft_count;
        t.ratio_sum += a.ratio_sum;
        t.ratio_count += a.ratio_count;
    }
    TotalsMetrics {
        requests: t.requests,
        requests_are_row_counts: false,
        avg_duration_ms: t.avg_duration(),
        avg_ttft_ms: t.avg_ttft(),
        cache_hit_rate: t.cache_hit_rate(),
        output_input_ratio: t.out_in_ratio(),
        avg_input_per_req: t.avg_input(),
        avg_output_per_req: t.avg_output(),
    }
}

fn rust_compute_metrics(
    batches: &[RecordBatch],
    source_filter: Option<&str>,
    model_filter: Option<&str>,
    ds: Option<i64>,
    de: Option<i64>,
) -> Result<Metrics> {
    let mut map: HashMap<String, SourceAcc> = HashMap::new();
    for batch in batches {
        let n = batch.num_rows();
        for i in 0..n {
            let src = col_str(batch, "source", i);
            let mdl = col_str(batch, "model", i);
            let ts = col_i64(batch, "timestamp", i);
            let inp = col_i64(batch, "input_tokens", i) as u64;
            let out = col_i64(batch, "output_tokens", i) as u64;
            let cr = col_i64(batch, "cache_read_tokens", i) as u64;
            let cw = col_i64(batch, "cache_creation_tokens", i) as u64;
            let dur = col_i64_opt(batch, "duration_ms", i);
            let ttft = col_i64_opt(batch, "ttft_ms", i);
            let ratio = col_f64(batch, "context_ratio", i);
            let acc = map.entry(src.to_string()).or_insert_with(SourceAcc::new);
            let reqc = row_requests(batch, i);
            acc_record(
                acc,
                src,
                mdl,
                ts,
                inp,
                out,
                cr,
                cw,
                dur,
                ttft,
                ratio,
                reqc,
                source_filter,
                model_filter,
                ds,
                de,
            );
        }
    }
    let totals = combine_totals(&map);
    Ok(Metrics {
        by_source: finalize_metrics(map),
        totals,
    })
}

// --- Heatmap (model × source or model × day) ---

fn rust_compute_heatmap(
    batches: &[RecordBatch],
    mode: &str,
    metric: &str,
    source_filter: Option<&str>,
    model_filter: Option<&str>,
    ds: Option<i64>,
    de: Option<i64>,
) -> Result<Heatmap> {
    // Use a HashMap keyed on (model, source) or (model, day).
    struct Acc {
        count: u64,
        dur_sum: f64,
        dur_count: u64,
        total_tokens: u64,
    }

    let mut map: HashMap<(String, String), Acc> = HashMap::new();
    let mut models: std::collections::BTreeSet<String> = std::collections::BTreeSet::new();
    let mut cols: std::collections::BTreeSet<String> = std::collections::BTreeSet::new();
    let mut days: std::collections::BTreeSet<String> = std::collections::BTreeSet::new();

    for batch in batches {
        let n = batch.num_rows();
        for i in 0..n {
            let src = col_str(batch, "source", i);
            let mdl = col_str(batch, "model", i);
            let ts = col_i64(batch, "timestamp", i);
            let inp = col_i64(batch, "input_tokens", i) as u64;
            let out = col_i64(batch, "output_tokens", i) as u64;
            let cr = col_i64(batch, "cache_read_tokens", i) as u64;
            let cw = col_i64(batch, "cache_creation_tokens", i) as u64;
            let unsplit = col_i64(batch, "unsplit_tokens", i) as u64;
            if let Some(s) = source_filter {
                if src != s {
                    continue;
                }
            }
            if let Some(m) = model_filter {
                // issue #84:与 row_passes 同口径,精确匹配(曾为子串)。
                // issue #147:大小写不敏感(与 row_passes 同口径)。
                if !mdl.eq_ignore_ascii_case(m) {
                    continue;
                }
            }
            if let Some(d) = ds {
                if ts < d {
                    continue;
                }
            }
            if let Some(d) = de {
                if ts >= d {
                    continue;
                }
            }

            let dur = col_i64_opt(batch, "duration_ms", i);
            let ttft = col_i64_opt(batch, "ttft_ms", i);
            let total = inp + out + cr + cw + unsplit;

            let day = crate::cn_day_label(ts);

            let (col_key, row_key) = match mode {
                "model_x_day" => (day.clone(), mdl.to_string()),
                _ => (src.to_string(), mdl.to_string()), // model_x_source
            };

            let acc = map
                .entry((row_key.clone(), col_key.clone()))
                .or_insert(Acc {
                    count: 0,
                    dur_sum: 0.0,
                    dur_count: 0,
                    total_tokens: 0,
                });
            // issue #119:requests 格与全产品加权口径对齐——此前只 +1
            // 数行,hermes 聚合行一格差 65.9×(metric=requests 合计精确
            // 等于账本行数)。
            acc.count += row_requests(batch, i);
            acc.total_tokens += total;
            if let Some(d) = dur {
                if d >= 0 {
                    acc.dur_sum += d as f64;
                    acc.dur_count += 1;
                }
            }
            let _ = ttft;

            models.insert(row_key);
            cols.insert(col_key.clone());
            if mode == "model_x_day" {
                days.insert(col_key);
            }
        }
    }

    let row_labels: Vec<String> = if mode == "model_x_day" {
        models.into_iter().collect()
    } else {
        // For model_x_source, sort rows by total token volume desc to put heavy hitters on top.
        let mut totals: HashMap<String, u64> = HashMap::new();
        for ((mdl, _), acc) in &map {
            *totals.entry(mdl.clone()).or_insert(0) += acc.total_tokens;
        }
        let mut v: Vec<_> = totals.into_iter().collect();
        v.sort_by(|a, b| b.1.cmp(&a.1).then(a.0.cmp(&b.0)));
        v.into_iter().map(|(k, _)| k).collect()
    };

    let mut col_labels: Vec<String> = cols.into_iter().collect();
    if mode == "model_x_day" {
        // issue #148:日轴补零——窗口声明的每个 CN 自然日都占一列,安静日
        // 是 0 不是「无此列」(#45 的 #111 契约推广到热力图)。
        if let Some(ds) = ds {
            for label in cn_day_series(ds, de.unwrap_or_else(crate::now_ts)) {
                if !days.contains(&label) {
                    days.insert(label.clone());
                }
            }
            col_labels = days.into_iter().collect();
        }
        col_labels.sort();
    } else {
        // Order: the sources this tool collects, then any others alphabetically.
        let order = |s: &str| match s {
            "claude" => 0,
            "opencode" => 1,
            "mimo" => 2,
            "zcode" => 3,
            "pi" => 4,
            "qoder" => 5,
            "workbuddy" => 6,
            "minimax" => 7,
            "hermes" => 8,
            _ => 9,
        };
        col_labels.sort_by_key(|c| (order(c), c.clone()));
    }

    let mut values: Vec<Vec<Option<f64>>> = Vec::new();
    let mut max_value: f64 = 0.0;
    for row in &row_labels {
        let mut row_vals = Vec::new();
        for col in &col_labels {
            let v = match map.get(&(row.clone(), col.clone())) {
                Some(a) => match metric {
                    "requests" => Some(a.count as f64),
                    "avg_duration_ms" => {
                        if a.dur_count > 0 {
                            Some(a.dur_sum / a.dur_count as f64)
                        } else {
                            None
                        }
                    }
                    _ => Some(a.total_tokens as f64),
                },
                // issue #148:补零列的安静日是 0(时长无观测仍 None)。
                None if mode == "model_x_day" && metric != "avg_duration_ms" => Some(0.0),
                None => None,
            };
            if let Some(x) = v {
                if x > max_value {
                    max_value = x;
                }
            }
            row_vals.push(v);
        }
        values.push(row_vals);
    }

    Ok(Heatmap {
        rows: row_labels,
        cols: col_labels.clone(),
        values,
        metric: metric.to_string(),
        mode: mode.to_string(),
        max_value,
        day_labels: if mode == "model_x_day" {
            col_labels
        } else {
            vec![]
        },
    })
}

// --- Per-model comparison (shared by local and fleet queries) ---

fn rust_compute_models(
    batches: &[RecordBatch],
    source_filter: Option<&str>,
    model_filter: Option<&str>,
    ds: Option<i64>,
    de: Option<i64>,
) -> Result<ModelComparison> {
    struct ModelAcc {
        sources: std::collections::BTreeSet<String>,
        /// Only populated when batches carry the injected fleet `host`
        /// column; local queries leave it empty.
        hosts: std::collections::BTreeSet<String>,
        requests: u64,
        inp: u64,
        out: u64,
        cr: u64,
        cw: u64,
        /// issue #19:没有拆分的 token 总量(妙手 CatPaw)。
        unsplit: u64,
        credits: f64,
        durs: Vec<u64>,
        ttfts: Vec<u64>,
        /// Sum of (output_tokens, duration_ms) pairs for aggregate
        /// throughput; both values only count rows that have a duration.
        out_with_dur: u64,
        dur_ms_with_out: u64,
    }

    let mut map: HashMap<String, ModelAcc> = HashMap::new();
    for batch in batches {
        let n = batch.num_rows();
        for i in 0..n {
            let src = col_str(batch, "source", i);
            let mdl = col_str(batch, "model", i);
            let ts = col_i64(batch, "timestamp", i);
            let inp = col_i64(batch, "input_tokens", i) as u64;
            let out = col_i64(batch, "output_tokens", i) as u64;
            let cr = col_i64(batch, "cache_read_tokens", i) as u64;
            let cw = col_i64(batch, "cache_creation_tokens", i) as u64;
            let unsplit = col_i64(batch, "unsplit_tokens", i) as u64;
            let credits = col_f64(batch, "credits", i);

            if !row_passes(src, mdl, ts, source_filter, model_filter, ds, de) {
                continue;
            }

            let acc = map.entry(mdl.to_string()).or_insert_with(|| ModelAcc {
                sources: Default::default(),
                hosts: Default::default(),
                requests: 0,
                inp: 0,
                out: 0,
                cr: 0,
                cw: 0,
                unsplit: 0,
                credits: 0.0,
                durs: Vec::new(),
                ttfts: Vec::new(),
                out_with_dur: 0,
                dur_ms_with_out: 0,
            });
            acc.requests += row_requests(batch, i);
            acc.sources.insert(src.to_string());
            let host = col_str(batch, "host", i);
            if !host.is_empty() {
                acc.hosts.insert(host.to_string());
            }
            acc.inp += inp;
            acc.out += out;
            acc.cr += cr;
            acc.unsplit += unsplit;
            acc.cw += cw;
            acc.credits += credits;
            if let Some(d) = col_i64_opt(batch, "duration_ms", i) {
                if d >= 0 {
                    acc.durs.push(d as u64);
                    acc.out_with_dur += out;
                    acc.dur_ms_with_out += d as u64;
                }
            }
            if let Some(t) = col_i64_opt(batch, "ttft_ms", i) {
                if t >= 0 {
                    acc.ttfts.push(t as u64);
                }
            }
        }
    }

    fn percentile(sorted: &[u64], p: f64) -> Option<f64> {
        if sorted.is_empty() {
            return None;
        }
        let idx = ((sorted.len() as f64 - 1.0) * p).round() as usize;
        Some(sorted[idx.min(sorted.len() - 1)] as f64)
    }

    let mut models: Vec<ModelStat> = map
        .into_iter()
        .map(|(mdl, a)| {
            let total_tokens = a.inp + a.out + a.cr + a.cw + a.unsplit;
            let mut durs = a.durs;
            durs.sort_unstable();
            let mut ttfts = a.ttfts;
            ttfts.sort_unstable();
            let avg = |v: &[u64]| {
                if v.is_empty() {
                    None
                } else {
                    Some(v.iter().sum::<u64>() as f64 / v.len() as f64)
                }
            };
            ModelStat {
                family: crate::model_family(&mdl),
                sources: a.sources.into_iter().collect(),
                hosts: a.hosts.into_iter().collect(),
                requests: a.requests,
                input_tokens: a.inp,
                output_tokens: a.out,
                cache_read_tokens: a.cr,
                cache_creation_tokens: a.cw,
                total_tokens,
                credits: a.credits,
                avg_tokens_per_req: if a.requests > 0 {
                    total_tokens as f64 / a.requests as f64
                } else {
                    0.0
                },
                avg_duration_ms: avg(&durs),
                p95_duration_ms: percentile(&durs, 0.95),
                avg_ttft_ms: avg(&ttfts),
                p95_ttft_ms: percentile(&ttfts, 0.95),
                tokens_per_sec: if a.dur_ms_with_out > 0 {
                    Some(a.out_with_dur as f64 / (a.dur_ms_with_out as f64 / 1000.0))
                } else {
                    None
                },
                cache_hit_rate: if a.cr + a.inp > 0 {
                    Some(a.cr as f64 / (a.cr + a.inp) as f64)
                } else {
                    None
                },
                model: mdl,
            }
        })
        .collect();

    // issue #134:total 并列时按模型名稳定次序——此前只按 total 排,并列
    // 行的相对顺序随 HashMap 迭代每次轮换,同一请求响应 md5 都变。
    models.sort_by(|a, b| {
        b.total_tokens
            .cmp(&a.total_tokens)
            .then_with(|| a.model.cmp(&b.model))
    });

    Ok(ModelComparison {
        requests_are_row_counts: false,
        models,
    })
}

// --- Fleet reads (pulled host parquets under ~/.tokenbuddy/fleet/) ---

fn fleet_base() -> PathBuf {
    crate::data_dir().join("fleet")
}

/// (host, parquet path) for every host pulled by fleet-sync, sorted by host.
/// A host directory only counts once its data.parquet has fully landed.
pub fn fleet_paths_in(base: &Path) -> Vec<(String, PathBuf)> {
    let mut out: Vec<(String, PathBuf)> = std::fs::read_dir(base)
        .into_iter()
        .flatten()
        .filter_map(|e| e.ok())
        .filter_map(|e| {
            let path = e.path().join("data.parquet");
            let host = e.file_name().to_str()?.to_string();
            path.exists().then_some((host, path))
        })
        .collect();
    out.sort();
    out
}

pub fn fleet_paths() -> Vec<(String, PathBuf)> {
    fleet_paths_in(&fleet_base())
}

/// Stamp every row of a pulled host parquet with an in-memory `host` column,
/// so the shared aggregators can group and filter by machine without the
/// column ever existing on disk.
fn with_host_column(batch: &RecordBatch, host: &str) -> Result<RecordBatch> {
    let n = batch.num_rows();
    let mut fields: Vec<Arc<Field>> = batch.schema().fields().iter().cloned().collect();
    fields.push(Arc::new(Field::new("host", DataType::Utf8, false)));
    let mut columns = batch.columns().to_vec();
    columns.push(Arc::new(StringArray::from(vec![host; n])));
    Ok(RecordBatch::try_new(
        Arc::new(Schema::new(fields)),
        columns,
    )?)
}

/// Read the pulled hosts (or just `host_filter`'s) with the aggregation
/// columns plus the injected host column: one (host, batches) pair per host.
/// One pulled host: its batches plus whether the file predates the
/// `request_count` column. issue #98:缺列时 `row_requests` 兜底 1 = 把行数
/// 当请求数(hermes 聚合行一行数十次调用,flip6 实测少算 50.7×)。真实权重
/// 只在那台主机的 state.db 里,本地无法恢复——能做的是**显式标出来**,
/// 不让一个看着正常的错数静默下发。
pub struct FleetHostBatches {
    pub host: String,
    pub batches: Vec<RecordBatch>,
    /// 该主机文件没有 `request_count` 列:requests 实为行数,不可信。
    pub requests_are_row_counts: bool,
    /// 整文件最新 timestamp(#105 存活信号)。
    pub last_data_ts: Option<i64>,
    /// 整文件去重后的 session_id 集合;缺列(老 schema)为 None。
    pub session_ids: Option<HashSet<String>>,
}

fn read_fleet_batches(
    base: &Path,
    host_filter: Option<&str>,
    exclude_hosts: &[String],
) -> Result<Vec<FleetHostBatches>> {
    let mut per_host = Vec::new();
    for (host, path) in fleet_paths_in(base) {
        if let Some(want) = host_filter {
            // issue #147:host 名大小写不敏感(FLIP6 曾静默清零)。
            if !host.eq_ignore_ascii_case(want) {
                continue;
            }
        }
        // issue #109:退役/停更主机可从总账排除(读侧参数,与 host 过滤同层;
        // bucket 对象的真正删除仍是设计待定,但总账不再被它拖着走)。
        // issue #147:主机名大小写不敏感。
        if exclude_hosts.iter().any(|h| h.eq_ignore_ascii_case(&host)) {
            continue;
        }
        // issue #105:走带 session_id 的读法(仅弃 message_id),共享会话
        // 计数需要它;聚合列照旧按名取,多出的列无害。
        let raw = rust_read_with_sessions(&path)?;
        let requests_are_row_counts = raw
            .first()
            .map(|b| b.schema().column_with_name("request_count").is_none())
            .unwrap_or(false);
        let batches = raw
            .iter()
            .map(|b| with_host_column(b, &host))
            .collect::<Result<Vec<_>>>()?;
        // issue #105:整文件维度的存活信号与共享会话集合,不随窗口收窄——
        // 目的是区分「活着但在窗口外」与「采集断了」。
        let mut last_data_ts: Option<i64> = None;
        let mut session_ids: Option<HashSet<String>> = if raw
            .first()
            .is_some_and(|b| b.schema().column_with_name("session_id").is_some())
        {
            Some(HashSet::new())
        } else {
            None
        };
        for b in &raw {
            let ts = b
                .schema()
                .column_with_name("timestamp")
                .and_then(|(i, _)| b.column(i).as_any().downcast_ref::<Int64Array>().cloned());
            if let Some(ts) = ts {
                for v in ts.iter().flatten() {
                    last_data_ts = Some(last_data_ts.map_or(v, |m: i64| m.max(v)));
                }
            }
            if let Some(set) = session_ids.as_mut() {
                let col = b
                    .schema()
                    .column_with_name("session_id")
                    .and_then(|(i, _)| b.column(i).as_any().downcast_ref::<StringArray>().cloned());
                if let Some(col) = col {
                    for v in col.iter().flatten() {
                        set.insert(v.to_string());
                    }
                }
            }
        }
        per_host.push(FleetHostBatches {
            host,
            batches,
            requests_are_row_counts,
            last_data_ts,
            session_ids,
        });
    }
    Ok(per_host)
}

/// issue #109:一个主机所有 batch 的 session → 五列 token 合计(整文件,
/// 窗口/过滤无关)。缺 session_id 列(老 schema)或空串 id 的行不计。
fn fleet_session_tokens(batches: &[RecordBatch]) -> HashMap<String, u64> {
    let mut out: HashMap<String, u64> = HashMap::new();
    for b in batches {
        let sid = match b
            .schema()
            .column_with_name("session_id")
            .and_then(|(i, _)| b.column(i).as_any().downcast_ref::<StringArray>().cloned())
        {
            Some(c) => c,
            None => continue,
        };
        let num = |name: &str| {
            b.schema()
                .column_with_name(name)
                .and_then(|(i, _)| b.column(i).as_any().downcast_ref::<Int64Array>().cloned())
        };
        let (inp, outp, cr, cw, un) = (
            num("input_tokens"),
            num("output_tokens"),
            num("cache_read_tokens"),
            num("cache_creation_tokens"),
            num("unsplit_tokens"),
        );
        for i in 0..b.num_rows() {
            let id = sid.value(i);
            if id.is_empty() {
                continue;
            }
            let t = |c: &Option<Int64Array>| {
                c.as_ref()
                    .map_or(0, |a| if a.is_null(i) { 0 } else { a.value(i) })
                    .max(0) as u64
            };
            *out.entry(id.to_string()).or_insert(0) +=
                t(&inp) + t(&outp) + t(&cr) + t(&cw) + t(&un);
        }
    }
    out
}

pub fn query_fleet_summary_in(
    base: &Path,
    host: Option<&str>,
    source: Option<&str>,
    model: Option<&str>,
    ds: Option<i64>,
    de: Option<i64>,
    exclude_hosts: &[String],
) -> Result<FleetSummary> {
    // issue #112:fleet 同一条上界纪律(filters_from 只在有界 timeRange 时
    // 传 Some;all/缺省时这里兜底封当下)。
    let de = bounded_de(de);
    let per_host = read_fleet_batches(base, host, exclude_hosts)?;
    let mut combined: Vec<RecordBatch> = Vec::new();
    let mut by_host: Vec<FleetHostRow> = Vec::with_capacity(per_host.len());
    let mut host_source: Vec<FleetHostSourceCell> = Vec::new();

    let mut hosts_with_row_count_requests: Vec<String> = Vec::new();
    // issue #105:跨主机共享 session 计数(整文件,窗口无关)。
    let mut session_seen: HashMap<String, usize> = HashMap::new();
    let mut cross_host_shared_sessions = 0usize;
    // issue #109:共享会话的**可扣除重复 token 额**——各主机逐份一致的
    // 部分,每多一台主机就多记一份;数值不一致的不扣(需人判断)。
    let mut shared_value: HashMap<String, (usize, Option<u64>)> = HashMap::new();
    let mut cross_host_duplicate_tokens = 0u64;
    for FleetHostBatches {
        host: host_name,
        batches,
        requests_are_row_counts,
        last_data_ts,
        session_ids,
    } in &per_host
    {
        if let Some(set) = session_ids {
            for id in set {
                match session_seen.entry(id.clone()) {
                    std::collections::hash_map::Entry::Vacant(v) => {
                        v.insert(1);
                    }
                    std::collections::hash_map::Entry::Occupied(mut o) => {
                        *o.get_mut() += 1;
                        if *o.get() == 2 {
                            cross_host_shared_sessions += 1;
                        }
                    }
                }
            }
        }
        // issue #109:该主机的 session → token 额(整文件,窗口无关),与
        // 其它主机的份数/一致性合并出可扣除量。
        for (id, v) in fleet_session_tokens(batches) {
            match shared_value.entry(id) {
                std::collections::hash_map::Entry::Vacant(e) => {
                    e.insert((1, Some(v)));
                }
                std::collections::hash_map::Entry::Occupied(mut e) => {
                    let (count, same) = e.get_mut();
                    *count += 1;
                    if *same != Some(v) {
                        *same = None;
                    }
                }
            }
        }
        if *requests_are_row_counts {
            hosts_with_row_count_requests.push(host_name.clone());
        }
        let s = rust_compute_summary(batches, source, model, ds, de)?;
        for src in &s.by_source {
            host_source.push(FleetHostSourceCell {
                host: host_name.clone(),
                source: src.source.clone(),
                requests: src.requests,
                total_tokens: src.input_tokens
                    + src.output_tokens
                    + src.cache_read_tokens
                    + src.cache_creation_tokens
                    + src.unsplit_tokens,
                credits: src.credits,
                requests_are_row_counts: *requests_are_row_counts,
            });
        }
        by_host.push(FleetHostRow {
            host: host_name.clone(),
            requests: s.total_requests,
            input_tokens: s.total_input_tokens,
            output_tokens: s.total_output_tokens,
            cache_read_tokens: s.total_cache_read_tokens,
            cache_creation_tokens: s.total_cache_creation_tokens,
            total_tokens: s.total_tokens,
            credits: s.total_credits,
            avg_context_ratio: s.avg_context_ratio,
            sources: s.by_source.iter().map(|r| r.source.clone()).collect(),
            requests_are_row_counts: *requests_are_row_counts,
            last_data_ts: *last_data_ts,
        });
        combined.extend(batches.iter().cloned());
    }

    let totals_acc = rust_compute_summary(&combined, source, model, ds, de)?;
    for (count, same) in shared_value.values() {
        if *count > 1 {
            if let Some(v) = same {
                cross_host_duplicate_tokens += v * (*count as u64 - 1);
            }
        }
    }
    let input_side = totals_acc.total_input_tokens + totals_acc.total_cache_read_tokens;
    let totals = FleetTotals {
        hosts: by_host.len(),
        requests: totals_acc.total_requests,
        input_tokens: totals_acc.total_input_tokens,
        output_tokens: totals_acc.total_output_tokens,
        cache_read_tokens: totals_acc.total_cache_read_tokens,
        cache_creation_tokens: totals_acc.total_cache_creation_tokens,
        total_tokens: totals_acc.total_tokens,
        credits: totals_acc.total_credits,
        cache_hit_rate: (input_side > 0)
            .then(|| totals_acc.total_cache_read_tokens as f64 / input_side as f64),
        avg_context_ratio: totals_acc.avg_context_ratio,
        hosts_with_row_count_requests: hosts_with_row_count_requests.clone(),
        // #197:合计的可信度跟着最弱的那台主机走
        requests_are_row_counts: !hosts_with_row_count_requests.is_empty(),
        cross_host_shared_sessions,
        cross_host_duplicate_tokens,
    };
    Ok(FleetSummary {
        totals,
        by_host,
        host_source,
    })
}

pub fn query_fleet_metrics_in(
    base: &Path,
    host: Option<&str>,
    source: Option<&str>,
    model: Option<&str>,
    ds: Option<i64>,
    de: Option<i64>,
    exclude_hosts: &[String],
) -> Result<FleetMetrics> {
    let de = bounded_de(de);
    let per_host = read_fleet_batches(base, host, exclude_hosts)?;
    let mut by_host = Vec::with_capacity(per_host.len());
    let mut combined: Vec<RecordBatch> = Vec::new();
    for FleetHostBatches {
        host: host_name,
        batches,
        requests_are_row_counts,
        ..
    } in &per_host
    {
        let m = rust_compute_metrics(batches, source, model, ds, de)?;
        by_host.push(FleetHostMetrics {
            host: host_name.clone(),
            requests: m.totals.requests,
            requests_are_row_counts: *requests_are_row_counts,
            avg_duration_ms: m.totals.avg_duration_ms,
            avg_ttft_ms: m.totals.avg_ttft_ms,
            cache_hit_rate: m.totals.cache_hit_rate,
            output_input_ratio: m.totals.output_input_ratio,
            avg_input_per_req: m.totals.avg_input_per_req,
            avg_output_per_req: m.totals.avg_output_per_req,
        });
        combined.extend(batches.iter().cloned());
    }
    let mut totals = rust_compute_metrics(&combined, source, model, ds, de)?.totals;
    // issue #165:totals 标志必须是 by_host 的并——combine_totals 曾硬编码
    // false,与同响应 by_host[].requests_are_row_counts=true 直接矛盾。
    totals.requests_are_row_counts = by_host.iter().any(|h| h.requests_are_row_counts);
    Ok(FleetMetrics { by_host, totals })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Source;

    /// issue #214:名册=白名单 不变量。TIMELINE_SOURCES 曾是手工名册,#41
    /// 只扩到 18,此后新增的 mirasim/dsh/catpaw 静默丢出 per-source 拆分
    /// (token 计入 total 却无归属列)。这条测试把「新来源必须同时进名册」
    /// 钉死——下一个新源漏登记会在 CI 上炸,而不是在用户账本上炸。
    #[test]
    fn timeline_roster_covers_source_names() {
        assert_eq!(
            TIMELINE_SOURCES.len(),
            crate::SOURCE_NAMES.len(),
            "名册长度必须等于 SOURCE_NAMES(当前 {} vs {})",
            TIMELINE_SOURCES.len(),
            crate::SOURCE_NAMES.len()
        );
        for name in crate::SOURCE_NAMES {
            assert!(
                TIMELINE_SOURCES.contains(name),
                "来源 {name} 在 SOURCE_NAMES 里但不在 TIMELINE_SOURCES——timeline 的 per-source 拆分会静默丢它(#214)"
            );
        }
        assert_eq!(
            TIMELINE_SOURCES.as_slice(),
            crate::SOURCE_NAMES,
            "名册顺序必须与 SOURCE_NAMES 一致"
        );
    }

    /// issue #214:端到端——含 dsh 行的账本,timeline 的 total 必须等于
    /// Σ(per-source 列),且 dsh 列逐位承载。
    #[test]
    fn timeline_per_source_columns_carry_every_token() {
        let dir = std::env::temp_dir().join(format!("tb_tl214_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("data.parquet");
        let ts = crate::cn_midnight(1) + 3600;
        let rec = |src: Source, unsplit: u64, inp: u64| TokenRecord {
            source: src,
            model: "m".into(),
            input_tokens: inp,
            output_tokens: 0,
            cache_read_tokens: 0,
            cache_creation_tokens: 0,
            unsplit_tokens: unsplit,
            timestamp: ts,
            session_id: None,
            project: String::new(),
            sidechain: false,
            duration_ms: None,
            ttft_ms: None,
            credits: 0.0,
            context_ratio: 0.0,
            record_id: None,
            merge_key: None,
            request_count: 1,
        };
        let batch = records_to_batch(&[
            ("a".to_string(), rec(Source::Dsh, 1000, 0)),
            ("b".to_string(), rec(Source::Claude, 0, 500)),
            ("c".to_string(), rec(Source::CatPaw, 300, 0)),
            ("d".to_string(), rec(Source::Mirasim, 0, 200)),
        ]);
        write_parquet(&path, &batch).unwrap();
        let store = Store::with_path(path.clone());
        let buckets = store
            .query_timeline(TimelineMode::Daily, None, None, None, None, false)
            .unwrap();
        assert_eq!(buckets.len(), 1);
        let b = &buckets[0];
        assert_eq!(b.dsh_tokens, 1000);
        assert_eq!(b.catpaw_tokens, 300);
        assert_eq!(b.mirasim_tokens, 200);
        assert_eq!(b.claude_tokens, 500);
        let sum: u64 = b.total_tokens;
        let per_source: u64 = b.dsh_tokens + b.catpaw_tokens + b.mirasim_tokens + b.claude_tokens;
        assert_eq!(sum, per_source, "Σ(per-source) 必须等于 total");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// issue #59 —— 「会话 → 工程」映射的折叠规则:一个会话取**时间戳最新
    /// 的非空** project(空值不覆盖、旧值不反超);since 之前的行不参与;
    /// 文件缺失 = 空映射而不是错误(归因是增强不是前提)。
    #[test]
    fn session_projects_fold_to_latest_nonempty_per_session() {
        let dir = std::env::temp_dir().join(format!("tb_sessproj_{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("data.parquet");
        let rec = |sid: &str, proj: &str, ts: i64| {
            (
                format!("m{ts}-{sid}-{proj}"),
                TokenRecord {
                    unsplit_tokens: 0,
                    source: Source::Zcode,
                    model: "test-model".into(),
                    input_tokens: 1,
                    output_tokens: 1,
                    cache_read_tokens: 0,
                    cache_creation_tokens: 0,
                    timestamp: ts,
                    session_id: Some(sid.into()),
                    project: proj.into(),
                    duration_ms: None,
                    ttft_ms: None,
                    credits: 0.0,
                    context_ratio: 0.0,
                    record_id: None,
                    sidechain: false,
                    merge_key: None,
                    request_count: 1,
                },
            )
        };
        let records = vec![
            rec("s1", "alpha", 1_700_000_000),
            rec("s1", "", 1_700_000_100), // 空值不覆盖非空
            rec("s1", "beta", 1_700_000_200),
            rec("s2", "", 1_700_000_300),
            rec("s3", "old", 999_000_000), // 窗口之前
        ];
        write_parquet(&path, &records_to_batch(&records)).unwrap();
        let map = session_projects_from(&path, 1_000_000_000);
        assert_eq!(
            map.get("s1").map(String::as_str),
            Some("beta"),
            "最新非空胜出"
        );
        assert!(!map.contains_key("s2"), "纯空 project 的会话不进映射");
        assert!(!map.contains_key("s3"), "窗口之前的行不参与");
        assert!(
            session_projects_from(&dir.join("nope.parquet"), 0).is_empty(),
            "缺文件 = 空映射"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// R102: with every source switched off, a sync must do exactly nothing —
    /// zero imports across the board, the disabled roster echoed back, and
    /// the ledger untouched. On a machine with real agent logs this also
    /// proves the gates fire (an ungated sync would collect real rows).
    #[test]
    fn sync_with_all_sources_disabled_imports_nothing() {
        let _guard = crate::TEST_ENV_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let dir = crate::unique_test_dir("tb_sync_all_off");
        std::fs::create_dir_all(&dir).unwrap();
        std::env::set_var("TOKENBUDDY_HOME", &dir);
        let cfg = crate::quota::QuotaConfig {
            alert: None,
            collectors: vec![],
            disabled_sources: crate::SOURCE_NAMES.iter().map(|s| s.to_string()).collect(),
        };
        crate::quota::save_config(&cfg).unwrap();

        let store = Store::open().unwrap();
        let r = store.sync().unwrap();
        let imported = r.claude_imported as u64
            + r.opencode_imported as u64
            + r.mimo_imported as u64
            + r.zcode_imported as u64
            + r.pi_imported as u64
            + r.qoder_imported as u64
            + r.workbuddy_imported as u64
            + r.minimax_imported as u64
            + r.hermes_imported as u64
            + r.codex_imported as u64
            + r.gemini_imported as u64
            + r.qwen_imported as u64
            + r.cline_imported as u64
            + r.kimi_imported as u64
            + r.amp_imported as u64;
        assert_eq!(imported, 0, "a fully disabled roster must collect nothing");
        assert_eq!(r.disabled_sources.len(), crate::SOURCE_NAMES.len());
        assert_eq!(store.record_count().unwrap(), 0, "ledger must stay empty");

        std::env::remove_var("TOKENBUDDY_HOME");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// R11: a flat weekday rhythm with one 10x spike flags exactly that day;
    /// short baselines never judge.
    #[test]
    fn anomaly_detection_flags_spikes_only() {
        let mut days: Vec<(String, u64)> = Vec::new();
        // Five Mondays, ~1000 tokens each; the sixth explodes.
        let base = chrono::NaiveDate::from_ymd_opt(2026, 7, 6).unwrap(); // a Monday
        for w in 0..5 {
            days.push((
                (base + chrono::Duration::weeks(w))
                    .format("%Y-%m-%d")
                    .to_string(),
                1000, // identical rhythm → MAD 0, the spike still flags
            ));
        }
        let spike_date = (base + chrono::Duration::weeks(5))
            .format("%Y-%m-%d")
            .to_string();
        days.push((spike_date.clone(), 10_000));

        let report = detect_daily_anomalies(&days);
        assert_eq!(report.checked_days, 6);
        assert_eq!(report.flagged.len(), 1, "only the spike flags");
        assert_eq!(report.flagged[0].date, spike_date);
        assert_eq!(report.flagged[0].baseline_median, 1000);
    }

    /// issue #79:基线中位为 0 时 z 无量纲,raw_z 给 null(JSON null)而不是
    /// f64::MAX;MAD 为 0 的爆表行(raw_z 无穷)同样 null——复盘表打印时
    /// 落成「—」,不再出现 14 行 z 有 13 行同为一个天文数字的假秩序。
    /// 基线真实(mad>0)的行 raw_z 是 Some 原值,量级对比可用。
    #[test]
    fn anomaly_raw_z_is_null_without_a_real_baseline_and_some_otherwise() {
        // Saturday 基线全 0(整窗没干活),随后一个爆表周六:median=0 → raw_z null。
        let sat = chrono::NaiveDate::from_ymd_opt(2026, 7, 11).unwrap();
        let mut days: Vec<(String, u64)> = Vec::new();
        for w in 0..4 {
            days.push((
                (sat + chrono::Duration::weeks(w))
                    .format("%Y-%m-%d")
                    .to_string(),
                0_u64,
            ));
        }
        days.push((
            (sat + chrono::Duration::weeks(4))
                .format("%Y-%m-%d")
                .to_string(),
            4882_u64,
        ));
        let report = detect_daily_anomalies(&days);
        let hit = report.flagged.last().expect("爆表周六应被标记");
        assert_eq!(hit.baseline_median, 0);
        assert!(
            hit.raw_z.is_none(),
            "零基线 z 无量纲,必须是 null: {:?}",
            hit.raw_z
        );
        assert_eq!(hit.ratio, None, "0 基线下倍数同样无定义");

        // 基线有真差异:raw_z 是 Some 原值(可能 > CAP,但真实)。
        let mut days: Vec<(String, u64)> = Vec::new();
        let tokens = [1_000_u64, 1_300, 900, 1_100, 1_200];
        for (w, t) in tokens.iter().enumerate() {
            days.push((
                (sat + chrono::Duration::weeks(w as i64))
                    .format("%Y-%m-%d")
                    .to_string(),
                *t,
            ));
        }
        days.push((
            (sat + chrono::Duration::weeks(5))
                .format("%Y-%m-%d")
                .to_string(),
            20_000_u64,
        ));
        let report = detect_daily_anomalies(&days);
        let hit = report.flagged.last().expect("爆表周六应被标记");
        let z = hit.raw_z.expect("有真实基线的行必须有 z 原值");
        assert!(z.is_finite());
        assert!(hit.ratio.is_some());
    }

    /// issue #84:model 过滤是精确匹配,不是子串——`MiniMax-M3` 是
    /// `MiniMax-M3.1-Flash-Preview` 的前缀,子串语义把 B 的账算给 A
    /// (实测多算 12% token)且 HTTP 200 无提示。
    #[test]
    fn model_filter_is_exact_not_substring() {
        let dir = std::env::temp_dir().join(format!("tb-model-exact-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("data.parquet");
        let base = 1_788_800_000;
        let rec = |model: &str, tokens: u64| {
            (
                format!("{model}-{base}"),
                TokenRecord {
                    unsplit_tokens: 0,
                    source: Source::Claude,
                    model: model.to_string(),
                    input_tokens: tokens,
                    output_tokens: 0,
                    cache_read_tokens: 0,
                    cache_creation_tokens: 0,
                    timestamp: base,
                    session_id: None,
                    project: String::new(),
                    sidechain: false,
                    duration_ms: None,
                    ttft_ms: None,
                    credits: 0.0,
                    context_ratio: 0.0,
                    record_id: None,
                    merge_key: None,
                    request_count: 1,
                },
            )
        };
        let records = vec![
            rec("MiniMax-M3", 10),
            rec("MiniMax-M3.1-Flash-Preview", 100),
        ];
        write_parquet(&path, &records_to_batch(&records)).unwrap();
        let store = Store::with_path(path);
        let q = |m: &str| {
            store
                .query_summary(None, Some(m), None, None)
                .unwrap()
                .total_tokens
        };
        assert_eq!(q("MiniMax-M3"), 10, "精确名只算自己");
        assert_eq!(q("MiniMax-M3.1-Flash-Preview"), 100);
        assert_eq!(q("-M3"), 0, "任意片段不再命中(曾是子串)");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Weekday stratification: 10x above *Saturday* history is not judged by
    /// Monday's quiet rhythm.
    #[test]
    fn anomaly_baselines_are_weekday_stratified() {
        let monday = chrono::NaiveDate::from_ymd_opt(2026, 7, 6).unwrap();
        let saturday = chrono::NaiveDate::from_ymd_opt(2026, 7, 11).unwrap();
        let mut days: Vec<(String, u64)> = Vec::new();
        for w in 0..4 {
            days.push((
                (monday + chrono::Duration::weeks(w))
                    .format("%Y-%m-%d")
                    .to_string(),
                100_u64,
            ));
            days.push((
                (saturday + chrono::Duration::weeks(w))
                    .format("%Y-%m-%d")
                    .to_string(),
                9_000_u64,
            ));
        }
        let report = detect_daily_anomalies(&days);
        assert!(report.flagged.is_empty(), "each weekday judged by itself");
    }

    /// R8: 5h window segmentation — a window expires WINDOW_SECS after its
    /// first request; the next request opens a new one.
    #[test]
    fn segment_windows_groups_by_five_hour_expiry() {
        let five_h = WINDOW_SECS;
        // issue #115:第三维是 request_count 权重——聚合行(权重>1)的请求
        // 计入窗口请求数,不再是行数。
        let rows = vec![
            (1000, 100, 1),
            (2000, 50, 30),
            (1000 + five_h + 1, 7, 1), // previous window expired → new one
            (1000 + five_h + 2, 3, 2),
        ];
        let w = segment_windows(&rows);
        assert_eq!(w, vec![(1000, 150, 31), (1000 + five_h + 1, 10, 3)]);
    }

    #[test]
    fn percentile90_interpolates_and_handles_tiny_samples() {
        assert_eq!(percentile90(&mut []), 0);
        assert_eq!(percentile90(&mut [42]), 42);
        // [10, 20, 30, 100]: rank = 0.9*3 = 2.7 → 30 + 0.7*(100-30) = 79
        assert_eq!(percentile90(&mut [30, 10, 100, 20]), 79);
    }

    /// R8 end to end on a temp store: open window, week totals and the P90
    /// reference come out of the same parquet the dashboard reads.
    #[test]
    fn query_windows_reports_open_window_and_p90_reference() {
        let dir = std::env::temp_dir().join(format!("tb-win-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("data.parquet");

        let five_h = WINDOW_SECS;
        // 相对墙钟播种(6h 前):#93 的 open 语义与 #101 的 data_now 钳制都
        // 以「现在」为准,固定 2027 时间戳的种子会自带未来行。
        let base = crate::now_ts() - 6 * 3600;
        let mut records: Vec<(String, TokenRecord)> = Vec::new();
        let push = |ts: i64, tokens: u64, records: &mut Vec<(String, TokenRecord)>| {
            let r = TokenRecord {
                unsplit_tokens: 0,
                source: Source::Claude,
                model: "m".into(),
                input_tokens: tokens,
                output_tokens: 0,
                cache_read_tokens: 0,
                cache_creation_tokens: 0,
                timestamp: ts,
                session_id: None,
                project: String::new(),
                duration_ms: None,
                ttft_ms: None,
                credits: 0.0,
                context_ratio: 0.0,
                record_id: None,
                sidechain: false,
                merge_key: None,
                request_count: 1,
            };
            records.push((format!("k{ts}_{tokens}"), r));
        };
        push(base, 500, &mut records);
        push(base + 3600, 100, &mut records);
        push(base + five_h + 60, 200, &mut records);
        push(base - 29 * 86_400, 1_000_000, &mut records);
        let batch = records_to_batch(&records);
        write_parquet(&path, &batch).unwrap();

        let store = Store::with_path(path.clone());
        let facts = store.query_windows().expect("facts");

        assert_eq!(facts.data_now, base + five_h + 60);
        let open = facts.open_window.expect("window B is open");
        assert_eq!(open.window_start, base + five_h + 60);
        assert_eq!(open.window_end, base + five_h + 60 + five_h);
        assert_eq!(open.window_tokens, 200);
        assert_eq!(facts.week_tokens, 800);
        assert_eq!(facts.week_requests, 3);
        assert_eq!(facts.max_5h_tokens, 600);
        // rank 0.9 over [200, 600] → 200 + 0.9*400 = 560
        assert_eq!(facts.p90_5h_tokens, 560);
        assert!(facts.p90_ratio.unwrap() < 1.0);
        assert!(facts.hours_to_p90.unwrap() > 0.0);
        // Issue #33: the rate is the full-window average (window_tokens/5h),
        // not tokens divided by the seconds elapsed since the window opened —
        // a window seconds old with one big burst reported a 6000x rate.
        assert!((open.burn_per_hour - 200.0 / 5.0).abs() < 1e-9);
        // issue #225:窗口族响应必须携带降级标志(合成账本有 request_count
        // 列,false);此前 /api/windows 与 /api/summary 对同一账本一真一默。
        assert!(!facts.requests_are_row_counts);
        assert!(!open.requests_are_row_counts);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn unsplit_only_ledger_is_visible_in_every_rollup() -> Result<()> {
        // issue #97 行为门禁:一笔「只有 unsplit_tokens 有值」的账(妙手形态),
        // 必须在 forecast/anomalies 的按日聚合里可见——手工四项相加的旁路曾
        // 让它在 forecast/anomalies 中静默归零(总量口径却是对的)。
        // issue #99 补 windows:query_windows_for 走 parquet 裸列、不经 SourceRow,
        // #97 的访问器收口覆盖不到它——请求数进了窗口、token 一字不动。
        let dir = std::env::temp_dir().join(format!("tb-unsplit-{}", std::process::id()));
        std::fs::create_dir_all(&dir)?;
        let path = dir.join("data.parquet");
        let today = crate::cn_midnight(0) + 3600;
        let mk = |ts: i64, unsplit: u64| TokenRecord {
            source: Source::CatPaw,
            model: "unsplit".into(),
            input_tokens: 0,
            output_tokens: 0,
            cache_read_tokens: 0,
            cache_creation_tokens: 0,
            unsplit_tokens: unsplit,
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
        let mut today_row = mk(today, 5_550_000);
        today_row.session_id = Some("acct_test".into());
        let records = vec![
            ("a".into(), today_row),
            ("b".into(), mk(today - 5 * 86_400, 1_031_719)),
        ];
        write_parquet(&path, &records_to_batch(&records))?;
        let store = Store::with_path(path);

        // forecast:本周(今天那桶)必须含 5.55M。
        let f = store.query_week_forecast()?;
        assert!(
            f.week_so_far >= 5_550_000,
            "week_so_far {} 漏了今天的 unsplit 账",
            f.week_so_far
        );
        // anomalies:今天的量进按日聚合(today_tokens)。
        let a = store.query_anomalies()?;
        assert_eq!(a.today_tokens, 5_550_000);
        // insights:按会话维度也必须认(issue #103——SessionAcc.unsplit 曾
        // 声明而未累加,rhythm 认了 900M、sessions 报 0,同响应自相矛盾)。
        let ins = store.query_insights(None, None, None, None, 100)?;
        let row = ins
            .sessions
            .iter()
            .find(|r| r.source == "catpaw")
            .expect("catpaw session row must exist");
        assert_eq!(row.total_tokens, 5_550_000);
        let qs = store.query_summary(None, None, None, None)?;
        eprintln!(
            "DEBUG summary total={} by_source={}",
            qs.total_tokens,
            qs.by_source.len()
        );
        assert_eq!(qs.total_tokens, 6_581_719);
        // windows:两行都在滚动 7 天内,周量 = 五列之和;5h 峰值必须被 5.55M 那笔刷到。
        let w = store.query_windows()?;
        assert_eq!(w.week_requests, 2);
        assert_eq!(
            w.week_tokens, 6_581_719,
            "week_tokens {} 漏了 unsplit 账(请求数进了窗口,token 没进)",
            w.week_tokens
        );
        assert_eq!(
            w.max_5h_tokens, 5_550_000,
            "max_5h_tokens {} 没被 unsplit 账刷新",
            w.max_5h_tokens
        );
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }

    #[test]
    fn unsplit_only_open_window_counts_its_tokens() -> Result<()> {
        // issue #99 证据 D:open_window 锚在最后一条数据上(#93),当那一行是妙手
        // 形态(四个拆分列全 0、只有 unsplit_tokens)时,窗口曾被它锚住却给出
        // window_requests 1 / window_tokens 0 / 燃速 0——窗口不但漏了它,还被它改坏,
        // p90_ratio 与 hours_to_p90 跟着归 None。
        let dir = std::env::temp_dir().join(format!("tb-unsplit-open-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir)?;
        let path = dir.join("data.parquet");
        let rec = TokenRecord {
            source: Source::CatPaw,
            model: "unsplit".into(),
            input_tokens: 0,
            output_tokens: 0,
            cache_read_tokens: 0,
            cache_creation_tokens: 0,
            unsplit_tokens: 900_000_000,
            timestamp: crate::now_ts() - 600,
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
        let records = vec![("a".into(), rec)];
        write_parquet(&path, &records_to_batch(&records))?;
        let store = Store::with_path(path);

        let facts = store.query_windows()?;
        let open = facts
            .open_window
            .expect("a request 10 minutes ago must open a window");
        assert_eq!(open.window_requests, 1);
        assert_eq!(
            open.window_tokens, 900_000_000,
            "open window anchored on the unsplit row must carry its tokens"
        );
        assert!(
            open.burn_per_hour > 0.0,
            "burn rate must not read 0/h for a 900M window"
        );
        assert_eq!(facts.max_5h_tokens, 900_000_000);
        assert!(
            facts.p90_ratio.is_some(),
            "p90_ratio must not collapse to None when the open window has tokens"
        );
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }

    #[test]
    fn stale_ledger_has_no_open_window() -> Result<()> {
        // issue #93:「开放窗口」锚在最后一条数据上——数据停更 19 小时后,
        // 一个早已过期的 5h 窗口仍顶着 open_window 之名产出 hours_to_p90。
        // 窗口过期必须 = None,而不是把历史窗口冒充当前窗口。
        let dir = std::env::temp_dir().join(format!("tb-stalewin-{}", std::process::id()));
        std::fs::create_dir_all(&dir)?;
        let path = dir.join("data.parquet");
        let mk = |ts: i64, tokens: u64| TokenRecord {
            unsplit_tokens: 0,
            source: Source::Claude,
            model: "m".into(),
            input_tokens: tokens,
            output_tokens: 0,
            cache_read_tokens: 0,
            cache_creation_tokens: 0,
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
        let stale = crate::now_ts() - 24 * 3600;
        let records = vec![("a".into(), mk(stale, 1_000_000))];
        write_parquet(&path, &records_to_batch(&records))?;
        let store = Store::with_path(path);

        let facts = store.query_windows()?;
        assert_eq!(facts.data_now, stale);
        assert!(
            facts.open_window.is_none(),
            "window ended 19h ago must not be reported as open"
        );
        assert!(facts.hours_to_p90.is_none());
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }

    /// R112: `query_windows_for` filters by source without changing what a
    /// window *is* — the gateway panel and the global window panel must agree
    /// on boundaries, so the scoped call defers to the same segmentation.
    #[test]
    fn query_windows_for_scopes_to_one_source() {
        let dir = std::env::temp_dir().join(format!("tb-win-src-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("data.parquet");

        // issue #108:windows 读路径剔除 ts>now 的行——夹具的时间戳必须落
        // 在过去且窗口未过期(5h 窗),否则 open_window 是 None 而非断言目标。
        let base = crate::now_ts() - 2 * 3600;
        let mk = |src: Source, ts: i64, tokens: u64| {
            (
                format!("{ts}_{tokens}_{}", src.as_str()),
                TokenRecord {
                    unsplit_tokens: 0,
                    source: src,
                    model: "m".into(),
                    input_tokens: tokens,
                    output_tokens: 0,
                    cache_read_tokens: 0,
                    cache_creation_tokens: 0,
                    timestamp: ts,
                    session_id: None,
                    project: String::new(),
                    duration_ms: None,
                    ttft_ms: None,
                    credits: 0.0,
                    context_ratio: 0.0,
                    record_id: None,
                    sidechain: false,
                    merge_key: None,
                    request_count: 1,
                },
            )
        };
        let records = vec![
            mk(Source::Claude, base, 500),
            mk(Source::Claude, base + 60, 100),
            mk(Source::Gateway, base + 120, 7),
            mk(Source::Gateway, base + 180, 3),
        ];
        write_parquet(&path, &records_to_batch(&records)).unwrap();

        let store = Store::with_path(path);
        let all = store.query_windows().expect("all");
        let gw = store.query_windows_for(Some("gateway")).expect("gateway");
        let claude = store.query_windows_for(Some("claude")).expect("claude");

        // Scoped windows are segmented by the same rule over that source's own
        // rows, so a source whose first request comes later opens its window
        // later. What must not change is the *shape*: 5h from the first row,
        // and the tokens still partition against the unscoped total.
        let all_w = all.open_window.as_ref().expect("all window");
        let gw_w = gw.open_window.as_ref().expect("gateway window");
        let cl_w = claude.open_window.as_ref().expect("claude window");
        assert_eq!(all_w.window_end - all_w.window_start, WINDOW_SECS);
        assert_eq!(gw_w.window_end - gw_w.window_start, WINDOW_SECS);
        assert_eq!(cl_w.window_end - cl_w.window_start, WINDOW_SECS);
        assert_eq!(all_w.window_start, base);
        assert_eq!(cl_w.window_start, base, "claude 的首笔就是 base");
        assert_eq!(gw_w.window_start, base + 120, "gateway 首笔晚 120s");
        assert_eq!(gw_w.window_tokens, 10);
        assert_eq!(cl_w.window_tokens, 600);
        // Totals partition: scoped sums add up to the unscoped total.
        assert_eq!(gw_w.window_tokens + cl_w.window_tokens, all_w.window_tokens);
        assert_eq!(gw.week_requests, 2);
        // A source with no rows is "no data", not "zero usage".
        let empty = store.query_windows_for(Some("qoder")).expect("qoder");
        assert!(empty.open_window.is_none());
        assert_eq!(empty.week_tokens, 0);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn windows_ignore_future_rows_before_segmenting() {
        // issue #108:#104 把未来日期(锚该日 CN 00:00)的行放回账本后,
        // windows 若不先剔未来行就分段,会产出「还没开始」的窗口,open 判据
        // 对未来 start 恒真,它顶着 open_window 之名让 hours_to_p90 变负。
        let dir = temp_dir("winfuture");
        let path = dir.join("data.parquet");
        let base = crate::now_ts() - 3 * 3600;
        let future = crate::now_ts() + 23 * 3600;
        let mk = |ts: i64, tokens: u64| TokenRecord {
            unsplit_tokens: 0,
            source: Source::Claude,
            model: "m".into(),
            input_tokens: tokens,
            output_tokens: 0,
            cache_read_tokens: 0,
            cache_creation_tokens: 0,
            timestamp: ts,
            session_id: None,
            project: String::new(),
            duration_ms: None,
            ttft_ms: None,
            credits: 0.0,
            context_ratio: 0.0,
            record_id: None,
            sidechain: false,
            merge_key: None,
            request_count: 1,
        };
        write_parquet(
            &path,
            &records_to_batch(&[
                ("a".to_string(), mk(base, 500)),
                ("b".to_string(), mk(future, 900_000_000)),
            ]),
        )
        .unwrap();
        let store = Store::with_path(path);
        let facts = store.query_windows().expect("windows");
        let w = facts.open_window.as_ref().expect("open window");
        assert!(
            w.window_start <= crate::now_ts(),
            "开放窗口不得锚在未来: {w:?}"
        );
        assert_eq!(w.window_tokens, 500, "未来行的 token 不得计入");
        assert_eq!(facts.week_tokens, 500);
        // issue #114:hours_to_p90 **允许为负**——当期窗口已超 28 天 P90 时
        // (p - tokens)/burn < 0 是正确语义(仪表盘特判「已超过你自己的 P90
        // 节奏」),不得当不变量断言。本断言只要求有限值(非 NaN/inf)。
        assert!(
            facts.hours_to_p90.map_or(true, |h| h.is_finite()),
            "hours_to_p90 必须是有限值: {:?}",
            facts.hours_to_p90
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    fn sample_records(n: usize) -> Vec<(String, TokenRecord)> {
        (0..n)
            .map(|i| {
                let r = TokenRecord {
                    unsplit_tokens: 0,
                    source: Source::Claude,
                    model: "test-model".into(),
                    input_tokens: 10,
                    output_tokens: 5,
                    cache_read_tokens: 0,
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

    /// R5: a corrupt data.parquet with a readable snapshot is restored from
    /// it; with no snapshot it is moved aside so the store starts fresh.
    #[test]
    fn corrupt_parquet_is_repaired_from_snapshot_or_moved_aside() {
        let dir = std::env::temp_dir().join(format!("tb-repair-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let data = dir.join("data.parquet");

        // Case 1: no snapshot — corrupt file is moved aside, path is free.
        std::fs::write(&data, b"definitely not parquet").unwrap();
        repair_corrupt_parquet(&data);
        assert!(!data.exists(), "corrupt file must be moved aside");
        assert_eq!(
            std::fs::read_dir(&dir).unwrap().count(),
            1,
            "kept for forensics"
        );

        // Case 2: a readable snapshot exists — it is copied over the store.
        let snap = dir.join("data.20260901-000000.snap.parquet");
        write_parquet(&snap, &records_to_batch(&sample_records(3))).unwrap();
        std::fs::write(&data, b"garbage again").unwrap();
        repair_corrupt_parquet(&data);
        assert!(parquet_opens(&data), "store must open after repair");
        assert_eq!(parquet_row_count(&data), 3, "restored snapshot rows");

        // Case 3: healthy file — untouched.
        repair_corrupt_parquet(&data);
        assert_eq!(parquet_row_count(&data), 3);

        let _ = std::fs::remove_dir_all(&dir);
    }

    /// R5: the newest readable snapshot wins — an older one is skipped, and a
    /// corrupt newest one is skipped in favour of an older readable one.
    #[test]
    fn newest_readable_snapshot_prefers_newest_that_opens() {
        let dir = std::env::temp_dir().join(format!("tb-snap-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        let old = dir.join("data.20260901-000000.snap.parquet");
        write_parquet(&old, &records_to_batch(&sample_records(1))).unwrap();
        // A newer snapshot that is itself corrupt must not be selected.
        let new_corrupt = dir.join("data.20260902-000000.snap.parquet");
        std::fs::write(&new_corrupt, b"junk").unwrap();

        let picked = newest_readable_snapshot(&dir).expect("old snapshot is readable");
        assert_eq!(picked, old);

        let _ = std::fs::remove_dir_all(&dir);
    }

    /// Issues #35/#41: timeRange=Nd must answer with exactly N CN calendar
    /// days (quiet days included as empty buckets), and every ledger source
    /// — not just the nine from the 12-source era — gets a `*_tokens` field,
    /// so the stacked segments can sum to total_tokens.
    #[test]
    fn timeline_pads_nd_days_and_splits_all_sources() {
        let dir = std::env::temp_dir().join(format!("tb-tl-pad-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("data.parquet");

        let today = crate::cn_midnight(0) + 3600; // today, CN morning
        let mk = |src: Source, ts: i64| {
            (
                format!("k{src}_{ts}"),
                TokenRecord {
                    unsplit_tokens: 0,
                    source: src,
                    model: "m".into(),
                    input_tokens: 100,
                    output_tokens: 10,
                    cache_read_tokens: 0,
                    cache_creation_tokens: 0,
                    timestamp: ts,
                    session_id: None,
                    project: String::new(),
                    duration_ms: None,
                    ttft_ms: None,
                    credits: 0.0,
                    context_ratio: 0.0,
                    record_id: None,
                    sidechain: false,
                    merge_key: None,
                    request_count: 1,
                },
            )
        };
        // today: claude + codex + amp; four days ago: qwen only. Days
        // between stay quiet and must still appear.
        let records = vec![
            mk(Source::Claude, today),
            mk(Source::Codex, today + 60),
            mk(Source::Amp, today + 120),
            mk(Source::Qwen, today - 4 * 86_400),
        ];
        write_parquet(&path, &records_to_batch(&records)).unwrap();
        let store = Store::with_path(path.clone());

        let buckets = store
            .query_timeline(
                TimelineMode::Daily,
                None,
                None,
                Some(crate::cn_midnight(6)),
                None,
                true,
            )
            .unwrap();
        // #111 回归:生产 REST 路径带着 #108 的排他上界(de=now)来,补零
        // 必须照样生效——旧闸门(de.is_none())在这条路上恒为假,曾让
        // 7d 只回有数据的 2 天。
        let bounded = store
            .query_timeline(
                TimelineMode::Daily,
                None,
                None,
                Some(crate::cn_midnight(6)),
                Some(crate::now_ts()),
                true,
            )
            .unwrap();
        assert_eq!(bounded.len(), 7, "有上界的 Nd 窗口仍须精确 7 桶");
        assert_eq!(
            bounded.iter().filter(|b| b.total_tokens == 0).count(),
            5,
            "5 个安静日以空桶出现"
        );
        assert_eq!(buckets.len(), 7, "timeRange=7d → exactly 7 daily buckets");
        assert_eq!(buckets.last().unwrap().label, crate::cn_day_label(today));
        let last = buckets.last().unwrap();
        assert_eq!(last.claude_tokens, 110);
        assert_eq!(last.codex_tokens, 110);
        assert_eq!(last.amp_tokens, 110);
        assert_eq!(last.gateway_tokens, 0);
        let quiet = &buckets[buckets.len() - 4];
        assert_eq!(quiet.total_tokens, 0, "quiet day padded as empty bucket");

        // Without a timeRange the sparse has-data shape is unchanged.
        let sparse = store
            .query_timeline(TimelineMode::Daily, None, None, None, None, false)
            .unwrap();
        assert_eq!(sparse.len(), 2);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn timeline_labels_match_the_sql_formats() {
        // 2026-09-08 21:35 CST (1_788_874_500 is 13:35 UTC).
        let ts = 1_788_874_500;
        assert_eq!(bucket_label(TimelineMode::Hourly, ts), "2026-09-08 21:00");
        assert_eq!(bucket_label(TimelineMode::Daily, ts), "2026-09-08");
        // issue #152:ISO 周号(旧 %W 语义差 1 周曾标 W36)。
        assert_eq!(bucket_label(TimelineMode::Weekly, ts), "2026-W37");
        assert_eq!(bucket_label(TimelineMode::Monthly, ts), "2026-09");
        // Buckets break at 00:00 CST, not UTC midnight: 15:59 UTC is still
        // 23:59 of the same CST day, 16:00 UTC opens the next one.
        assert_eq!(
            bucket_label(TimelineMode::Daily, 1_788_883_199),
            bucket_label(TimelineMode::Daily, ts)
        );
        assert_ne!(
            bucket_label(TimelineMode::Daily, 1_788_883_200),
            bucket_label(TimelineMode::Daily, ts)
        );
    }

    #[test]
    fn weekly_labels_follow_iso8601_semantics_across_year_edges() {
        // issue #152:周标签是 ISO-8601(ISO 年 + ISO 周号)——跨年周拿单一
        // 标签,不再出现非法的 W00。
        // 2027-01-01 is a Friday → ISO 2026-W53(2026 年有 53 个 ISO 周)。
        let jan1_2027 = 1_798_761_600 + 12 * 3600;
        assert_eq!(bucket_label(TimelineMode::Weekly, jan1_2027), "2026-W53");
        // 2024-01-01 was a Monday → ISO 2024-W01.
        let jan1_2024 = 1_704_067_200 + 12 * 3600;
        assert_eq!(bucket_label(TimelineMode::Weekly, jan1_2024), "2024-W01");
        // 2026-01-01 was a Thursday → ISO 2026-W01(W01 = 2025-12-29~2026-01-04);
        // 2026-01-05(周一)已是 W02——ISO 年初的短周归 W01,不产生 W00。
        let jan1_2026 = 1_767_225_600 + 12 * 3600;
        let jan5_2026 = 1_767_571_200 + 12 * 3600;
        assert_eq!(bucket_label(TimelineMode::Weekly, jan1_2026), "2026-W01");
        assert_eq!(bucket_label(TimelineMode::Weekly, jan5_2026), "2026-W02");
    }

    fn rec(source: Source, ts: i64, input: u64, record_id: Option<&str>) -> TokenRecord {
        TokenRecord {
            unsplit_tokens: 0,
            source,
            model: "test-model".to_string(),
            input_tokens: input,
            output_tokens: 1,
            cache_read_tokens: 0,
            cache_creation_tokens: 0,
            timestamp: ts,
            session_id: Some("s1".to_string()),
            project: String::new(),
            duration_ms: None,
            ttft_ms: None,
            credits: 0.0,
            context_ratio: 0.0,
            record_id: record_id.map(|s| s.to_string()),
            sidechain: false,
            merge_key: None,
            request_count: 1,
        }
    }

    fn claude_key(r: &TokenRecord) -> String {
        format!("cl_{}_{}", r.timestamp, r.input_tokens)
    }

    #[test]
    fn median_u64_handles_odd_even_and_empty() {
        assert_eq!(median_u64(&[]), 0);
        assert_eq!(median_u64(&[7]), 7);
        assert_eq!(median_u64(&[5, 1, 9]), 5);
        assert_eq!(median_u64(&[4, 1]), 2, "偶数取中间两数均值");
        assert_eq!(median_u64(&[3, 1, 9, 5]), 4);
    }

    #[test]
    fn anomaly_alert_side_channel_flags_today_without_polluting_the_list() -> Result<()> {
        // issue #71:flagged 的判定窗剔除今天(#28),推送侧若在同一列表里找
        // 今天永远落空——R82 的 anomaly alert 从未触发过。today_flagged 是
        // 把今天追加进窗跑同一判据的独立评估:命中则 Some,列表口径不变。
        let dir = std::env::temp_dir().join(format!("tb-anotoday-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("data.parquet");

        let today = crate::cn_midnight(0) + 3600;
        let mk = |ts: i64, tokens: u64, k: String| {
            (
                k,
                TokenRecord {
                    unsplit_tokens: 0,
                    source: Source::Zcode,
                    model: "m".into(),
                    input_tokens: tokens,
                    output_tokens: 0,
                    cache_read_tokens: 0,
                    cache_creation_tokens: 0,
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
        // 只有今天有量:同星期历史全 0 → 基线中位 0,今天的量必然命中判据。
        let records = vec![mk(today, 2_000_000, "t".into())];
        let batch = records_to_batch(&records);
        write_parquet(&path, &batch).unwrap();
        let store = Store::with_path(path);

        let report = store.query_anomalies()?;
        assert!(report.today_excluded);
        assert!(
            !report.flagged.iter().any(|d| d.date == report.today),
            "列表口径:今天不进 flagged(#28)"
        );
        assert!(
            report.today_flagged.is_some(),
            "推送口径:今天单独评估应命中(基线全 0 + 今天有量)"
        );
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }

    #[test]
    fn pivot_and_active_time_survive_a_ledger_without_project_column() -> Result<()> {
        // issue #67：手机端迁移后的账本文件没有 project 列，无条件
        // index_of("project")? 让 /api/pivot 与 /api/active-time 对任意参数
        // 组合 500。列要按可缺读，缺失 = 无工程标签，不是致命错误。
        let dir = std::env::temp_dir().join(format!("tb-noproj-{}", std::process::id()));
        std::fs::create_dir_all(&dir)?;
        let path = dir.join("data.parquet");

        let schema = Schema::new(vec![
            Field::new("source", DataType::Utf8, false),
            Field::new("model", DataType::Utf8, false),
            Field::new("input_tokens", DataType::Int64, false),
            Field::new("output_tokens", DataType::Int64, false),
            Field::new("cache_read_tokens", DataType::Int64, false),
            Field::new("cache_creation_tokens", DataType::Int64, false),
            Field::new("timestamp", DataType::Int64, false),
        ]);
        let batch = RecordBatch::try_new(
            Arc::new(schema),
            vec![
                Arc::new(StringArray::from(vec!["hermes"])),
                Arc::new(StringArray::from(vec!["m"])),
                Arc::new(Int64Array::from(vec![1000])),
                Arc::new(Int64Array::from(vec![500])),
                Arc::new(Int64Array::from(vec![0])),
                Arc::new(Int64Array::from(vec![0])),
                Arc::new(Int64Array::from(vec![crate::now_ts()])),
            ],
        )?;
        write_parquet(&path, &batch)?;
        let store = Store::with_path(path);

        let pivot = store.query_pivot(None, None)?;
        assert!(
            pivot.rows.is_empty(),
            "无 project 列 → 无可归因行，但不报错"
        );
        let at = store.query_active_time(None, None)?;
        assert!(
            !at.days.is_empty() && at.by_project.is_empty(),
            "缺 project 列：时长照算（days 不依赖标签），工程拆分为空"
        );
        let _ = std::fs::remove_dir_all(&dir);
        Ok(())
    }

    #[test]
    fn week_forecast_two_frames_over_seeded_days() {
        use super::*;
        let dir = std::env::temp_dir().join(format!("tb-fc-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("data.parquet");

        let today = crate::cn_midnight(0);
        let weekday = cn_weekday_offset(crate::now_ts()); // 0=Mon..6=Sun
        let week_start = today - weekday * 86_400;
        let mut records: Vec<(String, TokenRecord)> = Vec::new();
        let push = |ts: i64, tokens: u64, k: String, out: &mut Vec<(String, TokenRecord)>| {
            out.push((
                k,
                TokenRecord {
                    unsplit_tokens: 0,
                    source: Source::Zcode,
                    model: "m".into(),
                    input_tokens: tokens,
                    output_tokens: 0,
                    cache_read_tokens: 0,
                    cache_creation_tokens: 0,
                    timestamp: ts + 3600,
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
            ));
        };
        // 本周之前的 28 天(week_start-1d .. week_start-28d)各 10M:以周一边界
        // 为锚,无论今天星期几都严格在本周之前,前 28 天中位 = 10M。
        // (原先按「今天-N 天」播种,N=2 起在周二以后会落进本周——
        // 2026-09-30 周三实测炸出,测试只有周一/周二能过。)
        for i in 1..=28 {
            push(
                week_start - i as i64 * 86_400 + 3600,
                10_000_000,
                format!("d{i}"),
                &mut records,
            );
        }
        // 本周至今:周一部 20M + 今天 5M。周一 week_start==today,两行落同一
        // 时段在窗口内叠加;其余日子分别落在周一与今天,求和同值。原版
        // `if weekday > 0` 跳过周一播种,周一实际只有 5M——每逢周一必炸
        // (2026-10-05 周一实测炸出,与 09-30 周三炸出的是同一测试的姊妹坑)。
        // issue #112 之后 week_so_far 有上界(t <= now):播种必须落在过去,
        // 否则凌晨(墙钟 < 今天 01:00)跑测试时「今天」行是真未来行,被正确
        // 剔除。锚 00:00 整——恒在当天且恒 <= 墙钟,任何时刻跑都稳定。
        push(week_start, 20_000_000, "w-mon".into(), &mut records);
        push(today, 5_000_000, "w-today".into(), &mut records);

        let batch = records_to_batch(&records);
        write_parquet(&path, &batch).unwrap();
        let store = Store::with_path(path);

        let f = store.query_week_forecast().unwrap();
        assert_eq!(f.prior_28d_median_daily, 10_000_000);
        assert_eq!(f.days_elapsed, weekday + 1);
        // 周至今 = w-mon(周一部 20M;周一当天则与今天同行时段,叠加) +
        // 今天 5M → 两种情形都是 25M。
        let expected_week = 25_000_000;
        assert_eq!(f.week_so_far, expected_week);
        // 按自己节奏:week + 中位 × days_left。
        let left = 7 - (weekday + 1);
        assert_eq!(
            f.projected_own_rhythm,
            expected_week + 10_000_000 * left as u64
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn summary_splits_subagent_from_mainline() {
        use super::*;
        let dir = std::env::temp_dir().join(format!("tb-sc-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("data.parquet");
        let base = 1_788_800_000;
        let mk = |ts: i64, sc: bool, inp: u64, k: String| {
            (
                k,
                TokenRecord {
                    unsplit_tokens: 0,
                    source: Source::Claude,
                    model: "m".into(),
                    input_tokens: inp,
                    output_tokens: 0,
                    cache_read_tokens: 0,
                    cache_creation_tokens: 0,
                    timestamp: ts,
                    session_id: None,
                    project: String::new(),
                    duration_ms: None,
                    ttft_ms: None,
                    credits: 0.0,
                    context_ratio: 0.0,
                    sidechain: sc,
                    record_id: None,
                    merge_key: None,
                    request_count: 1,
                },
            )
        };
        let records = vec![
            mk(base, false, 1_000, "m1".into()),
            mk(base + 60, true, 300, "m2".into()),
            mk(base + 120, true, 200, "m3".into()),
        ];
        let batch = records_to_batch(&records);
        write_parquet(&path, &batch).unwrap();
        let store = Store::with_path(path);

        let sum = store.query_summary(None, None, None, None).unwrap();
        assert_eq!(sum.total_requests, 3, "totals unchanged by attribution");
        assert_eq!(sum.total_tokens, 1_500);
        assert_eq!(sum.subagent_tokens, 500);
        assert_eq!(sum.subagent_requests, 2);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// 旧 parquet 没有 sidechain 列:migrate/align 后默认 false,
    /// 读取不炸、拆分为零。
    #[test]
    fn old_parquet_without_sidechain_aligns_to_false() {
        use super::*;
        let dir = std::env::temp_dir().join(format!("tb-sc-old-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("data.parquet");
        let base = 1_788_800_000;
        // 用当前 schema 写入后,直接构造一个"缺列"的 batch 验证 align。
        let records = vec![(
            "k".to_string(),
            TokenRecord {
                unsplit_tokens: 0,
                source: Source::Claude,
                model: "m".into(),
                input_tokens: 10,
                output_tokens: 0,
                cache_read_tokens: 0,
                cache_creation_tokens: 0,
                timestamp: base,
                session_id: None,
                project: String::new(),
                duration_ms: None,
                ttft_ms: None,
                credits: 0.0,
                context_ratio: 0.0,
                sidechain: true,
                record_id: None,
                merge_key: None,
                request_count: 1,
            },
        )];
        let full = records_to_batch(&records);
        // 投掉 sidechain 列,模拟旧文件。
        let schema = full.schema().clone();
        let idx = schema.index_of("sidechain").unwrap();
        let fields: Vec<_> = schema
            .fields()
            .iter()
            .enumerate()
            .filter(|(i, _)| *i != idx)
            .map(|(_, f)| f.clone())
            .collect();
        let cols: Vec<_> = full
            .columns()
            .iter()
            .enumerate()
            .filter(|(i, _)| *i != idx)
            .map(|(_, c)| c.clone())
            .collect();
        let old_schema = Schema::new(fields);
        let old_batch = RecordBatch::try_new(Arc::new(old_schema), cols).unwrap();
        write_parquet(&path, &old_batch).unwrap();

        let store = Store::with_path(path);
        migrate_parquet_schema(&store.parquet_path).unwrap();
        let sum = store.query_summary(None, None, None, None).unwrap();
        assert_eq!(sum.total_requests, 1);
        assert_eq!(sum.subagent_tokens, 0, "missing column aligns to false");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// issue #19：旧账本文件（没有 `unsplit_tokens` 列）必须照常读——
    /// 缺列对齐为 0（non-null + 默认值口径），总量不受影响。
    #[test]
    fn old_parquet_without_unsplit_column_aligns_to_zero() {
        use super::*;
        let dir = std::env::temp_dir().join(format!("tb-unsplit-old-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("data.parquet");
        let mut r = rec(Source::Claude, 1_788_800_000, 10, None);
        r.output_tokens = 0; // rec() 固定带 1 个 output，这里清零好算总量
        r.unsplit_tokens = 0;
        let records = vec![("k".to_string(), r)];
        // 投掉 unsplit_tokens 列，模拟 v0.5.x 之前的文件。
        write_legacy_file(&path, &records, &["unsplit_tokens"]);

        let store = Store::with_path(path);
        migrate_parquet_schema(&store.parquet_path).unwrap();
        let sum = store.query_summary(None, None, None, None).unwrap();
        assert_eq!(sum.total_requests, 1);
        assert_eq!(sum.total_unsplit_tokens, 0, "缺列必须对齐为 0");
        assert_eq!(sum.total_tokens, 10, "总量不受新列影响");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// issue #110:启动时账本已经降级的形态必须可见。迁移在 open() 里把
    /// 缺列补成默认值(request_count 补 1),之后任何活 footer 检查读到的
    /// 都是「已愈合」的文件——#102 的 ledger_schema_missing 在这条路径上
    /// 恒为空,请求数塌成行数却无一处说破。open 前的缺列快照 + Summary
    /// 对称标志 + 迁移痕迹三件套在这里一并验收。
    #[test]
    fn open_snapshots_pre_migration_degradation_and_summary_flags_row_counts() {
        let _guard = crate::TEST_ENV_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let dir = crate::unique_test_dir("tb_open_degraded");
        std::fs::create_dir_all(&dir).unwrap();
        // 13 列降级文件:#110 实测同款(缺 request_count/unsplit_tokens/
        // project/sidechain),模拟老实例重写过的共享账本。
        let recs = vec![(
            "k1".to_string(),
            rec(Source::Hermes, 1_788_800_000, 10, None),
        )];
        write_legacy_file(
            &dir.join("data.parquet"),
            &recs,
            &["request_count", "unsplit_tokens", "project", "sidechain"],
        );
        std::env::set_var("TOKENBUDDY_HOME", &dir);

        let store = Store::open().expect("open must heal the degraded file, not fail");

        // ① 启动路径的降级信号:迁移前快照非空,活检查(文件已愈合)为空。
        let at_open = store.ledger_missing_at_open();
        assert!(
            at_open.contains(&"request_count".to_string()),
            "open 前缺列快照必须含 request_count: {at_open:?}"
        );
        assert!(
            store.ledger_schema_missing().is_empty(),
            "迁移后文件已愈合,活检查为空"
        );
        // ② 与 Fleet 侧对称的标志。issue #144 改判:标志只描述**当前文件**,
        // 迁移愈合后(数字已是加权值)不再恒 true——单向闩锁是假阳性,且与
        // 同主机 Fleet 路径结论相反。「启动时曾降级」由 ① 的快照与 ③ 的
        // 迁移痕迹记录,不绑架当前数字的可信度。
        // issue #174 改判(对 #144 的再修正):迁移回填的 request_count=1
        // 意味着这些行的请求数**就是行数**——数字并没有自愈,标志必须
        // 保持 true,直到 sync_full 从采集源重推导。持久化进 state.json,
        // 重启后仍可见。
        assert!(
            store.requests_are_row_counts(),
            "迁移回填的行请求数就是行数,标志不得复位(#174)"
        );
        let sum = store.query_summary(None, None, None, None).unwrap();
        assert!(sum.requests_are_row_counts);
        // ③ 迁移痕迹事后可查:一条记录,列出了那次迁移补了哪些列。
        let migrations = store.ledger_migrations();
        assert_eq!(migrations.len(), 1, "本次 open 触发了恰好一次迁移");
        let added = migrations[0].added_columns.as_ref().unwrap();
        assert!(added.contains(&"request_count".to_string()), "{added:?}");
        assert!(migrations[0].backup.starts_with("data.parquet.bak-"));

        std::env::remove_var("TOKENBUDDY_HOME");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// issue #110:.bak 只增不减曾无任何策略(生产已积 2 份,趋势无限)。
    /// open 时的保留上限把最旧的清掉,最新的留给人恢复。
    #[test]
    fn open_prunes_migration_backups_beyond_retention() {
        let _guard = crate::TEST_ENV_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let dir = crate::unique_test_dir("tb_bak_retention");
        std::fs::create_dir_all(&dir).unwrap();
        std::env::set_var("TOKENBUDDY_HOME", &dir);

        let recs = vec![(
            "k1".to_string(),
            rec(Source::Zcode, 1_788_800_000, 10, None),
        )];
        write_parquet(&dir.join("data.parquet"), &records_to_batch(&recs)).unwrap();
        // 7 个历史 bak(超出保留上限 5),epoch 秒定宽,名字字典序即时间序。
        let base = 1_700_000_000;
        for i in 0..7 {
            std::fs::write(
                dir.join(format!("data.parquet.bak-{}", base + i as u64)),
                b"old backup",
            )
            .unwrap();
        }

        let store = Store::open().unwrap();
        let left: Vec<String> = store
            .ledger_migrations()
            .iter()
            .map(|m| m.backup.clone())
            .collect();
        assert_eq!(left.len(), 5, "保留上限 5,实际剩 {left:?}");
        // 列表新→旧:留的是最新 5 个,最旧的 base+0/base+1 被清掉。
        assert_eq!(left[0], format!("data.parquet.bak-{}", base + 6));
        assert_eq!(
            left.last().unwrap(),
            &format!("data.parquet.bak-{}", base + 2)
        );

        std::env::remove_var("TOKENBUDDY_HOME");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// issue #19：没有拆分的总量进总量口径，但**不进** input/output/cache
    /// ——按输入排序的榜不该被一个「没有输入/输出之分」的来源污染。
    #[test]
    fn unsplit_tokens_count_in_the_total_but_not_in_input() {
        use super::*;
        let dir = std::env::temp_dir().join(format!("tb-unsplit-sum-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("data.parquet");
        let mut r = rec(Source::CatPaw, 1_788_800_000, 0, None);
        r.output_tokens = 0;
        r.unsplit_tokens = 1000;
        r.model = "unsplit".into();
        let records = vec![("catpaw_acct_2026-10-18_0".to_string(), r)];
        write_parquet(&path, &records_to_batch(&records)).unwrap();

        let store = Store::with_path(path);
        let sum = store.query_summary(None, None, None, None).unwrap();
        assert_eq!(sum.total_tokens, 1000, "总量必须含未拆分的部分");
        assert_eq!(sum.total_input_tokens, 0, "未拆分不得冒充输入 token");
        assert_eq!(sum.total_output_tokens, 0);
        assert_eq!(sum.total_unsplit_tokens, 1000);
        let row = sum
            .by_source
            .iter()
            .find(|r| r.source == "catpaw")
            .expect("catpaw 行");
        assert_eq!(row.input_tokens, 0);
        assert_eq!(row.unsplit_tokens, 1000);
        assert_eq!(row.requests, 1);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// 写一个「老 schema」账本：当前 schema 去掉 drop 里点名的列。
    fn write_legacy_file(path: &std::path::Path, records: &[(String, TokenRecord)], drop: &[&str]) {
        let full = records_to_batch(records);
        let fields: Vec<_> = full
            .schema()
            .fields()
            .iter()
            .filter(|f| !drop.contains(&f.name().as_str()))
            .map(|f| f.as_ref().clone())
            .collect();
        let cols: Vec<Arc<dyn Array>> = fields
            .iter()
            .map(|f| full.column_by_name(f.name()).unwrap().clone())
            .collect();
        write_parquet(
            path,
            &RecordBatch::try_new(Arc::new(Schema::new(fields)), cols).unwrap(),
        )
        .unwrap();
    }

    #[test]
    fn migration_pads_request_count_to_one_and_leaves_backup() {
        let dir = crate::unique_test_dir("tb_migrate_pad");
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("data.parquet");
        let recs = vec![
            (
                "k1".to_string(),
                rec(Source::Zcode, 1_788_800_000, 10, None),
            ),
            (
                "k2".to_string(),
                rec(Source::Zcode, 1_788_800_005, 20, None),
            ),
        ];
        write_legacy_file(&path, &recs, &["request_count"]);
        migrate_parquet_schema(&path).unwrap();
        let batches = rust_read_parquet(&path).unwrap();
        let req = batches[0]
            .column_by_name("request_count")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        // #74:补 1 不补 0 —— 0 会被 row_requests 的 .max(1) 静默吞掉,
        // 还会让 sync 的零值自检失去判据。
        assert_eq!(req.value(0), 1);
        assert_eq!(req.value(1), 1);
        let has_backup = std::fs::read_dir(&dir).unwrap().any(|e| {
            e.unwrap()
                .file_name()
                .to_string_lossy()
                .starts_with("data.parquet.bak-")
        });
        assert!(has_backup, "破坏性迁移必须在同目录留快照");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn sync_repairs_zero_request_counts_and_reports_hermes_zeros() {
        let _guard = crate::TEST_ENV_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let dir = crate::unique_test_dir("tb_repair_zero");
        std::fs::create_dir_all(&dir).unwrap();
        std::env::set_var("TOKENBUDDY_HOME", &dir);
        let cfg = crate::quota::QuotaConfig {
            alert: None,
            collectors: vec![],
            disabled_sources: crate::SOURCE_NAMES.iter().map(|s| s.to_string()).collect(),
        };
        crate::quota::save_config(&cfg).unwrap();

        // 损伤账本(#74 的遗产):hermes 与 zcode 各一行 request_count=0。
        // records_to_batch 写侧有 max(1) 钳位,损伤只能来自迁移填充,
        // 所以零值列要手工构造。
        let mut records = vec![
            (
                "hermes_a".to_string(),
                rec(Source::Hermes, 1_788_800_000, 100, Some("a")),
            ),
            (
                "zc_1".to_string(),
                rec(Source::Zcode, 1_788_800_001, 100, None),
            ),
            (
                "zc_2".to_string(),
                rec(Source::Zcode, 1_788_800_002, 100, None),
            ),
        ];
        records[0].1.request_count = 0;
        records[1].1.request_count = 0;
        let path = dir.join("data.parquet");
        let batch = records_to_batch(&records);
        let schema = batch.schema();
        let zeros: Arc<dyn Array> = Arc::new(Int64Array::from(vec![0, 0, 1]));
        let cols: Vec<Arc<dyn Array>> = schema
            .fields()
            .iter()
            .map(|f| {
                if f.name() == "request_count" {
                    zeros.clone()
                } else {
                    batch.column_by_name(f.name()).unwrap().clone()
                }
            })
            .collect();
        write_parquet(&path, &RecordBatch::try_new(schema, cols).unwrap()).unwrap();

        let store = Store::open().unwrap();
        let r = store.sync().unwrap();
        assert!(
            r.errors
                .iter()
                .any(|e| e.source == "ledger" && e.message.contains("hermes")),
            "hermes 零值必须报进 last_sync_errors，实际: {:?}",
            r.errors
        );
        let batches = rust_read_parquet(&path).unwrap();
        let req = batches[0]
            .column_by_name("request_count")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        // 非 hermes 行就地修成 1;hermes 行的真值只在 state.db,不能拍脑袋填,
        // 保留 0 等替换语义回填并靠上报说话。
        assert_eq!(req.value(1), 1, "zcode 零值行应被自愈为 1");
        assert_eq!(req.value(2), 1);
        assert_eq!(req.value(0), 0, "hermes 零值行留给替换回填,不得伪造");

        std::env::remove_var("TOKENBUDDY_HOME");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// #74 端到端:12 列老账本(缺 request_count 等列) + hermes state.db,
    /// 升级路径上请求数不得塌陷 —— 这是 #74 的验收口径。
    #[test]
    fn issue_74_upgrade_path_keeps_request_weights() {
        let _guard = crate::TEST_ENV_LOCK
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let dir = crate::unique_test_dir("tb_issue74");
        let hermes_home = crate::unique_test_dir("tb_issue74_hermes");
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::create_dir_all(&hermes_home).unwrap();
        std::env::set_var("TOKENBUDDY_HOME", &dir);
        std::env::set_var("HERMES_HOME", &hermes_home);
        let cfg = crate::quota::QuotaConfig {
            alert: None,
            collectors: vec![],
            disabled_sources: crate::SOURCE_NAMES
                .iter()
                .filter(|n| **n != "hermes")
                .map(|s| s.to_string())
                .collect(),
        };
        crate::quota::save_config(&cfg).unwrap();

        // 事发形态:hermes 聚合行的真实权重(579/3)只存在于 state.db,
        // 账本里没有任何 request_count 列。
        let path = dir.join("data.parquet");
        let legacy = vec![
            (
                "hermes_a".to_string(),
                rec(Source::Hermes, 1_788_800_000, 1000, Some("a")),
            ),
            (
                "hermes_b".to_string(),
                rec(Source::Hermes, 1_788_800_100, 2000, Some("b")),
            ),
            (
                "zc_1".to_string(),
                rec(Source::Zcode, 1_788_800_050, 100, None),
            ),
        ];
        write_legacy_file(
            &path,
            &legacy,
            &[
                "request_count",
                "project",
                "cache_creation_tokens",
                "sidechain",
                "subagent",
            ],
        );

        let conn = rusqlite::Connection::open(hermes_home.join("state.db")).unwrap();
        conn.execute_batch(
            "CREATE TABLE session_model_usage (
                session_id TEXT NOT NULL, model TEXT NOT NULL,
                billing_provider TEXT NOT NULL DEFAULT '', billing_base_url TEXT NOT NULL DEFAULT '',
                billing_mode TEXT NOT NULL DEFAULT '', task TEXT NOT NULL DEFAULT '',
                api_call_count INTEGER NOT NULL DEFAULT 0,
                input_tokens INTEGER NOT NULL DEFAULT 0, output_tokens INTEGER NOT NULL DEFAULT 0,
                cache_read_tokens INTEGER NOT NULL DEFAULT 0, cache_write_tokens INTEGER NOT NULL DEFAULT 0,
                reasoning_tokens INTEGER NOT NULL DEFAULT 0,
                first_seen REAL, last_seen REAL,
                PRIMARY KEY (session_id, model, billing_provider, billing_base_url, billing_mode, task));",
        )
        .unwrap();
        for (sid, calls, input, output, cache_read, cache_write, seen) in [
            ("s1", 579, 1000, 200, 300, 40, 1790502430.0),
            ("s2", 3, 500, 100, 50, 10, 1790500300.0),
        ] {
            conn.execute(
                "INSERT INTO session_model_usage (session_id, model, task, api_call_count,
                    input_tokens, output_tokens, cache_read_tokens, cache_write_tokens,
                    first_seen, last_seen)
                 VALUES (?1, 'm', '', ?2, ?3, ?4, ?5, ?6, 1790499854.0, ?7)",
                rusqlite::params![sid, calls, input, output, cache_read, cache_write, seen],
            )
            .unwrap();
        }

        let store = Store::open().unwrap();
        let r = store.sync().unwrap();
        assert_eq!(
            store.record_count().unwrap(),
            3,
            "hermes 替换语义:2 新鲜聚合行 + 1 zcode 行,不得翻倍"
        );
        let sum = store.query_summary(None, None, None, None).unwrap();
        assert_eq!(
            sum.total_requests, 583,
            "#74 验收:579+3+1 —— 升级+sync 后请求数必须回到上游真值,实际: {}",
            sum.total_requests
        );
        assert!(
            r.errors.is_empty(),
            "账本健康时 last_sync_errors 必须为空: {:?}",
            r.errors
        );
        let has_backup = std::fs::read_dir(&dir).unwrap().any(|e| {
            e.unwrap()
                .file_name()
                .to_string_lossy()
                .starts_with("data.parquet.bak-")
        });
        assert!(has_backup, "升级路径的迁移必须留快照");

        std::env::remove_var("TOKENBUDDY_HOME");
        std::env::remove_var("HERMES_HOME");
        let _ = std::fs::remove_dir_all(&dir);
        let _ = std::fs::remove_dir_all(&hermes_home);
    }

    #[test]
    fn session_archetype_thresholds_and_single_request() {
        let base = 1_788_800_000;
        // 单发:1 条请求,跨度再大也是单发。
        assert_eq!(session_archetype(base, base + 9_999, 1), "单发");
        assert_eq!(session_archetype(base, base, 0), "单发");
        // 快问:<5 分钟。
        assert_eq!(session_archetype(base, base + 4 * 60, 3), "快问");
        assert_eq!(
            session_archetype(base + 100, base, 2),
            "快问",
            "零跨度多请求也是快问"
        );
        // 标准:5–30 分钟(恰 5 分钟即标准,恰 30 分钟仍是标准)。
        assert_eq!(session_archetype(base, base + 5 * 60, 3), "标准");
        assert_eq!(session_archetype(base, base + 1_800, 3), "标准");
        // 深度:30 分钟–2 小时。
        assert_eq!(session_archetype(base, base + 1_801, 5), "深度");
        assert_eq!(session_archetype(base, base + 7_200, 5), "深度");
        // 马拉松:>2 小时。
        assert_eq!(session_archetype(base, base + 7_201, 9), "马拉松");
    }

    #[test]
    fn context_latest_keeps_newest_per_source_and_skips_zero() {
        let dir = std::env::temp_dir().join(format!("tb-ctx-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("data.parquet");
        let base = 1_788_800_000;
        let mut records: Vec<(String, TokenRecord)> = Vec::new();
        let push =
            |ts: i64, src: Source, ratio: f64, k: &str, out: &mut Vec<(String, TokenRecord)>| {
                out.push((
                    k.to_string(),
                    TokenRecord {
                        unsplit_tokens: 0,
                        source: src,
                        model: "m".into(),
                        input_tokens: 10,
                        output_tokens: 0,
                        cache_read_tokens: 0,
                        cache_creation_tokens: 0,
                        timestamp: ts,
                        session_id: None,
                        project: String::new(),
                        duration_ms: None,
                        ttft_ms: None,
                        credits: 0.0,
                        context_ratio: ratio,
                        record_id: None,
                        sidechain: false,
                        merge_key: None,
                        request_count: 1,
                    },
                ));
            };
        push(base, Source::Qoder, 0.30, "q1", &mut records);
        push(base + 60, Source::Qoder, 0.55, "q2", &mut records);
        // 更新但零 ratio:不参与(未上报 ≠ 0)。
        push(base + 120, Source::Qoder, 0.0, "q3", &mut records);
        push(base + 30, Source::Codex, 0.82, "c1", &mut records);

        let batch = records_to_batch(&records);
        write_parquet(&path, &batch).unwrap();
        let store = Store::with_path(path);

        let latest = store.query_context_latest().unwrap();
        let qoder = latest.iter().find(|c| c.source == "qoder").unwrap();
        assert_eq!(qoder.ratio, 0.55, "newest non-zero reading wins");
        let codex = latest.iter().find(|c| c.source == "codex").unwrap();
        assert_eq!(codex.ratio, 0.82);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn active_time_segments_bursts_and_splits_per_key() {
        use super::*;
        let dir = std::env::temp_dir().join(format!("tb-active-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("data.parquet");

        let base = 1_788_800_000; // some UTC morning
        let mut records: Vec<(String, TokenRecord)> = Vec::new();
        let push =
            |ts: i64, _src: &str, proj: &str, k: String, out: &mut Vec<(String, TokenRecord)>| {
                let r = TokenRecord {
                    unsplit_tokens: 0,
                    source: Source::Zcode,
                    model: "m".into(),
                    input_tokens: 10,
                    output_tokens: 0,
                    cache_read_tokens: 0,
                    cache_creation_tokens: 0,
                    timestamp: ts,
                    session_id: None,
                    project: proj.into(),
                    duration_ms: None,
                    ttft_ms: None,
                    credits: 0.0,
                    context_ratio: 0.0,
                    record_id: None,
                    sidechain: false,
                    merge_key: None,
                    request_count: 1,
                };
                out.push((k, r));
            };
        // 会话 A:0s、600s、1200s(间隔 600 ≤ 900 同段)→ 段跨度 1200s
        push(base, "zcode", "proj1", format!("a{}", base), &mut records);
        push(
            base + 600,
            "zcode",
            "proj1",
            format!("a{}", base + 600),
            &mut records,
        );
        push(
            base + 1200,
            "zcode",
            "proj1",
            format!("a{}", base + 1200),
            &mut records,
        );
        // 间隔 901s:新段(边界语义:≤900 同段,>900 断)
        push(
            base + 2101,
            "zcode",
            "proj1",
            format!("a{}", base + 2101),
            &mut records,
        );
        // 另一来源同刻并行:来源拆分独立计
        push(
            base + 2101,
            "opencode",
            "proj2",
            format!("b{}", base + 2101),
            &mut records,
        );

        let batch = records_to_batch(&records);
        write_parquet(&path, &batch).unwrap();
        let store = Store::with_path(path.clone());

        let at = store.query_active_time(None, None).unwrap();
        assert_eq!(at.burst_gap_secs, 900);
        // 日合计:1200 + 0(2101 段只有单点,跨度 0)+ opencode 单点 0 → 1200s
        let total: u64 = at.days.iter().map(|d| d.active_secs).sum();
        assert_eq!(total, 1200, "single-point bursts contribute zero span");
        // issue #207:日轴补零后静默日也是桶(bursts=0),有 burst 的日才有值。
        assert!(at.days.iter().filter(|d| d.bursts > 0).count() >= 1);

        // 补零契约:窗口 3 个自然日,只有中间那天有 burst → 精确 3 桶,
        // 两端静默日 active_secs=0(此前稀疏形状只回 1 桶,按位置 join 错位)。
        let ds = crate::cn_midnight(3);
        let at3 = store
            .query_active_time(Some(ds), Some(crate::cn_midnight(0) + 86_400))
            .unwrap();
        assert_eq!(
            at3.days.len(),
            4,
            "窗口内每个 CN 自然日占一桶: {}",
            at3.days
                .iter()
                .map(|d| d.day.clone())
                .collect::<Vec<_>>()
                .join(",")
        );
        assert!(at3.days.iter().all(|d| d.active_secs == 0));
        // 来源拆分:zcode 1200,opencode 0(被 filter 掉)
        let zc = at.by_source.iter().find(|s| s.key == "zcode").unwrap();
        assert_eq!(zc.active_secs, 1200);
        assert!(
            !at.by_source.iter().any(|s| s.key == "opencode"),
            "zero-span slices hidden"
        );
        // 项目拆分:proj1 有值;proj2 单点 0 被隐藏
        assert!(at
            .by_project
            .iter()
            .any(|p| p.key == "proj1" && p.active_secs == 1200));

        let _ = std::fs::remove_dir_all(&dir);
    }

    /// One-pass sanity over the insights panels: CST hour bucketing, daily
    /// cache hit rate, session aggregation with the context fill the masked
    /// source reports.
    #[test]
    fn insights_bucket_hours_days_sessions_and_context_fill() {
        // 2026-09-08 13:35 UTC == 21:35 CST: the rhythm histogram must file
        // this under hour 21, not 13.
        let ts = 1_788_874_500;
        let mut q1 = rec(Source::Qoder, ts, 0, Some("q1"));
        q1.credits = 2.0;
        q1.context_ratio = 0.5;
        q1.session_id = Some("sess-q".to_string());
        let mut q2 = rec(Source::Qoder, ts + 120, 0, Some("q2"));
        q2.credits = 1.0;
        q2.context_ratio = 0.25;
        q2.session_id = Some("sess-q".to_string());
        let mut cl = rec(Source::Claude, ts + 60, 100, Some("c1"));
        cl.output_tokens = 50;
        cl.cache_read_tokens = 100;
        cl.session_id = Some("sess-c".to_string());

        let batch = records_to_batch(&[
            ("m1".to_string(), q1),
            ("m2".to_string(), q2),
            ("m3".to_string(), cl),
        ]);
        let d = rust_compute_insights(&[batch], None, None, None, None).unwrap();

        assert_eq!(d.rhythm.len(), 24);
        assert_eq!(d.rhythm[21].hour, 21, "hour field must carry the CST hour");
        // claude 100+50+100; the two qoder rows carry no tokens, but the
        // helper's default output_tokens=1 still counts → 250 + 2.
        assert_eq!(d.rhythm[21].tokens, 252);
        assert_eq!(d.rhythm[21].requests, 3);
        assert_eq!(d.rhythm[13].requests, 0, "UTC hour must not be used");

        assert_eq!(d.cache_trend.len(), 1);
        let day = &d.cache_trend[0];
        assert_eq!(day.label, "2026-09-08");
        // Input side 100 fresh + 100 cached → hit rate exactly 1/2.
        assert_eq!(day.cache_hit_rate, Some(0.5));
        assert_eq!(d.cache_served_tokens, 100);

        assert_eq!(d.sessions.len(), 2);
        // Tokens first, credits as the tiebreak for masked rows.
        assert_eq!(d.sessions[0].source, "claude");
        assert_eq!(d.sessions[1].source, "qoder");
        let qs = &d.sessions[1];
        assert_eq!(qs.requests, 2);
        assert_eq!(qs.credits, 3.0);
        assert_eq!(qs.avg_context_ratio, Some(0.375));
        assert_eq!(qs.first_ts, ts);
        assert_eq!(qs.last_ts, ts + 120);
        // The parquet path never fabricates runtime counts; the merge in
        // `query_insights` fills them, and flags BYOK-only rows instead.
        assert_eq!(qs.user_prompts, None);
        assert_eq!(qs.tool_calls, None);
        assert!(!qs.from_runtime);

        assert_eq!(d.context_fill_trend.len(), 1);
        assert_eq!(d.context_fill_trend[0].requests, 2);
        assert_eq!(d.context_fill_avg, Some(0.375));
    }

    /// 会话级速度 = Σoutput / Σ(duration − ttft),与 MiniMax Code TUI 的
    /// `⚡ N tok/s` 同款:分母是解码窗口,不是墙钟跨度,也不是全长请求。
    #[test]
    fn session_speed_divides_output_by_the_decode_window() {
        let ts = 1_788_874_500;
        // Two timed calls: 1000 output over a 2000ms decode window
        // (5000ms request, 3000ms waiting for the first token) and 3000
        // output over 3000ms (6000ms request, 3000ms prefill).
        let mut a = rec(Source::MiniMax, ts, 10, Some("a"));
        a.output_tokens = 1_000;
        a.session_id = Some("s-speed".to_string());
        a.duration_ms = Some(5_000);
        a.ttft_ms = Some(3_000);
        let mut b = rec(Source::MiniMax, ts + 10, 10, Some("b"));
        b.output_tokens = 3_000;
        b.session_id = Some("s-speed".to_string());
        b.duration_ms = Some(6_000);
        b.ttft_ms = Some(3_000);

        let batch = records_to_batch(&[("a".into(), a), ("b".into(), b)]);
        let d = rust_compute_insights(&[batch], None, None, None, None).unwrap();
        let s = &d.sessions[0];
        // (1000 + 3000) / ((2000 + 3000) / 1000) = 4000 / 5 = 800
        let speed = s.output_tok_per_s.expect("timed session has a speed");
        assert!((speed - 800.0).abs() < 1e-9, "got {speed}");
        assert_eq!(s.speed_requests, 2);
        // The wall-clock span here is 10s, which would have read as 400 tok/s.
        // Prefill is the whole difference, and it must not be counted as
        // generation time.
        assert_eq!(s.last_ts - s.first_ts, 10);
    }

    /// 没有耗时的来源必须显式缺席,不能报 0 —— 0 会被读成"慢到不动"。
    #[test]
    fn sessions_without_timing_report_no_speed() {
        let ts = 1_788_874_500;
        // duration only, no ttft: the prefill wait is unknown, so the decode
        // window cannot be isolated.
        let mut a = rec(Source::Mimo, ts, 10, Some("a"));
        a.output_tokens = 5_000;
        a.duration_ms = Some(4_000);
        a.ttft_ms = None;
        // No span at all (mcode's conversation log before the store join).
        let mut b = rec(Source::MiniMax, ts + 10, 10, Some("b"));
        b.output_tokens = 5_000;
        b.session_id = Some("s2".to_string());

        let batch = records_to_batch(&[("a".into(), a), ("b".into(), b)]);
        let d = rust_compute_insights(&[batch], None, None, None, None).unwrap();
        assert_eq!(d.sessions.len(), 2);
        for s in &d.sessions {
            assert_eq!(s.output_tok_per_s, None, "{} must be absent", s.source);
            assert_eq!(s.speed_requests, 0);
            // Tokens are unaffected by the absence of timing.
            assert_eq!(s.total_tokens, 5_010);
        }
    }

    /// 批式事件:整条消息一个 chunk 吐完,解码窗口只占请求的 1%。这种行没有
    /// 可测量的生成阶段,必须整行排除,而不是靠会话级门槛去救。
    #[test]
    fn a_non_streaming_burst_is_excluded_at_the_row() {
        let ts = 1_788_874_500;
        // 735 output tokens delivered in a 74ms window, inside a 7466ms call:
        // a generation share of 0.99%.
        let mut burst = rec(Source::OpenCode, ts, 618, Some("burst"));
        burst.output_tokens = 735;
        burst.duration_ms = Some(7_466);
        burst.ttft_ms = Some(7_392);

        let batch = records_to_batch(&[("b".into(), burst.clone())]);
        let d = rust_compute_insights(&[batch], None, None, None, None).unwrap();
        let s = &d.sessions[0];
        assert_eq!(
            s.speed_requests, 0,
            "a burst whose decode is 1% of the call has no measurable window"
        );
        assert_eq!(s.output_tok_per_s, None);
        assert_eq!(s.output_tokens, 735, "the tokens are still counted");

        // Alongside real streaming it changes nothing, and the honest part
        // still reports. The burst's own 735 output must not enter the
        // numerator either.
        let mut real = rec(Source::OpenCode, ts + 10, 100, Some("real"));
        real.output_tokens = 1_000;
        real.duration_ms = Some(5_000);
        real.ttft_ms = Some(3_000);
        let mixed = records_to_batch(&[("b".into(), burst), ("r".into(), real)]);
        let d2 = rust_compute_insights(&[mixed], None, None, None, None).unwrap();
        let s2 = &d2.sessions[0];
        // Only the real call counts: 1000 / ((5000 − 3000) / 1000) = 500.
        let speed = s2
            .output_tok_per_s
            .expect("the streamed call is measurable");
        assert!((speed - 500.0).abs() < 1e-9, "got {speed}");
        assert_eq!(s2.speed_requests, 1);
        assert_eq!(s2.output_tokens, 1_735, "both requests still bill");
    }

    /// A session made only of sub-5% rows has no real generation phase left
    /// even when the summed window clears the session floor.
    #[test]
    fn a_session_of_only_marginal_rows_reports_no_speed() {
        let ts = 1_788_874_500;
        // Ten calls, each generating for 4% of its duration. Summed, the
        // window is 4.4s — well past the 1s floor — but no single call is
        // measurable, so the session has nothing to report.
        let mut records = Vec::new();
        for i in 0..10 {
            let mut r = rec(Source::OpenCode, ts + i, 500, Some(&format!("b{i}")));
            r.output_tokens = 400;
            r.duration_ms = Some(1_000);
            r.ttft_ms = Some(960);
            records.push((format!("b{i}"), r));
        }
        let batch = records_to_batch(&records);
        let d = rust_compute_insights(&[batch], None, None, None, None).unwrap();
        assert_eq!(d.sessions[0].speed_requests, 0);
        assert_eq!(d.sessions[0].output_tok_per_s, None);
        assert_eq!(d.sessions[0].output_tokens, 4_000);
    }

    /// A span whose ttft meets or passes its duration is clock skew, not a
    /// zero-length generation; such a request must not be divided by.
    #[test]
    fn an_inverted_span_is_excluded_rather_than_divided() {
        let ts = 1_788_874_500;
        let mut a = rec(Source::MiniMax, ts, 10, Some("a"));
        a.output_tokens = 2_000;
        a.duration_ms = Some(1_000);
        a.ttft_ms = Some(1_000);
        let mut b = rec(Source::MiniMax, ts + 10, 10, Some("b"));
        b.output_tokens = 2_000;
        b.duration_ms = Some(500);
        b.ttft_ms = Some(900);

        let batch = records_to_batch(&[("a".into(), a), ("b".into(), b)]);
        let d = rust_compute_insights(&[batch], None, None, None, None).unwrap();
        assert_eq!(d.sessions[0].speed_requests, 0);
        assert_eq!(d.sessions[0].output_tok_per_s, None);
        assert_eq!(d.sessions[0].output_tokens, 4_000);
    }

    /// The numerator must describe the same requests as the denominator.
    ///
    /// zcode is the live case: it fills `ttft_ms` on ~70% of its rows, so
    /// summing *every* row's output against only the timed rows' windows
    /// inflates the reported rate by roughly 1.4×. Rows without a span are
    /// counted in `output_tokens` and must stay out of the rate.
    #[test]
    fn untimed_requests_do_not_inflate_the_rate() {
        let ts = 1_788_874_500;
        // One timed call: 1000 output tokens over a 1000ms decode window.
        let mut timed = rec(Source::Zcode, ts, 10, Some("t"));
        timed.output_tokens = 1_000;
        timed.duration_ms = Some(2_000);
        timed.ttft_ms = Some(1_000);
        // One untimed call in the same session, same size. It must not move
        // the rate at all.
        let mut untimed = rec(Source::Zcode, ts + 10, 10, Some("u"));
        untimed.output_tokens = 1_000;
        untimed.duration_ms = Some(2_000);
        untimed.ttft_ms = None;

        let batch = records_to_batch(&[("t".into(), timed), ("u".into(), untimed)]);
        let d = rust_compute_insights(&[batch], None, None, None, None).unwrap();
        let s = &d.sessions[0];
        // 1000 / (1000 / 1000) = 1000 tok/s — the untimed row's 1000 output
        // tokens are excluded. Counting them would have reported 2000.
        assert_eq!(s.output_tok_per_s, Some(1000.0));
        assert_eq!(s.speed_requests, 1);
        // Both rows still bill normally.
        assert_eq!(s.output_tokens, 2_000);
        assert_eq!(s.requests, 2);
    }

    /// Two records in the *same* batch resolving to the same key must not both
    /// be appended. `existing` used to be read-only here, so during
    /// `sync_full` — where it starts empty — genuine duplicates were written.
    #[test]
    fn absorb_dedupes_within_a_single_batch() {
        let records = vec![
            rec(Source::Claude, 1_700_000_000, 100, None),
            rec(Source::Claude, 1_700_000_000, 100, None),
            rec(Source::Claude, 1_700_000_000, 200, None),
        ];
        let mut existing = HashSet::new();
        let mut new_records = Vec::new();
        let (imported, skipped) = absorb(&records, &mut existing, &mut new_records, claude_key);

        assert_eq!((imported, skipped), (2, 1));
        assert_eq!(new_records.len(), 2);
    }

    /// Hermes replacement filters superseded rows out of the old parquet by
    /// `message_id` prefix; rows from every other source and every nullable
    /// column must survive the copy untouched.
    #[test]
    fn without_message_prefix_drops_only_prefixed_rows() {
        let mut updated = rec(Source::Hermes, 1_700_000_000, 500, None);
        updated.duration_ms = Some(4_200);
        let mut replaced = rec(Source::Hermes, 1_700_000_500, 300, None);
        replaced.duration_ms = None;
        let other = rec(Source::Claude, 1_700_001_000, 100, None);
        let batch = records_to_batch(&[
            ("hermes_s1|m|a|b|c|t".to_string(), updated),
            ("hermes_s1|m|a|b|c|t2".to_string(), replaced),
            ("cl_1700001000_100".to_string(), other),
        ]);

        let filtered = without_message_prefix(&batch, "hermes_");
        assert_eq!(filtered.num_rows(), 1);
        let src = filtered
            .column_by_name("source")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let dur = filtered
            .column_by_name("duration_ms")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        let inp = filtered
            .column_by_name("input_tokens")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(src.value(0), "claude");
        assert_eq!(inp.value(0), 100);
        assert!(dur.is_null(0), "other sources keep their null duration");

        // Filtering the other side leaves both hermes rows: the prefix is
        // what names the superseded set, everything else survives verbatim.
        let kept = without_message_prefix(&batch, "cl_");
        assert_eq!(kept.num_rows(), 2);
        let src2 = kept
            .column_by_name("source")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let dur2 = kept
            .column_by_name("duration_ms")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(src2.value(0), "hermes");
        assert_eq!(src2.value(1), "hermes");
        assert_eq!(dur2.value(0), 4_200);
        assert!(
            dur2.is_null(1),
            "the superseded row's null duration is preserved"
        );
    }

    /// A collector's own `record_id` wins over the fallback key and is
    /// namespaced by source, so two sources sharing an id cannot collide.
    #[test]
    fn absorb_prefers_record_id_and_namespaces_by_source() {
        let records = vec![
            rec(Source::Zcode, 1_700_000_000, 100, Some("abc")),
            rec(Source::Pi, 1_700_000_000, 100, Some("abc")),
        ];
        let mut existing = HashSet::new();
        let mut new_records = Vec::new();
        let (imported, skipped) = absorb(&records, &mut existing, &mut new_records, claude_key);

        assert_eq!((imported, skipped), (2, 0));
        let keys: Vec<String> = new_records.iter().map(|(k, _)| k.clone()).collect();
        assert!(keys.contains(&"zcode_abc".to_string()));
        assert!(keys.contains(&"pi_abc".to_string()));
    }

    /// Pins the known weakness of the fallback key for sources that ship no
    /// `record_id`: same second + same input count collapses two distinct
    /// requests into one, and the second is dropped silently. This is the
    /// behaviour that makes `claude`/`opencode`/`mimo` under-count — kept
    /// visible rather than quietly assumed away.
    #[test]
    fn weak_fallback_key_collapses_same_second_same_input() {
        let records = vec![
            rec(Source::Claude, 1_700_000_000, 100, None),
            rec(Source::Claude, 1_700_000_000, 100, None),
        ];
        let mut existing = HashSet::new();
        let mut new_records = Vec::new();
        let (imported, skipped) = absorb(&records, &mut existing, &mut new_records, claude_key);

        assert_eq!(
            (imported, skipped),
            (1, 1),
            "the second distinct request was silently dropped"
        );
    }

    /// A key already present on disk is skipped, which is what makes
    /// incremental sync idempotent.
    #[test]
    fn absorb_skips_keys_already_in_store() {
        let records = vec![rec(Source::Claude, 1_700_000_000, 100, None)];
        let mut existing: HashSet<String> = ["cl_1700000000_100".to_string()].into_iter().collect();
        let mut new_records = Vec::new();
        let (imported, skipped) = absorb(&records, &mut existing, &mut new_records, claude_key);

        assert_eq!((imported, skipped), (0, 1));
        assert!(new_records.is_empty());
    }

    // --- Fleet aggregation ---

    fn temp_dir(tag: &str) -> PathBuf {
        let dir =
            std::env::temp_dir().join(format!("tokenbuddy-store-{tag}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).expect("temp dir should be creatable");
        dir
    }

    fn write_host_parquet(base: &Path, host: &str, records: &[(String, TokenRecord)]) {
        let dir = base.join(host);
        std::fs::create_dir_all(&dir).expect("host dir should be creatable");
        write_parquet(&dir.join("data.parquet"), &records_to_batch(records))
            .expect("golden host parquet should write");
    }

    /// Two fake hosts: alpha sends two plain claude requests, beta one
    /// request with a cache read and Qoder-style credits.
    fn golden_fleet(dir: &Path) -> Vec<(String, TokenRecord)> {
        let alpha = vec![
            (
                "a1".to_string(),
                rec(Source::Claude, 1_788_874_500, 100, None),
            ),
            (
                "a2".to_string(),
                rec(Source::Claude, 1_788_874_560, 200, None),
            ),
        ];
        let mut b1 = rec(Source::Claude, 1_788_874_520, 300, None);
        b1.cache_read_tokens = 150;
        b1.credits = 3.0;
        let beta = vec![("b1".to_string(), b1)];
        write_host_parquet(dir, "alpha", &alpha);
        write_host_parquet(dir, "beta", &beta);
        let mut all = alpha;
        all.extend(beta);
        all
    }

    /// R72 — 旧版主机(v0.5.x,parquet 没有 sidechain/project 列)与新版
    /// 主机混编:Fleet 聚合必须优雅处理(col_bool 容缺失→false),
    /// 不能因为一台没升级就把整个 Fleet 视图打挂。
    #[test]
    fn fleet_summary_tolerates_old_schema_host_files() {
        let dir = temp_dir("fleetold");
        // 旧版主机:写完新 schema 后手动投掉 sidechain/project 两列,
        // 模拟 v0.5.x 推上来的文件。
        let old_records = vec![
            (
                "o1".to_string(),
                rec(Source::Claude, 1_788_874_500, 400, None),
            ),
            (
                "o2".to_string(),
                rec(Source::Claude, 1_788_874_560, 100, None),
            ),
        ];
        let full = records_to_batch(&old_records);
        let schema = full.schema().clone();
        // issue #98:旧 schema 也没有 request_count——#74 之前的文件就是这样,
        // 之前的模拟漏了这一列,门禁在会出事的那一列上恰好是盲区。
        let drop: Vec<&str> = ["sidechain", "project", "request_count"].to_vec();
        let fields: Vec<_> = schema
            .fields()
            .iter()
            .enumerate()
            .filter(|(_, f)| !drop.contains(&f.name().as_str()))
            .map(|(_, f)| f.clone())
            .collect();
        let cols: Vec<_> = full
            .columns()
            .iter()
            .enumerate()
            .filter(|(i, _)| !drop.contains(&schema.field(*i).name().to_string().as_str()))
            .map(|(_, c)| c.clone())
            .collect();
        let old_schema = Schema::new(fields);
        let old_batch = RecordBatch::try_new(Arc::new(old_schema), cols).unwrap();
        write_host_parquet_raw(&dir, "legacy", &old_batch);

        // 新版主机:正常写,且一行权重 7——能区分「真权重」与「缺列兜底 1 凑数」。
        let mut weighted = rec(Source::Zcode, 1_788_874_570, 50, None);
        weighted.request_count = 7;
        write_host_parquet(&dir, "modern", &[("n1".to_string(), weighted)]);

        let fleet =
            query_fleet_summary_in(&dir, None, None, None, None, None, &Vec::new()).unwrap();
        assert_eq!(fleet.totals.hosts, 2, "both hosts aggregate");
        // legacy 2 行缺列按 1 → 2;modern 1 行权重 7 → 7。旧写法(每行 1)会得 3。
        assert_eq!(
            fleet.totals.requests, 9,
            "weights must be honored, not row counts"
        );
        assert_eq!(fleet.totals.total_tokens, 553, "legacy 502 + modern 51");
        // issue #98:缺列主机被显式点名,新版主机不被误标。
        assert_eq!(
            fleet.totals.hosts_with_row_count_requests,
            vec!["legacy".to_string()]
        );
        let legacy = fleet.by_host.iter().find(|h| h.host == "legacy").unwrap();
        let modern = fleet.by_host.iter().find(|h| h.host == "modern").unwrap();
        assert!(
            legacy.requests_are_row_counts,
            "legacy 的 requests 实为行数,必须标出"
        );
        assert!(!modern.requests_are_row_counts);
        assert_eq!(modern.requests, 7);
        // issue #105:legacy 老批次没有 session_id 列也不炸;存活信号取整
        // 文件最大 timestamp(此夹具两行 500/560)。
        assert_eq!(legacy.last_data_ts, Some(1_788_874_560));
        assert_eq!(modern.last_data_ts, Some(1_788_874_570));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn ledger_schema_missing_detects_column_level_degradation() {
        // issue #102:老实例按旧 schema 重写共享账本,后加列整列消失——
        // 按值查零看不到,读 footer 才看得见。
        let dir = temp_dir("schemamiss");
        let path = dir.join("data.parquet");
        let full = records_to_batch(&[(
            "k1".to_string(),
            rec(Source::Claude, 1_788_874_500, 100, None),
        )]);
        write_parquet(&path, &full).unwrap();
        let store = Store::with_path(path.clone());
        assert!(
            store.ledger_schema_missing().is_empty(),
            "完整 schema 不得报缺列"
        );

        let schema = full.schema().clone();
        let drop: Vec<&str> = ["request_count", "project", "sidechain", "unsplit_tokens"].to_vec();
        let keep = |(i, f): (usize, &Arc<Field>)| (!drop.contains(&f.name().as_str())).then_some(i);
        let idx: Vec<usize> = schema
            .fields()
            .iter()
            .enumerate()
            .filter_map(keep)
            .collect();
        let fields: Vec<_> = idx.iter().map(|&i| schema.field(i).clone()).collect();
        let cols: Vec<_> = idx.iter().map(|&i| full.column(i).clone()).collect();
        write_parquet(
            &path,
            &RecordBatch::try_new(Arc::new(Schema::new(fields)), cols).unwrap(),
        )
        .unwrap();
        let mut missing = store.ledger_schema_missing();
        missing.sort();
        let mut want = drop.clone();
        want.sort();
        assert_eq!(missing, want);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn heatmap_and_insights_day_axes_are_zero_filled() {
        // issue #148:#111 的补零只在 timeline 一条路径;heatmap(model_x_day)
        // 与 insights(cache_trend)静默只回「有流量的日」——按位置 join 错
        // 位 45/47,按点数求日均高估 1.9×。
        let dir = temp_dir("dayfill");
        let path = dir.join("data.parquet");
        let today = crate::cn_midnight(0);
        let mk = |ts: i64, tokens: u64| TokenRecord {
            unsplit_tokens: 0,
            source: Source::Claude,
            model: "m".into(),
            input_tokens: tokens,
            output_tokens: 0,
            cache_read_tokens: 0,
            cache_creation_tokens: 0,
            timestamp: ts,
            session_id: None,
            project: String::new(),
            duration_ms: None,
            ttft_ms: None,
            credits: 0.0,
            context_ratio: 0.0,
            record_id: None,
            sidechain: false,
            merge_key: None,
            request_count: 1,
        };
        // 只有今天有流量;窗口 3 天(起点 cn_midnight(2))。
        write_parquet(
            &path,
            &records_to_batch(&[("a".to_string(), mk(today + 3600, 700))]),
        )
        .unwrap();
        let batches = rust_read_agg_columns(&path).unwrap();
        let ds = crate::cn_midnight(2);

        let heat = rust_compute_heatmap(
            &batches,
            "model_x_day",
            "total_tokens",
            None,
            None,
            Some(ds),
            None,
        )
        .unwrap();
        assert_eq!(heat.cols.len(), 3, "3 天窗口必须 3 列,安静日补零");
        assert_eq!(heat.day_labels.len(), 3);
        let today_label = crate::cn_day_label(today);
        let ti = heat
            .day_labels
            .iter()
            .position(|d| *d == today_label)
            .unwrap();
        let oi = (0..3).find(|i| *i != ti).unwrap();
        assert_eq!(heat.values[0][ti], Some(700.0));
        assert_eq!(heat.values[0][oi], Some(0.0), "安静日是 0 不是 None");

        let ins = rust_compute_insights(&batches, None, None, Some(ds), None).unwrap();
        assert_eq!(ins.cache_trend.len(), 3, "cache_trend 同一补零契约");
        assert!(ins
            .cache_trend
            .iter()
            .any(|d| d.label == today_label && d.input_tokens == 700));
        let silent: u64 = ins
            .cache_trend
            .iter()
            .filter(|d| d.label != today_label)
            .map(|d| d.input_tokens)
            .sum();
        assert_eq!(silent, 0, "安静日 0 token");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn heatmap_requests_are_weighted_not_row_counts() {
        // issue #119:metric=requests 此前只 +1 数行,合计精确等于账本行数;
        // hermes 聚合行一格与加权口径差 65.9×。与 #115(windows)同族。
        let dir = temp_dir("heatweight");
        let path = dir.join("data.parquet");
        let ts = crate::now_ts() - 3600;
        let mk = |requests: u64| TokenRecord {
            unsplit_tokens: 0,
            source: Source::Claude,
            model: "m".into(),
            input_tokens: 100,
            output_tokens: 0,
            cache_read_tokens: 0,
            cache_creation_tokens: 0,
            timestamp: ts,
            session_id: None,
            project: String::new(),
            duration_ms: None,
            ttft_ms: None,
            credits: 0.0,
            context_ratio: 0.0,
            record_id: None,
            sidechain: false,
            merge_key: None,
            request_count: requests,
        };
        write_parquet(
            &path,
            &records_to_batch(&[("a".to_string(), mk(1)), ("b".to_string(), mk(40))]),
        )
        .unwrap();
        let batches = rust_read_agg_columns(&path).unwrap();
        let heat = rust_compute_heatmap(
            &batches,
            "model_x_source",
            "requests",
            None,
            None,
            None,
            None,
        )
        .unwrap();
        let total: f64 = heat
            .values
            .iter()
            .flat_map(|r| r.iter())
            .filter_map(|v| *v)
            .sum();
        assert_eq!(total, 41.0, "requests 格必须是加权请求数");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn windows_week_requests_are_weighted_not_row_counts() {
        // issue #115:#99 只修了同一裸列通路的 token 维度;week_requests/
        // window_requests 此前只数行,hermes 聚合行一行数十次调用时与
        // summary 的加权口径差 50×。
        let dir = temp_dir("winweight");
        let path = dir.join("data.parquet");
        let base = crate::now_ts() - 2 * 3600;
        let mk = |tokens: u64, requests: u64| TokenRecord {
            unsplit_tokens: 0,
            source: Source::Claude,
            model: "m".into(),
            input_tokens: tokens,
            output_tokens: 0,
            cache_read_tokens: 0,
            cache_creation_tokens: 0,
            timestamp: base,
            session_id: None,
            project: String::new(),
            duration_ms: None,
            ttft_ms: None,
            credits: 0.0,
            context_ratio: 0.0,
            record_id: None,
            sidechain: false,
            merge_key: None,
            request_count: requests,
        };
        // 同一窗口两行:1 次请求的普通行 + 权重 52 的聚合行。
        write_parquet(
            &path,
            &records_to_batch(&[
                ("a".to_string(), mk(500, 1)),
                ("b".to_string(), mk(600, 52)),
            ]),
        )
        .unwrap();
        let store = Store::with_path(path);
        let facts = store.query_windows().expect("windows");
        assert_eq!(facts.week_requests, 53, "week_requests 必须是加权请求数");
        let w = facts.open_window.as_ref().expect("open window");
        assert_eq!(w.window_requests, 53, "window_requests 同口径");
        assert_eq!(w.window_tokens, 1100);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn every_read_path_caps_at_now_even_when_callers_pass_none() {
        // issue #112:#108 的上界只加在 filters_from 一个入口,brief/forecast/
        // CLI/MCP 等自造窗口的调用点(query_*(..., None))整批漏网;issue #113:
        // all 路径无上界但 window_end 盖墙钟,声明与内容矛盾。修法落在 store
        // 层:date_end 缺省一律封到当下——本测试的 900M 未来行(catpaw 形态,
        // 锚明天 CN 00:00)在所有读路径都不可见。
        let dir = temp_dir("readcap");
        let path = dir.join("data.parquet");
        let past = crate::now_ts() - 3600;
        let future = crate::now_ts() + 23 * 3600;
        let mk = |ts: i64, tokens: u64, sid: &str| TokenRecord {
            unsplit_tokens: 0,
            source: Source::Claude,
            model: "m".into(),
            input_tokens: tokens,
            output_tokens: 0,
            cache_read_tokens: 0,
            cache_creation_tokens: 0,
            timestamp: ts,
            session_id: if sid.is_empty() {
                None
            } else {
                Some(sid.into())
            },
            project: String::new(),
            duration_ms: None,
            ttft_ms: None,
            credits: 0.0,
            context_ratio: 0.0,
            record_id: None,
            sidechain: false,
            merge_key: None,
            request_count: 1,
        };
        write_parquet(
            &path,
            &records_to_batch(&[
                ("a".to_string(), mk(past, 500, "past_sess")),
                ("b".to_string(), mk(future, 900_000_000, "c31_tomorrow")),
            ]),
        )
        .unwrap();
        let store = Store::with_path(path);

        // all 路径(ds=de=None)与有界路径同口径:未来行一律不可见。
        assert_eq!(
            store
                .query_summary(None, None, None, None)
                .unwrap()
                .total_tokens,
            500
        );
        // 自造窗口形态(brief/today/statusline:Some(start), None)。
        let ds = crate::cn_midnight(0);
        assert_eq!(
            store
                .query_summary(None, None, Some(ds), None)
                .unwrap()
                .total_tokens,
            500,
            "自造窗口写 None 也必须封当下"
        );
        // insights 会话榜:未来会话不得登顶。
        let ins = store.query_insights(None, None, None, None, 100).unwrap();
        assert!(ins.sessions.iter().all(|s| s.session_id != "c31_tomorrow"));
        // 周预测「本周至今」不受未来行抬升:过去行在本周才计入 500,
        // 否则 0;两种情形都不含 900M。
        let week_start = crate::cn_midnight(0) - cn_weekday_offset(crate::now_ts()) * 86_400;
        let want: u64 = if past >= week_start { 500 } else { 0 };
        assert_eq!(store.query_week_forecast().unwrap().week_so_far, want);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn fleet_counts_cross_host_shared_sessions_and_reports_liveness() {
        // issue #105:同一 session_id 在多台主机出现 = 共享账本互相抬轿的
        // 重复计账暴露面;last_data_ts 不随窗口收窄,用来区分「活着但在
        // 窗口外」与「采集断了」。
        let dir = temp_dir("fleetshared");
        let mut shared = rec(Source::Claude, 1_788_874_500, 10, None);
        shared.session_id = Some("shared".into());
        let mut mine = rec(Source::Claude, 1_788_874_560, 20, None);
        mine.session_id = Some("alpha-only".into());
        write_host_parquet(&dir, "alpha", &[("a".into(), shared), ("b".into(), mine)]);
        let mut theirs = rec(Source::Claude, 1_788_874_520, 30, None);
        theirs.session_id = Some("shared".into());
        let mut mirrored = rec(Source::Claude, 1_788_874_530, 10, None);
        mirrored.session_id = Some("mirror".into());
        write_host_parquet(
            &dir,
            "beta",
            &[("c".into(), theirs), ("d".into(), mirrored)],
        );
        // 第三台主机也有一份完全一致的 mirror:n=3 ⇒ 可扣 (3-1)×11。
        let mut mirrored2 = rec(Source::Claude, 1_788_874_540, 10, None);
        mirrored2.session_id = Some("mirror".into());
        let mut drifting = rec(Source::Claude, 1_788_874_545, 99, None);
        drifting.session_id = Some("drift".into());
        write_host_parquet(
            &dir,
            "gamma",
            &[("e".into(), mirrored2), ("f".into(), drifting)],
        );

        let fleet =
            query_fleet_summary_in(&dir, None, None, None, None, None, &Vec::new()).unwrap();
        assert_eq!(
            fleet.totals.cross_host_shared_sessions, 2,
            "shared(alpha/beta) 与 mirror(beta/gamma) 都跨主机"
        );
        // rec(): input=N + output=1。mirror 两台一致(beta/gamma 各 11)⇒可扣
        // (2-1)×11=11;shared 两台数值不一致(alpha 11 / beta 31)不扣;
        // drift 只在一台不跨主机。
        assert_eq!(fleet.totals.cross_host_duplicate_tokens, 11);

        // issue #109:exclude_hosts 把主机从总账整份剔除,与 host 过滤同层。
        let no_gamma =
            query_fleet_summary_in(&dir, None, None, None, None, None, &["gamma".to_string()])
                .unwrap();
        assert_eq!(no_gamma.totals.hosts, 2);
        assert!(!no_gamma.by_host.iter().any(|h| h.host == "gamma"));
        assert_eq!(
            no_gamma.totals.cross_host_duplicate_tokens, 0,
            "剔除 gamma 后 mirror 只剩 beta 一台,不再跨主机"
        );
        let alpha = fleet.by_host.iter().find(|h| h.host == "alpha").unwrap();
        assert_eq!(alpha.last_data_ts, Some(1_788_874_560));

        // 窗口收到两台主机数据之前,存活信号仍报真实最新时刻。
        let old_only = query_fleet_summary_in(
            &dir,
            None,
            None,
            None,
            None,
            Some(1_788_874_501),
            &Vec::new(),
        )
        .unwrap();
        assert_eq!(old_only.by_host[0].last_data_ts, Some(1_788_874_560));
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// write_host_parquet 的裸 batch 版:测试自备 schema(旧版模拟用)。
    fn write_host_parquet_raw(base: &Path, host: &str, batch: &RecordBatch) {
        let dir = base.join(host);
        std::fs::create_dir_all(&dir).expect("host dir should be creatable");
        write_parquet(&dir.join("data.parquet"), batch).expect("raw host parquet");
    }

    /// Fleet totals must equal what a single-machine summary reports over
    /// the very same rows — the fleet path adds a dimension, not a formula.
    #[test]
    fn fleet_summary_totals_cross_check_against_single_machine_summary() {
        let dir = temp_dir("fleetsum");
        let all = golden_fleet(&dir);

        let local = Store::with_path(dir.join("all.parquet"));
        write_parquet(&local.parquet_path, &records_to_batch(&all)).unwrap();
        let local_summary = local.query_summary(None, None, None, None).unwrap();

        let fleet =
            query_fleet_summary_in(&dir, None, None, None, None, None, &Vec::new()).unwrap();
        assert_eq!(fleet.totals.hosts, 2);
        assert_eq!(fleet.totals.requests, local_summary.total_requests);
        assert_eq!(fleet.totals.total_tokens, local_summary.total_tokens);
        assert_eq!(fleet.totals.input_tokens, local_summary.total_input_tokens);
        assert_eq!(
            fleet.totals.cache_read_tokens,
            local_summary.total_cache_read_tokens
        );
        assert_eq!(fleet.totals.credits, 3.0);
        // Input side: 600 fresh + 150 cached → hit rate exactly 0.2.
        assert_eq!(fleet.totals.cache_hit_rate, Some(0.2));
        // alpha = 100+1 + 200+1; beta = 300+150+1.
        assert_eq!(fleet.totals.total_tokens, 753);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn fleet_summary_host_filter_and_matrix_cells() {
        let dir = temp_dir("fleethost");
        golden_fleet(&dir);

        let only_alpha =
            query_fleet_summary_in(&dir, Some("alpha"), None, None, None, None, &Vec::new())
                .unwrap();
        assert_eq!(only_alpha.totals.hosts, 1);
        assert_eq!(only_alpha.totals.requests, 2);
        assert_eq!(only_alpha.by_host.len(), 1);
        assert_eq!(only_alpha.by_host[0].host, "alpha");
        assert_eq!(only_alpha.by_host[0].total_tokens, 302);
        assert!(only_alpha.host_source.iter().all(|c| c.host == "alpha"));

        let full = query_fleet_summary_in(&dir, None, None, None, None, None, &Vec::new()).unwrap();
        assert_eq!(full.by_host.len(), 2);
        assert_eq!(full.by_host[0].host, "alpha");
        assert_eq!(full.by_host[1].host, "beta");
        assert_eq!(full.by_host[1].credits, 3.0);
        assert_eq!(full.by_host[1].sources, vec!["claude"]);
        let cells: Vec<(String, String, u64)> = full
            .host_source
            .iter()
            .map(|c| (c.host.clone(), c.source.clone(), c.requests))
            .collect();
        assert!(cells.contains(&("alpha".to_string(), "claude".to_string(), 2)));
        assert!(cells.contains(&("beta".to_string(), "claude".to_string(), 1)));
        // An unknown host filter matches nothing rather than everything.
        let none = query_fleet_summary_in(&dir, Some("ghost"), None, None, None, None, &Vec::new())
            .unwrap();
        assert_eq!(none.totals.requests, 0);
        assert!(none.by_host.is_empty());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn fleet_paths_require_a_landed_parquet_and_sort_by_host() {
        let dir = temp_dir("fleetpaths");
        let one = vec![(
            "x".to_string(),
            rec(Source::Claude, 1_788_874_500, 10, None),
        )];
        write_host_parquet(&dir, "beta", &one);
        // Directory created but parquet still mid-download (tmp name): ignored.
        std::fs::create_dir_all(dir.join("alpha")).unwrap();
        std::fs::write(dir.join("alpha").join("data.parquet.tmp"), b"junk").unwrap();

        let hosts: Vec<String> = fleet_paths_in(&dir).into_iter().map(|(h, _)| h).collect();
        assert_eq!(hosts, vec!["beta"]);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn fleet_metrics_and_models_carry_host_dimension() {
        let dir = temp_dir("fleetmm");
        let all = golden_fleet(&dir);

        let metrics = query_fleet_metrics_in(&dir, None, None, None, None, None, &[]).unwrap();
        assert_eq!(metrics.by_host.len(), 2);
        assert_eq!(metrics.by_host[0].host, "alpha");
        assert_eq!(metrics.by_host[0].requests, 2);
        assert_eq!(metrics.by_host[1].host, "beta");
        assert_eq!(metrics.totals.requests, 3);

        // issue #118:exclude_hosts 与 summary 同语义,metrics 不得静默忽略。
        let metrics =
            query_fleet_metrics_in(&dir, None, None, None, None, None, &["alpha".to_string()])
                .unwrap();
        assert_eq!(metrics.by_host.len(), 1);
        assert_eq!(metrics.by_host[0].host, "beta");

        let combined: Vec<RecordBatch> = read_fleet_batches(&dir, None, &[])
            .unwrap()
            .into_iter()
            .flat_map(|h| h.batches)
            .collect();
        let fleet_models = rust_compute_models(&combined, None, None, None, None).unwrap();
        assert_eq!(
            fleet_models.models.len(),
            1,
            "all golden rows share one model"
        );
        assert_eq!(fleet_models.models[0].hosts, vec!["alpha", "beta"]);
        assert_eq!(fleet_models.models[0].requests, 3);

        // The local path (no host column) must keep hosts empty, so the
        // /api/models JSON stays identical to pre-Fleet.
        let local_models =
            rust_compute_models(&[records_to_batch(&all)], None, None, None, None).unwrap();
        assert!(local_models.models[0].hosts.is_empty());
        let _ = std::fs::remove_dir_all(&dir);
    }
}
