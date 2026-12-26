use std::alloc::{GlobalAlloc, Layout, System};
use std::collections::BTreeMap;
use std::hint::black_box;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use async_trait::async_trait;
use replicator_core::{
    AckHandle, BatchApplyOutcome, CanonicalValue, CdcEvent, CdcSourceReader, ChangeOp,
    CheckpointStore, EngineConfig, EngineKind, EntityRef, MappedBatch, MappedChangeOp,
    MappingDirection, RecordKey, Result, SchemaMapper, SourcePosition, SourceStream,
    TableMappingConfig, TargetWriter,
};
use replicator_engine::{InMemoryCheckpointStore, PipelineRunOptions, PipelineRunner};
use serde::Serialize;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

// ============================================================================
// TrackingAllocator + Windows RSS / Peak RSS
// ============================================================================

struct TrackingAllocator;

static HEAP_CURRENT: AtomicUsize = AtomicUsize::new(0);
static HEAP_PEAK: AtomicUsize = AtomicUsize::new(0);

fn update_heap_peak(current: usize) {
    let mut peak = HEAP_PEAK.load(Ordering::Relaxed);
    while current > peak {
        match HEAP_PEAK.compare_exchange_weak(peak, current, Ordering::Relaxed, Ordering::Relaxed) {
            Ok(_) => break,
            Err(actual) => peak = actual,
        }
    }
}

unsafe impl GlobalAlloc for TrackingAllocator {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let ptr = System.alloc(layout);
        if !ptr.is_null() {
            let cur = HEAP_CURRENT.fetch_add(layout.size(), Ordering::Relaxed) + layout.size();
            update_heap_peak(cur);
        }
        ptr
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        HEAP_CURRENT.fetch_sub(layout.size(), Ordering::Relaxed);
        System.dealloc(ptr, layout);
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        let ptr = System.alloc_zeroed(layout);
        if !ptr.is_null() {
            let cur = HEAP_CURRENT.fetch_add(layout.size(), Ordering::Relaxed) + layout.size();
            update_heap_peak(cur);
        }
        ptr
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        let new_ptr = System.realloc(ptr, layout, new_size);
        if !new_ptr.is_null() {
            if new_size >= layout.size() {
                let diff = new_size - layout.size();
                let cur = HEAP_CURRENT.fetch_add(diff, Ordering::Relaxed) + diff;
                update_heap_peak(cur);
            } else {
                let diff = layout.size() - new_size;
                HEAP_CURRENT.fetch_sub(diff, Ordering::Relaxed);
            }
        }
        new_ptr
    }
}

#[global_allocator]
static GLOBAL_ALLOCATOR: TrackingAllocator = TrackingAllocator;

fn reset_heap_tracking() -> usize {
    let cur = HEAP_CURRENT.load(Ordering::SeqCst);
    HEAP_PEAK.store(cur, Ordering::SeqCst);
    cur
}

fn finish_heap_tracking(start_bytes: usize) -> (u64, i64) {
    let peak = HEAP_PEAK.load(Ordering::SeqCst) as u64;
    let end = HEAP_CURRENT.load(Ordering::SeqCst);
    let delta = end as i64 - start_bytes as i64;
    (peak, delta)
}

#[cfg(windows)]
fn process_rss_bytes() -> (u64, u64) {
    use windows_sys::Win32::System::ProcessStatus::{
        GetProcessMemoryInfo, PROCESS_MEMORY_COUNTERS,
    };
    use windows_sys::Win32::System::Threading::GetCurrentProcess;

    let mut pmc: PROCESS_MEMORY_COUNTERS = unsafe { std::mem::zeroed() };
    pmc.cb = std::mem::size_of::<PROCESS_MEMORY_COUNTERS>() as u32;
    let ok = unsafe { GetProcessMemoryInfo(GetCurrentProcess(), &mut pmc, pmc.cb) };
    if ok != 0 {
        (pmc.WorkingSetSize as u64, pmc.PeakWorkingSetSize as u64)
    } else {
        (0, 0)
    }
}

#[cfg(not(windows))]
fn process_rss_bytes() -> (u64, u64) {
    (0, 0)
}

// ============================================================================
// Streaming Deterministic Benchmark Source & Target
// ============================================================================

struct BenchSource {
    engine: EngineKind,
    total_events: u64,
    run_start: Instant,
    batch_start_ns: Arc<AtomicU64>,
    latencies_us: Arc<Mutex<Vec<f64>>>,
}

struct BenchAck {
    run_start: Instant,
    batch_start_ns: Arc<AtomicU64>,
    latencies_us: Arc<Mutex<Vec<f64>>>,
}

#[async_trait]
impl AckHandle for BenchAck {
    async fn acknowledge(&self, _position: &SourcePosition) -> Result<()> {
        let start_ns = self.batch_start_ns.load(Ordering::Relaxed);
        let now_ns = self.run_start.elapsed().as_nanos() as u64;
        let elapsed_us = now_ns.saturating_sub(start_ns) as f64 / 1_000.0;
        self.latencies_us.lock().unwrap().push(elapsed_us);
        Ok(())
    }
}

#[async_trait]
impl CdcSourceReader for BenchSource {
    fn engine(&self) -> EngineKind {
        self.engine
    }

    async fn start(
        &mut self,
        _resume_from: Option<SourcePosition>,
        channel_capacity: usize,
        cancel: CancellationToken,
    ) -> Result<SourceStream> {
        let (tx, rx) = mpsc::channel(channel_capacity.max(1));
        let engine = self.engine;
        let total = self.total_events;

        tokio::spawn(async move {
            for seq in 1..=total {
                if cancel.is_cancelled() {
                    break;
                }
                let ev = make_deterministic_event(engine, seq);
                if tx.send(Ok(ev)).await.is_err() {
                    break;
                }
            }
        });

        Ok(SourceStream {
            events: rx,
            ack: Arc::new(BenchAck {
                run_start: self.run_start,
                batch_start_ns: Arc::clone(&self.batch_start_ns),
                latencies_us: Arc::clone(&self.latencies_us),
            }),
        })
    }
}

struct BenchTargetWriter {
    engine: EngineKind,
    run_start: Instant,
    batch_start_ns: Arc<AtomicU64>,
}

#[async_trait]
impl TargetWriter for BenchTargetWriter {
    fn engine(&self) -> EngineKind {
        self.engine
    }

    async fn apply_batch(&self, batch: &MappedBatch) -> Result<BatchApplyOutcome> {
        let start_ns = self.run_start.elapsed().as_nanos() as u64;
        self.batch_start_ns.store(start_ns, Ordering::Relaxed);

        let mut upserts = 0usize;
        let mut deletes = 0usize;
        for rec in &batch.records {
            match &rec.op {
                MappedChangeOp::Insert { after } | MappedChangeOp::Update { after, .. } => {
                    black_box(after.len());
                    upserts += 1;
                }
                MappedChangeOp::Delete { .. } => {
                    black_box(&rec.document_id);
                    deletes += 1;
                }
            }
        }
        Ok(BatchApplyOutcome {
            applied_events: batch.records.len(),
            upserts,
            deletes,
        })
    }
}

fn make_deterministic_event(engine: EngineKind, seq: u64) -> CdcEvent {
    let id = (seq % 10_000) as i64;
    let entity = EntityRef::new(Some("bench"), "records");
    let key = match engine.data_model() {
        replicator_core::DataModel::Relational => RecordKey::from_fields(BTreeMap::from([(
            "id".to_string(),
            CanonicalValue::Int64(id),
        )])),
        replicator_core::DataModel::Document => RecordKey::from_document_id(format!("doc-{id}")),
    };

    let op = match seq % 10 {
        0 => ChangeOp::Delete { before: None },
        1 | 2 => {
            let mut after = BTreeMap::new();
            after.insert("id".to_string(), CanonicalValue::Int64(id));
            after.insert(
                "status".to_string(),
                CanonicalValue::String("updated".to_string()),
            );
            if engine.data_model() == replicator_core::DataModel::Document {
                after.insert(
                    "profile".to_string(),
                    CanonicalValue::Document(BTreeMap::from([(
                        "city".to_string(),
                        CanonicalValue::String("Ankara".to_string()),
                    )])),
                );
            } else {
                after.insert(
                    "profile.city".to_string(),
                    CanonicalValue::String("Ankara".to_string()),
                );
            }
            ChangeOp::Update {
                before: None,
                after,
                unset_fields: if engine == EngineKind::MongoDb {
                    vec!["legacy_flag".to_string()]
                } else {
                    Vec::new()
                },
                is_partial_diff: engine == EngineKind::MongoDb,
            }
        }
        _ => {
            let mut after = BTreeMap::new();
            after.insert("id".to_string(), CanonicalValue::Int64(id));
            after.insert(
                "status".to_string(),
                CanonicalValue::String("active".to_string()),
            );
            after.insert(
                "amount".to_string(),
                CanonicalValue::Decimal("125.75".to_string()),
            );
            if engine.data_model() == replicator_core::DataModel::Document {
                after.insert(
                    "profile".to_string(),
                    CanonicalValue::Document(BTreeMap::from([
                        (
                            "city".to_string(),
                            CanonicalValue::String("Istanbul".to_string()),
                        ),
                        (
                            "zip".to_string(),
                            CanonicalValue::String("34000".to_string()),
                        ),
                    ])),
                );
            } else {
                after.insert(
                    "profile.city".to_string(),
                    CanonicalValue::String("Istanbul".to_string()),
                );
                after.insert(
                    "profile.zip".to_string(),
                    CanonicalValue::String("34000".to_string()),
                );
            }
            ChangeOp::Insert { after }
        }
    };

    let position = match engine {
        EngineKind::Postgres => SourcePosition::PostgresLsn {
            commit_lsn: 1000 + seq,
            op_seq_in_tx: 0,
            slot: "bench_slot".to_string(),
        },
        EngineKind::MongoDb => SourcePosition::MongoOplog {
            ts_seconds: 1_700_000_000 + (seq / 100) as u32,
            ts_increment: (seq % 100) as u32,
            op_index: 0,
            term: Some(1),
        },
        EngineKind::Mssql => SourcePosition::MssqlLsn {
            start_lsn: seq.to_be_bytes().to_vec(),
            seqval: vec![0; 10],
        },
        EngineKind::Oracle => SourcePosition::OracleScn {
            commit_scn: 1000 + seq,
            min_active_scn: 1000 + seq,
            rs_id: "0x01".to_string(),
            ssn: seq,
        },
        EngineKind::Couchbase => {
            let mut vbuckets = BTreeMap::new();
            vbuckets.insert(
                (seq % 16) as u16,
                replicator_core::VBucketCursor {
                    vbucket_uuid: 1,
                    seqno: seq,
                    snapshot_start: seq,
                    snapshot_end: seq + 100,
                },
            );
            SourcePosition::CouchbaseDcp { vbuckets }
        }
        EngineKind::S3 | EngineKind::Iceberg | EngineKind::Kafka => {
            unreachable!("S3, Iceberg, and Kafka are benchmarked via their own harnesses")
        }
    };

    CdcEvent {
        seq_in_stream: seq,
        engine,
        entity,
        key,
        op,
        position,
        event_time_micros: Some(1_700_000_000_000_000),
        approx_bytes: 256,
    }
}

#[derive(Debug, Serialize)]
struct BenchResult {
    direction: String,
    source_engine: String,
    target_engine: String,
    batch_size: usize,
    events: u64,
    batches: u64,
    elapsed_ms: f64,
    throughput_records_per_sec: f64,
    batch_latency_mean_us: f64,
    batch_latency_p50_us: f64,
    batch_latency_p95_us: f64,
    batch_latency_p99_us: f64,
    rss_bytes: u64,
    peak_rss_bytes: u64,
    heap_peak_bytes: u64,
    heap_delta_bytes: i64,
}

fn percentile_sorted(sorted: &[f64], p: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let idx = ((sorted.len() - 1) as f64 * p).round() as usize;
    sorted[idx.min(sorted.len() - 1)]
}

async fn run_single_benchmark(
    direction: MappingDirection,
    source_engine: EngineKind,
    target_engine: EngineKind,
    batch_size: usize,
    total_events: u64,
) -> BenchResult {
    let mapping = TableMappingConfig {
        source_namespace: Some("bench".to_string()),
        source_name: "records".to_string(),
        target_namespace: Some("bench_out".to_string()),
        target_name: "records".to_string(),
        doc_id_column: Some("id".to_string()),
        key_columns: vec!["id".to_string()],
        unflatten_dot_paths: true,
        unflatten_separator: Some(".".to_string()),
        flatten_separator: Some("_".to_string()),
        max_flatten_depth: Some(3),
        ..Default::default()
    };

    let mapper = Arc::new(SchemaMapper::new(
        source_engine,
        target_engine,
        vec![mapping],
    ));
    let cp_store: Arc<dyn CheckpointStore> = Arc::new(InMemoryCheckpointStore::new());
    let engine_cfg = EngineConfig {
        batch_size,
        batch_timeout_ms: 1_000,
        channel_capacity: (batch_size * 2).max(1024),
        max_batch_bytes: 32 * 1024 * 1024,
        flush_on_shutdown: true,
        max_retries: 1,
        retry_initial_ms: 1,
        retry_max_ms: 5,
        ..Default::default()
    };

    let runner = PipelineRunner::new(
        engine_cfg,
        format!("bench-{direction:?}-{batch_size}"),
        mapper,
        cp_store,
    );

    let run_start = Instant::now();
    let batch_start_ns = Arc::new(AtomicU64::new(0));
    let latencies_us = Arc::new(Mutex::new(Vec::with_capacity(
        (total_events as usize / batch_size) + 2,
    )));

    let mut source = BenchSource {
        engine: source_engine,
        total_events,
        run_start,
        batch_start_ns: Arc::clone(&batch_start_ns),
        latencies_us: Arc::clone(&latencies_us),
    };
    let target = BenchTargetWriter {
        engine: target_engine,
        run_start,
        batch_start_ns,
    };

    let start_heap = reset_heap_tracking();
    let wall_start = Instant::now();
    let stats = runner
        .run(
            &mut source,
            &target,
            CancellationToken::new(),
            PipelineRunOptions::default(),
        )
        .await
        .expect("benchmark pipeline run");
    let elapsed = wall_start.elapsed();
    let (heap_peak_bytes, heap_delta_bytes) = finish_heap_tracking(start_heap);
    let (rss_bytes, peak_rss_bytes) = process_rss_bytes();

    let mut lats = latencies_us.lock().unwrap().clone();
    lats.sort_by(|a, b| a.total_cmp(b));
    let mean_us = if lats.is_empty() {
        0.0
    } else {
        lats.iter().sum::<f64>() / lats.len() as f64
    };

    let elapsed_secs = elapsed.as_secs_f64().max(1e-9);
    BenchResult {
        direction: format!("{direction:?}"),
        source_engine: source_engine.to_string(),
        target_engine: target_engine.to_string(),
        batch_size,
        events: stats.events_applied,
        batches: stats.batches_committed,
        elapsed_ms: elapsed_secs * 1_000.0,
        throughput_records_per_sec: stats.events_applied as f64 / elapsed_secs,
        batch_latency_mean_us: mean_us,
        batch_latency_p50_us: percentile_sorted(&lats, 0.50),
        batch_latency_p95_us: percentile_sorted(&lats, 0.95),
        batch_latency_p99_us: percentile_sorted(&lats, 0.99),
        rss_bytes,
        peak_rss_bytes,
        heap_peak_bytes,
        heap_delta_bytes,
    }
}

fn main() {
    const EVENTS_PER_RUN: u64 = 100_000;
    let batch_sizes = [100usize, 500, 2000];
    let workloads = [
        (
            MappingDirection::R2R,
            EngineKind::Postgres,
            EngineKind::Oracle,
        ),
        (
            MappingDirection::D2D,
            EngineKind::MongoDb,
            EngineKind::Couchbase,
        ),
        (
            MappingDirection::R2D,
            EngineKind::Mssql,
            EngineKind::MongoDb,
        ),
        (
            MappingDirection::D2R,
            EngineKind::Couchbase,
            EngineKind::Postgres,
        ),
    ];

    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("build tokio runtime");

    let mut results = Vec::with_capacity(batch_sizes.len() * workloads.len());
    rt.block_on(async {
        for (dir, src, dst) in workloads {
            for &bs in &batch_sizes {
                let res = run_single_benchmark(dir, src, dst, bs, EVENTS_PER_RUN).await;
                results.push(res);
            }
        }
    });

    println!(
        "{:<5} {:<19} {:>10} {:>14} {:>10} {:>10} {:>10} {:>10} {:>12} {:>12}",
        "Dir",
        "Pair",
        "BatchSize",
        "Throughput/s",
        "Mean(us)",
        "P50(us)",
        "P95(us)",
        "P99(us)",
        "RSS(MB)",
        "HeapPeak(MB)"
    );
    println!("{}", "-".repeat(122));
    for r in &results {
        let pair = format!("{}->{}", r.source_engine, r.target_engine);
        println!(
            "{:<5} {:<19} {:>10} {:>14.1} {:>10.2} {:>10.2} {:>10.2} {:>10.2} {:>12.2} {:>12.2}",
            r.direction,
            pair,
            r.batch_size,
            r.throughput_records_per_sec,
            r.batch_latency_mean_us,
            r.batch_latency_p50_us,
            r.batch_latency_p95_us,
            r.batch_latency_p99_us,
            r.rss_bytes as f64 / (1024.0 * 1024.0),
            r.heap_peak_bytes as f64 / (1024.0 * 1024.0),
        );
    }

    println!("\n=== BENCHMARK_JSON_SUMMARY ===");
    println!(
        "{}",
        serde_json::to_string_pretty(&results).expect("serialize benchmark results")
    );
}
