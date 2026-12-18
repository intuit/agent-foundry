//! WebAssembly execution with Wasmtime.
//!
//! [`Engine`] compiles a module and runs it with the limits on its ingot.
//! Use [`ExecuteOptions`] to pass caller context to host bindings.

use std::collections::HashMap;
use std::num::NonZeroUsize;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;

use foundry_core::binding::{self, BindingCaller, BindingEnvelope, BindingResolver};
use foundry_core::error::{FoundryError, Result};
use foundry_core::hostfn::HostFnProvider;
use foundry_core::registry::Ingot;
use lru::LruCache;
use reqwest::Method;
use serde::Deserialize;
use url::Url;
use wasmtime::{
    Caller, Config, Engine as WasmEngine, Linker, Module, Store, StoreLimits, StoreLimitsBuilder,
};
use wasmtime_wasi::WasiCtxBuilder;
use wasmtime_wasi::p1::{self, WasiP1Ctx};
use wasmtime_wasi::p2::pipe::{MemoryInputPipe, MemoryOutputPipe};

pub const ENTRY_POINT: &str = "handle";
pub const ALLOC_EXPORT: &str = "alloc";
pub const MAX_HTTP_RESPONSE_BYTES: usize = 1 << 20; // 1 MiB
const EPOCH_TICK_MS: u64 = 10;

/// Per-call execution options threaded into the Wasmtime store.
#[derive(Debug, Clone, Default)]
pub struct ExecuteOptions {
    pub idempotency_key: Option<String>,
    pub caller: BindingCaller,
    /// When true (e.g., workspace draft runs), bindings are disabled.
    pub disable_bindings: bool,
    /// Optional intersection floor for allowed_hosts (workspace/stage policy).
    pub allowed_hosts_floor: Option<Vec<String>>,
}

struct InvocationState {
    wasi: WasiP1Ctx,
    limiter: StoreLimits,
    ingot_name: String,
    kv_generation: u64,
    allowed_hosts: Vec<String>,
    allowed_hosts_floor: Option<Vec<String>>,
    config: HashMap<String, String>,
    bindings: Vec<String>,
    caller: BindingCaller,
    hostfns: Arc<HostFnProvider>,
    http_client: reqwest::Client,
    binding_resolver: Option<Arc<dyn BindingResolver>>,
}

#[derive(Deserialize)]
struct HttpFetchRequest {
    url: String,
    #[serde(default)]
    method: Option<String>,
    #[serde(default)]
    body: Option<String>,
    #[serde(default)]
    headers: HashMap<String, String>,
}

/// Direct async Wasmtime execution engine for Foundry Ingots.
///
/// Features:
/// - AOT/Cranelift compilation cached in a bounded LRU (`ModuleCache`)
/// - Epoch interruption for deterministic non-blocking `timeout_ms` enforcement
/// - `StoreLimiter` for exact `memory_mb` linear memory caps
/// - WASI Preview 1 (`_start` stdio ABI)
/// - Foundry Native ABI (`alloc` + `handle(ptr, len) -> i64`)
/// - Six async/sync host functions under the `"foundry"` namespace
pub struct Engine {
    wasm_engine: WasmEngine,
    cache: Mutex<LruCache<String, (i32, Module)>>,
    sha_cache: Mutex<LruCache<String, Module>>,
    hostfns: Arc<HostFnProvider>,
    http_client: RwLock<reqwest::Client>,
    bindings: RwLock<Option<Arc<dyn BindingResolver>>>,
    shutdown: Arc<AtomicBool>,
}

impl Engine {
    pub fn new() -> Result<Self> {
        let mut cfg = Config::new();
        cfg.epoch_interruption(true);
        cfg.parallel_compilation(true);

        let wasm_engine = WasmEngine::new(&cfg)
            .map_err(|e| FoundryError::Internal(format!("wasmtime init: {e}")))?;

        let http_client = reqwest::Client::builder()
            .timeout(Duration::from_secs(30))
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .map_err(|e| FoundryError::Internal(format!("reqwest init: {e}")))?;

        let shutdown = Arc::new(AtomicBool::new(false));
        // Always run the epoch ticker on a dedicated OS thread so CPU-bound WASM loops
        // can never starve epoch preemption even on a single-threaded Tokio runtime.
        let tick_engine = wasm_engine.clone();
        let tick_shutdown = shutdown.clone();
        std::thread::Builder::new()
            .name("foundry-epoch-ticker".into())
            .spawn(move || {
                while !tick_shutdown.load(Ordering::Relaxed) {
                    std::thread::sleep(Duration::from_millis(EPOCH_TICK_MS));
                    tick_engine.increment_epoch();
                }
            })
            .map_err(|e| FoundryError::Internal(format!("spawn epoch ticker: {e}")))?;

        Ok(Self {
            wasm_engine,
            cache: Mutex::new(LruCache::new(NonZeroUsize::new(10_000).unwrap())),
            sha_cache: Mutex::new(LruCache::new(NonZeroUsize::new(10_000).unwrap())),
            hostfns: Arc::new(HostFnProvider::new()),
            http_client: RwLock::new(http_client),
            bindings: RwLock::new(None),
            shutdown,
        })
    }

    pub fn hostfns(&self) -> Arc<HostFnProvider> {
        self.hostfns.clone()
    }

    pub fn set_http_client(&self, client: reqwest::Client) {
        *self.http_client.write().expect("http_client lock") = client;
    }

    pub fn set_bindings(&self, resolver: Option<Arc<dyn BindingResolver>>) {
        *self.bindings.write().expect("bindings lock") = resolver;
    }

    /// Validates WASM bytes by compiling them with Wasmtime (fails fast on bad modules).
    pub fn compile(&self, wasm_bytes: &[u8]) -> Result<Module> {
        Module::new(&self.wasm_engine, wasm_bytes)
            .map_err(|e| FoundryError::BadRequest(format!("invalid WASM module: {e}")))
    }

    pub fn invalidate_cache(&self, name: &str) {
        if let Ok(mut c) = self.cache.lock() {
            c.pop(name);
        }
    }

    fn get_or_compile(&self, ingot: &Ingot) -> Result<Module> {
        if let Ok(mut c) = self.cache.lock()
            && let Some((ver, module)) = c.get(&ingot.name)
            && *ver == ingot.version
        {
            return Ok(module.clone());
        }
        let module = self.compile(&ingot.wasm_bytes)?;
        if let Ok(mut c) = self.cache.lock() {
            c.put(ingot.name.clone(), (ingot.version, module.clone()));
        }
        Ok(module)
    }

    fn get_or_compile_by_hash(&self, hash: &str, wasm_bytes: &[u8]) -> Result<Module> {
        if let Ok(mut c) = self.sha_cache.lock()
            && let Some(module) = c.get(hash)
        {
            return Ok(module.clone());
        }
        let module = self.compile(wasm_bytes)?;
        if let Ok(mut c) = self.sha_cache.lock() {
            c.put(hash.to_string(), module.clone());
        }
        Ok(module)
    }

    /// Executes an Ingot with default options.
    pub async fn execute(&self, ingot: &Ingot, input: &[u8]) -> Result<Vec<u8>> {
        self.execute_with_options(ingot, input, ExecuteOptions::default())
            .await
    }

    /// Executes a content-addressed module directly (used by workflow URL/inline nodes).
    pub async fn execute_resolved(
        &self,
        hash: &str,
        ingot: &Ingot,
        input: &[u8],
        opts: ExecuteOptions,
    ) -> Result<Vec<u8>> {
        let module = self.get_or_compile_by_hash(hash, &ingot.wasm_bytes)?;
        self.run_module(module, ingot, input, opts).await
    }

    /// Executes an Ingot with explicit per-call options (`idempotency_key`, caller, host floor).
    pub async fn execute_with_options(
        &self,
        ingot: &Ingot,
        input: &[u8],
        opts: ExecuteOptions,
    ) -> Result<Vec<u8>> {
        let module = self.get_or_compile(ingot)?;
        self.run_module(module, ingot, input, opts).await
    }

    /// Executes an Ingot and aborts execution promptly when `cancel_rx` signals `true`
    /// (for example on lease loss), dropping the Wasmtime store so no further guest
    /// code or side effects can run after ownership is lost.
    pub async fn execute_with_cancel(
        &self,
        ingot: &Ingot,
        input: &[u8],
        opts: ExecuteOptions,
        mut cancel_rx: tokio::sync::watch::Receiver<bool>,
    ) -> Result<Vec<u8>> {
        if *cancel_rx.borrow() {
            return Err(FoundryError::Execution(
                "execution cancelled: lease lost".into(),
            ));
        }
        let module = self.get_or_compile(ingot)?;
        tokio::select! {
            biased;
            res = cancel_rx.wait_for(|&v| v) => {
                let _ = res;
                Err(FoundryError::Execution(
                    "execution cancelled: lease lost".into(),
                ))
            }
            out = self.run_module(module, ingot, input, opts) => out,
        }
    }

    async fn run_module(
        &self,
        module: Module,
        ingot: &Ingot,
        input: &[u8],
        opts: ExecuteOptions,
    ) -> Result<Vec<u8>> {
        ingot.resource_limits.validate()?;
        let timeout_ms = if ingot.resource_limits.timeout_ms == 0 {
            5000
        } else {
            ingot.resource_limits.timeout_ms as u64
        };
        let timeout = Duration::from_millis(timeout_ms);

        // Merge static config with per-call idempotency_key.
        let mut config = ingot.resource_limits.config.clone();
        if let Some(ikey) = opts.idempotency_key
            && !ikey.is_empty()
        {
            config.insert("idempotency_key".to_string(), ikey);
        }

        // Keep both host policy lists distinct so each request host is evaluated
        // independently against both the ingot's allowed_hosts and any floor policy.
        let allowed_hosts = ingot.resource_limits.allowed_hosts.clone();
        let allowed_hosts_floor = opts.allowed_hosts_floor;

        let bindings = if opts.disable_bindings {
            Vec::new()
        } else {
            ingot.resource_limits.bindings.clone()
        };

        // WASI p1 context with in-memory pipes and no host filesystem.
        let stdin_pipe = MemoryInputPipe::new(input.to_vec());
        let stdout_pipe = MemoryOutputPipe::new(16 << 20);
        let stderr_pipe = MemoryOutputPipe::new(1 << 20);
        let mut wasi_builder = WasiCtxBuilder::new();
        wasi_builder
            .stdin(stdin_pipe)
            .stdout(stdout_pipe.clone())
            .stderr(stderr_pipe.clone());

        let wasi = wasi_builder.build_p1();

        let memory_bytes = if ingot.resource_limits.memory_mb == 0 {
            64 * 1024 * 1024
        } else {
            (ingot.resource_limits.memory_mb as usize) * 1024 * 1024
        };
        let limiter = StoreLimitsBuilder::new()
            .memory_size(memory_bytes)
            .memories(1)
            .instances(16)
            .tables(16)
            .build();

        let kv_generation = self.hostfns.current_kv_generation(&ingot.name);
        let state = InvocationState {
            wasi,
            limiter,
            ingot_name: ingot.name.clone(),
            kv_generation,
            allowed_hosts,
            allowed_hosts_floor,
            config,
            bindings,
            caller: opts.caller,
            hostfns: self.hostfns.clone(),
            http_client: self.http_client.read().expect("http_client lock").clone(),
            binding_resolver: self.bindings.read().expect("bindings lock").clone(),
        };

        let mut store = Store::new(&self.wasm_engine, state);
        store.limiter(|s| &mut s.limiter);
        let epoch_ticks = (timeout_ms / EPOCH_TICK_MS).max(1);
        store.set_epoch_deadline(epoch_ticks);
        store.epoch_deadline_trap();

        let mut linker: Linker<InvocationState> = Linker::new(&self.wasm_engine);
        p1::add_to_linker_async(&mut linker, |s: &mut InvocationState| &mut s.wasi)
            .map_err(|e| FoundryError::Internal(format!("wasi linker: {e}")))?;
        register_host_functions(&mut linker)?;

        let run_future = async {
            let instance = linker
                .instantiate_async(&mut store, &module)
                .await
                .map_err(|e| map_wasm_error_with_context(e, "instantiate error"))?;

            // Path 1: Foundry Native ABI: handle(ptr: i32, len: i32) -> i64
            if let Ok(handle_fn) =
                instance.get_typed_func::<(i32, i32), i64>(&mut store, ENTRY_POINT)
            {
                let (in_ptr, in_len) = write_guest_bytes(&mut store, &instance, input).await?;
                let packed = handle_fn
                    .call_async(&mut store, (in_ptr, in_len))
                    .await
                    .map_err(map_wasm_error)?;
                return read_packed_guest_bytes(&mut store, &instance, packed);
            }

            // Path 2: Simple Foundry handle() -> i32 (outputs via stdout or empty)
            if let Ok(handle_fn) = instance.get_typed_func::<(), i32>(&mut store, ENTRY_POINT) {
                let exit = handle_fn
                    .call_async(&mut store, ())
                    .await
                    .map_err(map_wasm_error)?;
                if exit != 0 {
                    return Err(FoundryError::Execution(format!(
                        "plugin exited with code {exit}"
                    )));
                }
                return Ok(stdout_pipe.contents().to_vec());
            }

            // Path 3: Standard WASI Preview 1 command module (_start)
            if let Ok(start_fn) = instance.get_typed_func::<(), ()>(&mut store, "_start") {
                match start_fn.call_async(&mut store, ()).await {
                    Ok(()) => return Ok(stdout_pipe.contents().to_vec()),
                    Err(e) => {
                        if let Some(exit) = e.downcast_ref::<wasmtime_wasi::I32Exit>() {
                            if exit.0 == 0 {
                                return Ok(stdout_pipe.contents().to_vec());
                            }
                            return Err(FoundryError::Execution(format!(
                                "plugin exited with code {}",
                                exit.0
                            )));
                        }
                        return Err(map_wasm_error(e));
                    }
                }
            }

            Err(FoundryError::Execution(
                "module exports neither `handle` nor `_start`".into(),
            ))
        };

        tokio::time::timeout(timeout, run_future)
            .await
            .map_err(|_| {
                FoundryError::Timeout(format!("execution timed out after {timeout_ms}ms"))
            })?
    }
}

impl Drop for Engine {
    fn drop(&mut self) {
        self.shutdown.store(true, Ordering::Relaxed);
    }
}

/// Typed error returned by the `kv_set` host callback when the per-ingot KV
/// quota is exceeded, allowing `map_wasm_error_with_context` to classify quota
/// errors via typed downcasting instead of matching backtrace text.
#[derive(Debug)]
struct KvQuotaExceededError(String);

impl std::fmt::Display for KvQuotaExceededError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for KvQuotaExceededError {}

fn is_epoch_interrupt(e: &wasmtime::Error) -> bool {
    matches!(
        e.downcast_ref::<wasmtime::Trap>(),
        Some(wasmtime::Trap::Interrupt)
    )
}

fn map_wasm_error(e: wasmtime::Error) -> FoundryError {
    map_wasm_error_with_context(e, "execution error")
}

fn map_wasm_error_with_context(e: wasmtime::Error, phase: &str) -> FoundryError {
    let full = format!("{e:#}");
    if is_epoch_interrupt(&e) {
        FoundryError::Timeout(format!("{phase} interrupted (timeout): {full}"))
    } else if e.downcast_ref::<KvQuotaExceededError>().is_some() {
        FoundryError::QuotaExceeded(format!("{phase}: {full}"))
    } else {
        FoundryError::Execution(format!("{phase}: {full}"))
    }
}

async fn write_guest_bytes(
    store: &mut Store<InvocationState>,
    instance: &wasmtime::Instance,
    data: &[u8],
) -> Result<(i32, i32)> {
    if data.is_empty() {
        return Ok((0, 0));
    }
    let alloc = instance
        .get_typed_func::<i32, i32>(&mut *store, ALLOC_EXPORT)
        .map_err(|_| FoundryError::Execution("guest missing `alloc(i32) -> i32` export".into()))?;
    let len = data.len() as i32;
    let ptr = alloc
        .call_async(&mut *store, len)
        .await
        .map_err(|e| map_wasm_error_with_context(e, "guest alloc failed"))?;
    let mem = instance
        .get_memory(&mut *store, "memory")
        .ok_or_else(|| FoundryError::Execution("guest missing `memory` export".into()))?;
    mem.write(&mut *store, ptr as usize, data)
        .map_err(|e| FoundryError::Execution(format!("memory write error: {e}")))?;
    Ok((ptr, len))
}

fn read_packed_guest_bytes(
    store: &mut Store<InvocationState>,
    instance: &wasmtime::Instance,
    packed: i64,
) -> Result<Vec<u8>> {
    if packed == 0 {
        return Ok(Vec::new());
    }
    let ptr = ((packed as u64) >> 32) as usize;
    let len = ((packed as u64) & 0xFFFF_FFFF) as usize;
    let mem = instance
        .get_memory(&mut *store, "memory")
        .ok_or_else(|| FoundryError::Execution("guest missing `memory` export".into()))?;
    let mem_size = mem.data_size(&*store);
    let Some(end) = ptr.checked_add(len) else {
        return Err(FoundryError::Execution("memory read range overflow".into()));
    };
    if end > mem_size {
        return Err(FoundryError::Execution(format!(
            "memory read out of bounds: {ptr}..{end} exceeds {mem_size}"
        )));
    }
    let mut buf = vec![0u8; len];
    mem.read(&mut *store, ptr, &mut buf)
        .map_err(|e| FoundryError::Execution(format!("memory read error: {e}")))?;
    Ok(buf)
}

fn read_caller_bytes(
    caller: &mut Caller<'_, InvocationState>,
    ptr: i32,
    len: i32,
) -> Option<Vec<u8>> {
    if ptr < 0 || len < 0 {
        return None;
    }
    if len == 0 {
        return Some(Vec::new());
    }
    let mem = caller.get_export("memory")?.into_memory()?;
    let ptr_u = ptr as usize;
    let len_u = len as usize;
    let end = ptr_u.checked_add(len_u)?;
    if end > mem.data_size(&*caller) {
        return None;
    }
    let mut buf = vec![0u8; len_u];
    mem.read(&mut *caller, ptr_u, &mut buf).ok()?;
    Some(buf)
}

async fn write_caller_bytes_async(
    caller: &mut Caller<'_, InvocationState>,
    data: &[u8],
) -> wasmtime::Result<i64> {
    if data.is_empty() {
        return Ok(0);
    }
    let Some(alloc_ext) = caller.get_export(ALLOC_EXPORT) else {
        return Ok(0);
    };
    let Some(alloc_func) = alloc_ext.into_func() else {
        return Ok(0);
    };
    let Ok(alloc) = alloc_func.typed::<i32, i32>(&*caller) else {
        return Ok(0);
    };
    let len = data.len() as i32;
    let ptr = match alloc.call_async(&mut *caller, len).await {
        Ok(p) => p,
        Err(e) if is_epoch_interrupt(&e) => return Err(e),
        Err(_) => return Ok(0),
    };
    let Some(mem) = caller.get_export("memory").and_then(|e| e.into_memory()) else {
        return Ok(0);
    };
    if mem.write(&mut *caller, ptr as usize, data).is_err() {
        return Ok(0);
    }
    Ok((((ptr as u64) << 32) | (len as u32 as u64)) as i64)
}

fn register_host_functions(linker: &mut Linker<InvocationState>) -> Result<()> {
    // The guest passes strings as byte offsets and lengths in linear memory.
    linker
        .func_wrap(
            "foundry",
            "log_msg",
            |mut caller: Caller<'_, InvocationState>, ptr: i32, len: i32| {
                if let Some(bytes) = read_caller_bytes(&mut caller, ptr, len) {
                    let msg = String::from_utf8_lossy(&bytes).into_owned();
                    let state = caller.data();
                    state.hostfns.log(&state.ingot_name, "info", &msg);
                }
            },
        )
        .map_err(|e| FoundryError::Internal(format!("link log_msg: {e}")))?;

    // Trap on quota errors so a guest cannot mistake a failed write for success.
    linker
        .func_wrap(
            "foundry",
            "kv_set",
            |mut caller: Caller<'_, InvocationState>,
             k_ptr: i32,
             k_len: i32,
             v_ptr: i32,
             v_len: i32|
             -> wasmtime::Result<()> {
                let Some(kb) = read_caller_bytes(&mut caller, k_ptr, k_len) else {
                    return Err(wasmtime::Error::msg("kv_set invalid key memory range"));
                };
                let Some(vb) = read_caller_bytes(&mut caller, v_ptr, v_len) else {
                    return Err(wasmtime::Error::msg("kv_set invalid value memory range"));
                };
                let key = String::from_utf8_lossy(&kb).into_owned();
                let state = caller.data();
                match state.hostfns.kv_set_for_gen(
                    &state.ingot_name,
                    state.kv_generation,
                    &key,
                    vb,
                ) {
                    Ok(true) => Ok(()),
                    Ok(false) => {
                        tracing::warn!(ingot = %state.ingot_name, %key, "kv_set rejected: per-ingot KV quota exceeded");
                        Err(wasmtime::Error::new(KvQuotaExceededError(
                            "kv_set rejected: per-ingot KV quota exceeded".into(),
                        )))
                    }
                    Err(reason) => {
                        tracing::warn!(ingot = %state.ingot_name, %key, reason, "kv_set rejected: stale ingot generation");
                        Err(wasmtime::Error::msg(format!("kv_set rejected: {reason}")))
                    }
                }
            },
        )
        .map_err(|e| FoundryError::Internal(format!("link kv_set: {e}")))?;

    // Reads pack the output pointer and length into a single i64.
    linker
        .func_wrap_async(
            "foundry",
            "kv_get",
            |mut caller: Caller<'_, InvocationState>, (k_ptr, k_len): (i32, i32)| {
                Box::new(async move {
                    let Some(kb) = read_caller_bytes(&mut caller, k_ptr, k_len) else {
                        return Ok(0i64);
                    };
                    let key = String::from_utf8_lossy(&kb).into_owned();
                    let val = {
                        let state = caller.data();
                        state
                            .hostfns
                            .kv_get_for_gen(&state.ingot_name, state.kv_generation, &key)
                    };
                    match val {
                        Some(bytes) => write_caller_bytes_async(&mut caller, &bytes).await,
                        None => Ok(0i64),
                    }
                })
            },
        )
        .map_err(|e| FoundryError::Internal(format!("link kv_get: {e}")))?;

    // Reads strictly from this invocation's revision-pinned config snapshot so
    // concurrent updates to newer ingot revisions never leak keys into in-flight runs.
    linker
        .func_wrap_async(
            "foundry",
            "get_config",
            |mut caller: Caller<'_, InvocationState>, (k_ptr, k_len): (i32, i32)| {
                Box::new(async move {
                    let Some(kb) = read_caller_bytes(&mut caller, k_ptr, k_len) else {
                        return Ok(0i64);
                    };
                    let key = String::from_utf8_lossy(&kb).into_owned();
                    let val = caller.data().config.get(&key).cloned();
                    match val {
                        Some(s) if !s.is_empty() => {
                            write_caller_bytes_async(&mut caller, s.as_bytes()).await
                        }
                        _ => Ok(0i64),
                    }
                })
            },
        )
        .map_err(|e| FoundryError::Internal(format!("link get_config: {e}")))?;

    linker
        .func_wrap_async(
            "foundry",
            "http_fetch",
            |mut caller: Caller<'_, InvocationState>, (req_ptr, req_len): (i32, i32)| {
                Box::new(async move {
                    let Some(req_bytes) = read_caller_bytes(&mut caller, req_ptr, req_len) else {
                        return Ok(0i64);
                    };
                    let Ok(req) = serde_json::from_slice::<HttpFetchRequest>(&req_bytes) else {
                        return Ok(0i64);
                    };
                    let Ok(parsed_url) = Url::parse(&req.url) else {
                        return Ok(0i64);
                    };
                    if parsed_url.scheme() != "http" && parsed_url.scheme() != "https" {
                        return Ok(0i64);
                    }
                    let Some(host) = parsed_url.host_str() else {
                        return Ok(0i64);
                    };

                    let (allowed, client, ingot_hosts, floor_hosts) = {
                        let state = caller.data();
                        let allowed = is_host_allowed_under_policies(
                            host,
                            &state.allowed_hosts,
                            state.allowed_hosts_floor.as_deref(),
                        );
                        (
                            allowed,
                            state.http_client.clone(),
                            state.allowed_hosts.clone(),
                            state.allowed_hosts_floor.clone(),
                        )
                    };
                    if !allowed {
                        return Ok(0i64);
                    }

                    let method = req
                        .method
                        .as_deref()
                        .unwrap_or("GET")
                        .parse::<Method>()
                        .unwrap_or(Method::GET);
                    let mut builder = client.request(method, parsed_url);
                    for (k, v) in req.headers {
                        builder = builder.header(k, v);
                    }
                    if let Some(body) = req.body {
                        builder = builder.body(body);
                    }
                    let Ok(mut resp) = builder.send().await else {
                        return Ok(0i64);
                    };
                    // Defense in depth: even if an injected client followed a redirect,
                    // verify the final URL host against both policies before reading body.
                    if let Some(final_host) = resp.url().host_str() {
                        if !is_host_allowed_under_policies(
                            final_host,
                            &ingot_hosts,
                            floor_hosts.as_deref(),
                        ) {
                            return Ok(0i64);
                        }
                    } else {
                        return Ok(0i64);
                    }
                    // Read incrementally up to MAX_HTTP_RESPONSE_BYTES; reject
                    // oversized bodies rather than returning a silently truncated response.
                    if let Some(cl) = resp.content_length()
                        && cl > MAX_HTTP_RESPONSE_BYTES as u64
                    {
                        return Ok(0i64);
                    }
                    let mut out = Vec::new();
                    loop {
                        match resp.chunk().await {
                            Ok(Some(chunk)) => {
                                if out.len().saturating_add(chunk.len()) > MAX_HTTP_RESPONSE_BYTES {
                                    return Ok(0i64);
                                }
                                out.extend_from_slice(&chunk);
                            }
                            Ok(None) => break,
                            Err(_) => return Ok(0i64),
                        }
                    }
                    write_caller_bytes_async(&mut caller, &out).await
                })
            },
        )
        .map_err(|e| FoundryError::Internal(format!("link http_fetch: {e}")))?;

    linker
        .func_wrap_async(
            "foundry",
            "binding_call",
            |mut caller: Caller<'_, InvocationState>,
             (n_ptr, n_len, r_ptr, r_len): (i32, i32, i32, i32)| {
                Box::new(async move {
                    let Some(name_bytes) = read_caller_bytes(&mut caller, n_ptr, n_len) else {
                        return Ok(0i64);
                    };
                    let Some(req_bytes) = read_caller_bytes(&mut caller, r_ptr, r_len) else {
                        return Ok(0i64);
                    };
                    let name = String::from_utf8_lossy(&name_bytes).into_owned();
                    let (resolver, granted, caller_ctx) = {
                        let state = caller.data();
                        (
                            state.binding_resolver.clone(),
                            state.bindings.iter().any(|b| b == &name),
                            state.caller.clone(),
                        )
                    };
                    let envelope = match resolver {
                        None => BindingEnvelope::failure_bytes(
                            binding::ERR_DISABLED,
                            "bindings are not configured on this server",
                        ),
                        Some(_) if !granted => BindingEnvelope::failure_bytes(
                            binding::ERR_NOT_GRANTED,
                            format!("binding {name:?} is not granted to this ingot"),
                        ),
                        Some(res) => res.call(&caller_ctx, &name, &req_bytes).await,
                    };
                    write_caller_bytes_async(&mut caller, &envelope).await
                })
            },
        )
        .map_err(|e| FoundryError::Internal(format!("link binding_call: {e}")))?;

    Ok(())
}

pub fn is_host_allowed_under_policies(
    host: &str,
    allowed_hosts: &[String],
    allowed_hosts_floor: Option<&[String]>,
) -> bool {
    if !is_host_allowed(host, allowed_hosts) {
        return false;
    }
    if let Some(floor) = allowed_hosts_floor
        && !is_host_allowed(host, floor)
    {
        return false;
    }
    true
}

pub fn is_host_allowed(host: &str, allowed_hosts: &[String]) -> bool {
    if allowed_hosts.is_empty() {
        return false;
    }
    allowed_hosts
        .iter()
        .any(|pat| host_matches_pattern(host, pat))
}

pub fn host_matches_pattern(host: &str, pattern: &str) -> bool {
    let host = host.to_ascii_lowercase();
    let pat = pattern.trim().to_ascii_lowercase();
    if pat == "*" {
        return true;
    }
    if let Some(suffix) = pat.strip_prefix("*.") {
        return host == suffix || host.ends_with(&format!(".{suffix}"));
    }
    host == pat
}

#[cfg(test)]
mod tests {
    use super::*;
    use async_trait::async_trait;
    use chrono::Utc;
    use foundry_core::registry::ResourceLimits;

    fn test_ingot(name: &str, wat_src: &str, limits: ResourceLimits) -> Ingot {
        let wasm = wat::parse_str(wat_src).expect("valid wat");
        Ingot {
            name: name.into(),
            version: 1,
            language: "wat".into(),
            owner: "test".into(),
            status: "active".into(),
            created_at: Utc::now(),
            updated_at: Utc::now(),
            resource_limits: limits,
            wasm_bytes: wasm,
        }
    }

    const ECHO_WAT: &str = r#"
    (module
      (memory (export "memory") 1)
      (global $bump (mut i32) (i32.const 1024))
      (func (export "alloc") (param $len i32) (result i32)
        (local $ptr i32)
        (local.set $ptr (global.get $bump))
        (global.set $bump (i32.add (local.get $ptr) (local.get $len)))
        (local.get $ptr))
      (func (export "handle") (param $ptr i32) (param $len i32) (result i64)
        (i64.or
          (i64.shl (i64.extend_i32_u (local.get $ptr)) (i64.const 32))
          (i64.extend_i32_u (local.get $len))))
    )
    "#;

    #[tokio::test]
    async fn echo_native_abi() {
        let eng = Engine::new().unwrap();
        let ingot = test_ingot("echo", ECHO_WAT, ResourceLimits::default());
        let out = eng.execute(&ingot, br#"{"hello":"rust"}"#).await.unwrap();
        assert_eq!(out, br#"{"hello":"rust"}"#);
    }

    #[tokio::test]
    async fn timeout_enforced_by_epoch() {
        let loop_wat = r#"
        (module
          (memory (export "memory") 1)
          (func (export "alloc") (param i32) (result i32) (i32.const 0))
          (func (export "handle") (param i32) (param i32) (result i64)
            (loop $l (br $l))
            (i64.const 0))
        )
        "#;
        let eng = Engine::new().unwrap();
        let limits = ResourceLimits {
            timeout_ms: 80,
            ..Default::default()
        };
        let ingot = test_ingot("spin", loop_wat, limits);
        let err = eng.execute(&ingot, b"").await.unwrap_err();
        assert!(matches!(err, FoundryError::Timeout(_)), "got {err:?}");
    }

    #[tokio::test]
    async fn memory_cap_enforced() {
        let oom_wat = r#"
        (module
          (memory (export "memory") 1)
          (func (export "alloc") (param i32) (result i32) (i32.const 0))
          (func (export "handle") (param i32) (param i32) (result i64)
            ;; Try to grow by 1000 pages (~64 MiB) when cap is 1 MiB
            (if (i32.eq (memory.grow (i32.const 1000)) (i32.const -1))
              (then (unreachable)))
            (i64.const 0))
        )
        "#;
        let eng = Engine::new().unwrap();
        let limits = ResourceLimits {
            memory_mb: 1,
            ..Default::default()
        };
        let ingot = test_ingot("oom", oom_wat, limits);
        let err = eng.execute(&ingot, b"").await.unwrap_err();
        assert!(matches!(err, FoundryError::Execution(_)), "got {err:?}");
    }

    #[tokio::test]
    async fn per_call_idempotency_key_and_kv() {
        let cfg_wat = r#"
        (module
          (import "foundry" "get_config" (func $get_config (param i32 i32) (result i64)))
          (import "foundry" "kv_set" (func $kv_set (param i32 i32 i32 i32)))
          (import "foundry" "kv_get" (func $kv_get (param i32 i32) (result i64)))
          (import "foundry" "log_msg" (func $log_msg (param i32 i32)))
          (memory (export "memory") 1)
          (data (i32.const 0) "idempotency_key")
          (data (i32.const 32) "last_key")
          (global $bump (mut i32) (i32.const 1024))
          (func (export "alloc") (param $len i32) (result i32)
            (local $ptr i32)
            (local.set $ptr (global.get $bump))
            (global.set $bump (i32.add (local.get $ptr) (local.get $len)))
            (local.get $ptr))
          (func (export "handle") (param i32) (param i32) (result i64)
            (local $packed i64)
            (local.set $packed (call $get_config (i32.const 0) (i32.const 15)))
            (call $log_msg
              (i32.wrap_i64 (i64.shr_u (local.get $packed) (i64.const 32)))
              (i32.wrap_i64 (local.get $packed)))
            (call $kv_set
              (i32.const 32) (i32.const 8)
              (i32.wrap_i64 (i64.shr_u (local.get $packed) (i64.const 32)))
              (i32.wrap_i64 (local.get $packed)))
            (call $kv_get (i32.const 32) (i32.const 8)))
        )
        "#;
        let eng = Engine::new().unwrap();
        let ingot = test_ingot("cfg", cfg_wat, ResourceLimits::default());
        let out = eng
            .execute_with_options(
                &ingot,
                b"",
                ExecuteOptions {
                    idempotency_key: Some("run-1.step-a".into()),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(out, b"run-1.step-a");
        assert_eq!(
            eng.hostfns().kv_get("cfg", "last_key").unwrap(),
            b"run-1.step-a"
        );
    }

    struct StubBinding;
    #[async_trait]
    impl BindingResolver for StubBinding {
        async fn call(&self, _caller: &BindingCaller, name: &str, _raw_req: &[u8]) -> Vec<u8> {
            BindingEnvelope::success_bytes(200, format!("ok:{name}"))
        }
        fn names(&self) -> Vec<String> {
            vec!["catalog".into()]
        }
    }

    #[tokio::test]
    async fn binding_call_grant_enforcement() {
        let b_wat = r#"
        (module
          (import "foundry" "binding_call" (func $bc (param i32 i32 i32 i32) (result i64)))
          (memory (export "memory") 1)
          (data (i32.const 0) "catalog")
          (data (i32.const 16) "{\"path\":\"/ping\"}")
          (global $bump (mut i32) (i32.const 1024))
          (func (export "alloc") (param $len i32) (result i32)
            (local $ptr i32)
            (local.set $ptr (global.get $bump))
            (global.set $bump (i32.add (local.get $ptr) (local.get $len)))
            (local.get $ptr))
          (func (export "handle") (param i32) (param i32) (result i64)
            (call $bc (i32.const 0) (i32.const 7) (i32.const 16) (i32.const 16)))
        )
        "#;
        let eng = Engine::new().unwrap();
        eng.set_bindings(Some(Arc::new(StubBinding)));

        // Denied when not granted
        let denied_ingot = test_ingot("b-deny", b_wat, ResourceLimits::default());
        let out = eng.execute(&denied_ingot, b"").await.unwrap();
        let env: BindingEnvelope = serde_json::from_slice(&out).unwrap();
        assert_eq!(env.error.as_deref(), Some(binding::ERR_NOT_GRANTED));

        // Allowed when granted
        let granted_ingot = test_ingot(
            "b-ok",
            b_wat,
            ResourceLimits {
                bindings: vec!["catalog".into()],
                ..Default::default()
            },
        );
        let out = eng.execute(&granted_ingot, b"").await.unwrap();
        let env: BindingEnvelope = serde_json::from_slice(&out).unwrap();
        assert_eq!(env.status, Some(200));
        assert_eq!(env.body.as_deref(), Some("ok:catalog"));
    }
}

#[cfg(test)]
mod extra_tests {
    use super::*;
    use async_trait::async_trait;
    use chrono::Utc;
    use foundry_core::registry::ResourceLimits;

    fn xingot(name: &str, wat_src: &str, limits: ResourceLimits) -> Ingot {
        let wasm = wat::parse_str(wat_src).expect("valid wat");
        Ingot {
            name: name.into(),
            version: 1,
            language: "wat".into(),
            owner: "test".into(),
            status: "active".into(),
            created_at: Utc::now(),
            updated_at: Utc::now(),
            resource_limits: limits,
            wasm_bytes: wasm,
        }
    }

    const XECHO: &str = r#"
    (module
      (memory (export "memory") 1)
      (global $bump (mut i32) (i32.const 1024))
      (func (export "alloc") (param $len i32) (result i32)
        (local $ptr i32)
        (local.set $ptr (global.get $bump))
        (global.set $bump (i32.add (local.get $ptr) (local.get $len)))
        (local.get $ptr))
      (func (export "handle") (param $ptr i32) (param $len i32) (result i64)
        (i64.or
          (i64.shl (i64.extend_i32_u (local.get $ptr)) (i64.const 32))
          (i64.extend_i32_u (local.get $len))))
    )
    "#;

    #[test]
    fn host_policy_tables() {
        assert!(!is_host_allowed("example.com", &[]));
        assert!(is_host_allowed("example.com", &["*".into()]));
        assert!(is_host_allowed("EXAMPLE.com", &["example.com".into()]));
        assert!(is_host_allowed("example.com", &["  Example.COM ".into()]));
        assert!(is_host_allowed("example.com", &["*.example.com".into()]));
        assert!(is_host_allowed("a.example.com", &["*.example.com".into()]));
        assert!(is_host_allowed(
            "a.b.example.com",
            &["*.example.com".into()]
        ));
        assert!(!is_host_allowed(
            "badexample.com",
            &["*.example.com".into()]
        ));
        assert!(!is_host_allowed(
            "example.com.evil.com",
            &["*.example.com".into()]
        ));
        assert!(!is_host_allowed("example.com", &["other.com".into()]));
        assert!(host_matches_pattern("x.io", "*"));
        assert!(!host_matches_pattern("x.io", "*.y.io"));
        assert!(host_matches_pattern("y.io", "*.y.io"));
        // Under-policies: ingot list and floor are independent gates.
        assert!(is_host_allowed_under_policies(
            "a.com",
            &["a.com".into()],
            None
        ));
        assert!(!is_host_allowed_under_policies(
            "a.com",
            &["a.com".into()],
            Some(&[])
        ));
        assert!(is_host_allowed_under_policies(
            "a.com",
            &["*.com".into()],
            Some(&["a.com".into()])
        ));
        assert!(!is_host_allowed_under_policies(
            "a.com",
            &["*.com".into()],
            Some(&["b.com".into()])
        ));
        assert!(!is_host_allowed_under_policies("a.com", &[], None));
        assert!(!is_host_allowed_under_policies(
            "a.com",
            &[],
            Some(&["a.com".into()])
        ));
    }

    #[test]
    fn error_mapping_classification() {
        let e = map_wasm_error(wasmtime::Error::msg("boom"));
        assert!(
            matches!(&e, FoundryError::Execution(m) if m.contains("execution error") && m.contains("boom")),
            "{e:?}"
        );
        let e = map_wasm_error_with_context(wasmtime::Error::msg("boom"), "instantiate error");
        assert!(
            matches!(&e, FoundryError::Execution(m) if m.contains("instantiate error")),
            "{e:?}"
        );
        let e = map_wasm_error(wasmtime::Error::new(KvQuotaExceededError("quota!".into())));
        assert!(
            matches!(&e, FoundryError::QuotaExceeded(m) if m.contains("quota!")),
            "{e:?}"
        );
        let e = map_wasm_error_with_context(
            wasmtime::Error::from(wasmtime::Trap::Interrupt),
            "execution error",
        );
        assert!(
            matches!(&e, FoundryError::Timeout(m) if m.contains("interrupted (timeout)")),
            "{e:?}"
        );
        assert!(is_epoch_interrupt(&wasmtime::Error::from(
            wasmtime::Trap::Interrupt
        )));
        assert!(!is_epoch_interrupt(&wasmtime::Error::msg("nope")));
        // Display / Error impls of the typed quota error.
        let q = KvQuotaExceededError("full".into());
        assert_eq!(q.to_string(), "full");
        let _: &dyn std::error::Error = &q;
    }

    #[tokio::test]
    async fn compile_and_invalid_module_and_limits() {
        let eng = Engine::new().unwrap();
        let ing = xingot("echo", XECHO, ResourceLimits::default());
        assert!(eng.compile(&ing.wasm_bytes).is_ok());
        let e = eng.compile(b"not wasm at all").unwrap_err();
        assert!(
            matches!(&e, FoundryError::BadRequest(m) if m.contains("invalid WASM module")),
            "{e:?}"
        );
        let mut bad = xingot("echo", XECHO, ResourceLimits::default());
        bad.wasm_bytes = b"junk".to_vec();
        assert!(matches!(
            eng.execute(&bad, b"x").await.unwrap_err(),
            FoundryError::BadRequest(_)
        ));
        // run_module validates limits before executing.
        let big = xingot(
            "big",
            XECHO,
            ResourceLimits {
                memory_mb: 1_000_000,
                ..Default::default()
            },
        );
        assert!(
            matches!(eng.execute(&big, b"x").await.unwrap_err(), FoundryError::BadRequest(m) if m.contains("memory_mb"))
        );
        let mut mounted = ResourceLimits::default();
        mounted.allowed_paths.insert("k".into(), "/host".into());
        let ing = xingot("mounted", XECHO, mounted);
        assert!(
            matches!(eng.execute(&ing, b"x").await.unwrap_err(), FoundryError::BadRequest(m) if m.contains("mounts are disabled"))
        );
        let dup = xingot(
            "dup",
            XECHO,
            ResourceLimits {
                bindings: vec!["catalog".into(), "catalog".into()],
                ..Default::default()
            },
        );
        assert!(matches!(
            eng.execute(&dup, b"x").await.unwrap_err(),
            FoundryError::BadRequest(_)
        ));
    }

    #[tokio::test]
    async fn caches_invalidate_and_resolved_execution() {
        let eng = Engine::new().unwrap();
        let mut ing = xingot("echo", XECHO, ResourceLimits::default());
        assert_eq!(eng.execute(&ing, b"abc").await.unwrap(), b"abc");
        // Second run hits get_or_compile cache.
        assert_eq!(eng.execute(&ing, b"abcd").await.unwrap(), b"abcd");
        eng.invalidate_cache("echo");
        eng.invalidate_cache("never-present"); // no-op, must not panic
        assert_eq!(eng.execute(&ing, b"z").await.unwrap(), b"z");
        // Version bump misses the name cache and recompiles.
        ing.version = 2;
        assert_eq!(eng.execute(&ing, b"v2").await.unwrap(), b"v2");
        // Content-addressed path: same hash hits sha cache, new hash recompiles.
        let ing2 = xingot("other-name", XECHO, ResourceLimits::default());
        assert_eq!(
            eng.execute_resolved("hash-one", &ing2, b"one", ExecuteOptions::default())
                .await
                .unwrap(),
            b"one"
        );
        assert_eq!(
            eng.execute_resolved("hash-one", &ing2, b"two", ExecuteOptions::default())
                .await
                .unwrap(),
            b"two"
        );
        assert_eq!(
            eng.execute_resolved("hash-two", &ing2, b"three", ExecuteOptions::default())
                .await
                .unwrap(),
            b"three"
        );
        let mut junk = xingot("junk", XECHO, ResourceLimits::default());
        junk.wasm_bytes = b"junk".to_vec();
        assert!(
            eng.execute_resolved("hash-bad", &junk, b"", ExecuteOptions::default())
                .await
                .unwrap_err()
                .to_string()
                .contains("invalid WASM")
        );
    }

    #[tokio::test]
    async fn empty_input_native_abi() {
        let eng = Engine::new().unwrap();
        let ing = xingot("echo", XECHO, ResourceLimits::default());
        assert_eq!(eng.execute(&ing, b"").await.unwrap(), Vec::<u8>::new());
    }

    const SIMPLE_HANDLE_TMPL: &str = r#"
    (module
      (import "wasi_snapshot_preview1" "fd_write"
        (func $fd_write (param i32 i32 i32 i32) (result i32)))
      (memory (export "memory") 1)
      (data (i32.const 0) "OUT!")
      (data (i32.const 100) "\00\00\00\00\04\00\00\00")
    "#;

    #[tokio::test]
    async fn simple_handle_and_start_paths() {
        let eng = Engine::new().unwrap();
        // handle() -> i32 = 0 writes to stdout via fd_write.
        let wat = format!(
            r#"{SIMPLE_HANDLE_TMPL}
              (func (export "handle") (result i32)
                (drop (call $fd_write (i32.const 1) (i32.const 100) (i32.const 1) (i32.const 200)))
                (i32.const 0))
            )"#
        );
        let ing = xingot("simple", &wat, ResourceLimits::default());
        assert_eq!(eng.execute(&ing, b"ignored").await.unwrap(), b"OUT!");
        // handle() -> i32 nonzero is an execution failure.
        let wat = format!(
            r#"{SIMPLE_HANDLE_TMPL}
              (func (export "handle") (result i32) (i32.const 7))
            )"#
        );
        let ing = xingot("simple-bad", &wat, ResourceLimits::default());
        let e = eng.execute(&ing, b"").await.unwrap_err();
        assert!(
            matches!(&e, FoundryError::Execution(m) if m.contains("plugin exited with code 7")),
            "{e:?}"
        );
        // _start returning normally yields stdout.
        let wat = format!(
            r#"{SIMPLE_HANDLE_TMPL}
              (func (export "_start")
                (drop (call $fd_write (i32.const 1) (i32.const 100) (i32.const 1) (i32.const 200))))
            )"#
        );
        let ing = xingot("starter", &wat, ResourceLimits::default());
        assert_eq!(eng.execute(&ing, b"").await.unwrap(), b"OUT!");
    }

    #[tokio::test]
    async fn wasi_proc_exit_paths_and_no_entrypoint() {
        let eng = Engine::new().unwrap();
        let mk = |code: i32| {
            format!(
                r#"(module
                  (import "wasi_snapshot_preview1" "proc_exit" (func $pe (param i32)))
                  (memory (export "memory") 1)
                  (func (export "_start") (call $pe (i32.const {code})))
                )"#
            )
        };
        let ing = xingot("exit0", &mk(0), ResourceLimits::default());
        assert_eq!(eng.execute(&ing, b"").await.unwrap(), Vec::<u8>::new());
        let ing = xingot("exit3", &mk(3), ResourceLimits::default());
        let e = eng.execute(&ing, b"").await.unwrap_err();
        assert!(
            matches!(&e, FoundryError::Execution(m) if m.contains("plugin exited with code 3")),
            "{e:?}"
        );
        // Neither handle nor _start.
        let ing = xingot(
            "noentry",
            r#"(module (memory (export "memory") 1)
                 (func (export "alloc") (param i32) (result i32) (i32.const 0)))"#,
            ResourceLimits::default(),
        );
        let e = eng.execute(&ing, b"").await.unwrap_err();
        assert!(
            matches!(&e, FoundryError::Execution(m) if m.contains("neither `handle` nor `_start`")),
            "{e:?}"
        );
        // Unsatisfied import fails instantiation.
        let ing = xingot(
            "badimport",
            r#"(module
                 (import "env" "missing" (func $m (param i32 i32) (result i64)))
                 (memory (export "memory") 1)
                 (func (export "alloc") (param i32) (result i32) (i32.const 0))
                 (func (export "handle") (param i32 i32) (result i64)
                   (call $m (i32.const 0) (i32.const 0))))"#,
            ResourceLimits::default(),
        );
        let e = eng.execute(&ing, b"").await.unwrap_err();
        assert!(
            matches!(&e, FoundryError::Execution(m) if m.contains("instantiate error")),
            "{e:?}"
        );
    }

    #[tokio::test]
    async fn native_abi_guest_contract_failures() {
        let eng = Engine::new().unwrap();
        let run = |name: &str, wat: &str, input: &[u8]| {
            let eng2 = &eng;
            let ing = xingot(name, wat, ResourceLimits::default());
            let inp = input.to_vec();
            async move { eng2.execute(&ing, &inp).await }
        };
        // Missing alloc export with non-empty input.
        let wat = r#"(module (memory (export "memory") 1)
            (func (export "handle") (param i32 i32) (result i64) (i64.const 0)))"#;
        let e = run("noalloc", wat, b"x").await.unwrap_err();
        assert!(
            matches!(&e, FoundryError::Execution(m) if m.contains("missing `alloc")),
            "{e:?}"
        );
        // Missing memory export (alloc present).
        let wat = r#"(module
            (func (export "alloc") (param i32) (result i32) (i32.const 0))
            (func (export "handle") (param i32 i32) (result i64) (i64.const 0)))"#;
        let e = run("nomem", wat, b"x").await.unwrap_err();
        assert!(
            matches!(&e, FoundryError::Execution(m) if m.contains("missing `memory")),
            "{e:?}"
        );
        // alloc returns a pointer at the very end of memory: write fails.
        let wat = r#"(module (memory (export "memory") 1)
            (func (export "alloc") (param i32) (result i32) (i32.const 65536))
            (func (export "handle") (param i32 i32) (result i64) (i64.const 0)))"#;
        let e = run("oobwrite", wat, b"xyz").await.unwrap_err();
        assert!(
            matches!(&e, FoundryError::Execution(m) if m.contains("memory write error")),
            "{e:?}"
        );
        // handle returns an out-of-bounds packed range.
        let wat = r#"(module (memory (export "memory") 1)
            (func (export "alloc") (param i32) (result i32) (i32.const 0))
            (func (export "handle") (param i32 i32) (result i64)
              (i64.or (i64.shl (i64.const 65530) (i64.const 32)) (i64.const 100))))"#;
        let e = run("oobread", wat, b"").await.unwrap_err();
        assert!(
            matches!(&e, FoundryError::Execution(m) if m.contains("memory read out of bounds")),
            "{e:?}"
        );
        // alloc traps.
        let wat = r#"(module (memory (export "memory") 1)
            (func (export "alloc") (param i32) (result i32) unreachable)
            (func (export "handle") (param i32 i32) (result i64) (i64.const 0)))"#;
        let e = run("alloc-trap", wat, b"x").await.unwrap_err();
        assert!(matches!(e, FoundryError::Execution(_)));
    }

    #[tokio::test]
    async fn execute_with_cancel_paths() {
        let eng = Engine::new().unwrap();
        let ing = xingot("echo", XECHO, ResourceLimits::default());
        // Already-cancelled watch fails before compiling/running.
        let (_tx, rx) = tokio::sync::watch::channel(true);
        let e = eng
            .execute_with_cancel(&ing, b"x", ExecuteOptions::default(), rx)
            .await
            .unwrap_err();
        assert!(
            matches!(&e, FoundryError::Execution(m) if m.contains("cancelled: lease lost")),
            "{e:?}"
        );
        // Uncancelled runs normally.
        let (_tx, rx) = tokio::sync::watch::channel(false);
        assert_eq!(
            eng.execute_with_cancel(&ing, b"hi", ExecuteOptions::default(), rx)
                .await
                .unwrap(),
            b"hi"
        );
        // A spinning guest is stopped by its epoch deadline (Timeout), not by
        // the cancel watch: the guest blocks the executor thread inside
        // run_module's poll, so the watch cannot be observed mid-flight.
        // (Pre-flight cancellation above is the observable cancel path.)
        let loop_wat = r#"(module
          (memory (export "memory") 1)
          (func (export "alloc") (param i32) (result i32) (i32.const 0))
          (func (export "handle") (param i32 i32) (result i64)
            (loop $l (br $l)) (i64.const 0)))"#;
        let spin = xingot(
            "spin",
            loop_wat,
            ResourceLimits {
                timeout_ms: 80,
                ..Default::default()
            },
        );
        let (_tx, rx) = tokio::sync::watch::channel(false);
        let e = eng
            .execute_with_cancel(&spin, b"", ExecuteOptions::default(), rx)
            .await
            .unwrap_err();
        assert!(matches!(e, FoundryError::Timeout(_)), "{e:?}");
    }

    const HOSTFN_PREAMBLE: &str = r#"
      (memory (export "memory") 1)
      (global $bump (mut i32) (i32.const 8192))
      (func (export "alloc") (param $len i32) (result i32)
        (local $ptr i32)
        (local.set $ptr (global.get $bump))
        (global.set $bump (i32.add (local.get $ptr) (local.get $len)))
        (local.get $ptr))
    "#;

    #[tokio::test]
    async fn hostfn_bad_ranges_and_missing_config() {
        let eng = Engine::new().unwrap();
        // log_msg and kv_get tolerate negative / OOB / empty ranges (no-ops).
        let wat = format!(
            r#"(module
              (import "foundry" "log_msg" (func $log (param i32 i32)))
              (import "foundry" "kv_get" (func $kvget (param i32 i32) (result i64)))
              (import "foundry" "get_config" (func $getcfg (param i32 i32) (result i64)))
              {HOSTFN_PREAMBLE}
              (data (i32.const 0) "missing_key")
              (func (export "handle") (param i32 i32) (result i64)
                (call $log (i32.const -1) (i32.const 4))
                (call $log (i32.const 0) (i32.const 0))
                (call $log (i32.const 999999) (i32.const 4))
                (drop (call $kvget (i32.const 0) (i32.const 0)))
                (drop (call $kvget (i32.const -1) (i32.const 3)))
                (drop (call $kvget (i32.const 60000) (i32.const 10000)))
                (drop (call $kvget (i32.const 2147483647) (i32.const 2147483647)))
                (call $getcfg (i32.const 0) (i32.const 11)))
            )"#
        );
        let ing = xingot("bad-ranges", &wat, ResourceLimits::default());
        assert_eq!(eng.execute(&ing, b"").await.unwrap(), Vec::<u8>::new());
        // Empty-string config values read back as absent (packed 0).
        let mut limits = ResourceLimits::default();
        limits.config.insert("empty_key".into(), String::new());
        let wat = format!(
            r#"(module
              (import "foundry" "get_config" (func $getcfg (param i32 i32) (result i64)))
              {HOSTFN_PREAMBLE}
              (data (i32.const 0) "empty_key")
              (func (export "handle") (param i32 i32) (result i64)
                (call $getcfg (i32.const 0) (i32.const 9)))
            )"#
        );
        let ing = xingot("empty-cfg", &wat, limits);
        assert_eq!(eng.execute(&ing, b"").await.unwrap(), Vec::<u8>::new());
        // Present config but guest alloc is unusable in three different ways:
        // each must degrade to packed 0 rather than trap.
        for (label, alloc_decl) in [
            (
                "alloc-trap-cfg",
                "(func (export \"alloc\") (param i32) (result i32) unreachable)",
            ),
            (
                "alloc-global-cfg",
                "(global (export \"alloc\") i32 (i32.const 0))",
            ),
            (
                "alloc-oob-cfg",
                "(func (export \"alloc\") (param i32) (result i32) (i32.const 65536))",
            ),
        ] {
            let wat = format!(
                r#"(module
                  (import "foundry" "get_config" (func $getcfg (param i32 i32) (result i64)))
                  (memory (export "memory") 1)
                  {alloc_decl}
                  (data (i32.const 0) "present_key")
                  (func (export "handle") (param i32 i32) (result i64)
                    (call $getcfg (i32.const 0) (i32.const 11)))
                )"#
            );
            let mut limits = ResourceLimits::default();
            limits.config.insert("present_key".into(), "v".into());
            let ing = xingot(label, &wat, limits);
            assert_eq!(
                eng.execute(&ing, b"").await.unwrap(),
                Vec::<u8>::new(),
                "{label}"
            );
        }
        // Guest with config read but no alloc export at all.
        let wat = r#"(module
              (import "foundry" "get_config" (func $getcfg (param i32 i32) (result i64)))
              (memory (export "memory") 1)
              (data (i32.const 0) "present_key")
              (func (export "handle") (param i32 i32) (result i64)
                (call $getcfg (i32.const 0) (i32.const 11))))"#;
        let mut limits = ResourceLimits::default();
        limits.config.insert("present_key".into(), "v".into());
        let ing = xingot("noalloc-cfg", wat, limits);
        assert_eq!(eng.execute(&ing, b"").await.unwrap(), Vec::<u8>::new());
    }

    #[tokio::test]
    async fn kv_set_invalid_range_traps_and_quota_classifies() {
        let eng = Engine::new().unwrap();
        // Invalid key range traps the invocation.
        let wat = format!(
            r#"(module
              (import "foundry" "kv_set" (func $kvset (param i32 i32 i32 i32)))
              {HOSTFN_PREAMBLE}
              (data (i32.const 0) "somekey")
              (func (export "handle") (param i32 i32) (result i64)
                (call $kvset (i32.const -1) (i32.const 4) (i32.const 0) (i32.const 4))
                (i64.const 0)))"#
        );
        let ing = xingot("kv-badptr", &wat, ResourceLimits::default());
        let e = eng.execute(&ing, b"").await.unwrap_err();
        assert!(matches!(&e, FoundryError::Execution(_)), "{e:?}");
        // Fill the per-ingot entry quota (1024) via the host provider, then a
        // guest kv_set of a new key must surface as QuotaExceeded (typed).
        let hostfns = eng.hostfns();
        for i in 0..1024 {
            assert!(hostfns.kv_set("kv-quota", &format!("k{i}"), b"v".to_vec()));
        }
        assert!(!hostfns.kv_set("kv-quota", "overflow", b"v".to_vec()));
        let wat = format!(
            r#"(module
              (import "foundry" "kv_set" (func $kvset (param i32 i32 i32 i32)))
              {HOSTFN_PREAMBLE}
              (data (i32.const 0) "overflow")
              (data (i32.const 64) "v")
              (func (export "handle") (param i32 i32) (result i64)
                (call $kvset (i32.const 0) (i32.const 8) (i32.const 64) (i32.const 1))
                (i64.const 0)))"#
        );
        let ing = xingot("kv-quota", &wat, ResourceLimits::default());
        let e = eng.execute(&ing, b"").await.unwrap_err();
        assert!(matches!(&e, FoundryError::QuotaExceeded(_)), "{e:?}");
    }

    struct XStubBinding;
    #[async_trait]
    impl BindingResolver for XStubBinding {
        async fn call(&self, _caller: &BindingCaller, name: &str, _raw: &[u8]) -> Vec<u8> {
            BindingEnvelope::success_bytes(200, format!("ok:{name}"))
        }
        fn names(&self) -> Vec<String> {
            vec!["catalog".into()]
        }
    }

    const BINDING_WAT: &str = r#"
    (module
      (import "foundry" "binding_call" (func $bc (param i32 i32 i32 i32) (result i64)))
      (memory (export "memory") 1)
      (data (i32.const 0) "catalog")
      (data (i32.const 16) "{}")
      (global $bump (mut i32) (i32.const 1024))
      (func (export "alloc") (param $len i32) (result i32)
        (local $ptr i32)
        (local.set $ptr (global.get $bump))
        (global.set $bump (i32.add (local.get $ptr) (local.get $len)))
        (local.get $ptr))
      (func (export "handle") (param i32 i32) (result i64)
        (call $bc (i32.const 0) (i32.const 7) (i32.const 16) (i32.const 2)))
    )
    "#;

    #[tokio::test]
    async fn binding_call_disabled_unconfigured_and_bad_ptr() {
        let granted = ResourceLimits {
            bindings: vec!["catalog".into()],
            ..Default::default()
        };
        // No resolver configured at all -> ERR_DISABLED envelope as guest output.
        let eng = Engine::new().unwrap();
        let ing = xingot("b-none", BINDING_WAT, granted.clone());
        let out = eng.execute(&ing, b"").await.unwrap();
        let env: BindingEnvelope = serde_json::from_slice(&out).unwrap();
        assert_eq!(env.error.as_deref(), Some(binding::ERR_DISABLED));
        // disable_bindings strips grants even with a resolver installed.
        eng.set_bindings(Some(Arc::new(XStubBinding)));
        let ing = xingot("b-disabled", BINDING_WAT, granted.clone());
        let out = eng
            .execute_with_options(
                &ing,
                b"",
                ExecuteOptions {
                    disable_bindings: true,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let env: BindingEnvelope = serde_json::from_slice(&out).unwrap();
        assert_eq!(env.error.as_deref(), Some(binding::ERR_NOT_GRANTED));
        // Clearing the resolver returns to the disabled envelope.
        eng.set_bindings(None);
        let ing = xingot("b-cleared", BINDING_WAT, granted);
        let out = eng.execute(&ing, b"").await.unwrap();
        let env: BindingEnvelope = serde_json::from_slice(&out).unwrap();
        assert_eq!(env.error.as_deref(), Some(binding::ERR_DISABLED));
        // Invalid name pointer returns packed 0 (empty guest output).
        let wat = format!(
            r#"(module
              (import "foundry" "binding_call" (func $bc (param i32 i32 i32 i32) (result i64)))
              {HOSTFN_PREAMBLE}
              (func (export "handle") (param i32 i32) (result i64)
                (call $bc (i32.const -1) (i32.const 3) (i32.const 0) (i32.const 0)))
            )"#
        );
        let ing = xingot("b-badptr", &wat, ResourceLimits::default());
        assert_eq!(eng.execute(&ing, b"").await.unwrap(), Vec::<u8>::new());
    }

    // --- http_fetch via a localhost TCP stub -------------------------------
    // Serves each queued response on successive connections and records the
    // raw request bytes of the first connection.
    fn spawn_http_stub<F: FnOnce(u16) -> Vec<Vec<u8>> + Send + 'static>(
        make_responses: F,
    ) -> (
        u16,
        Arc<std::sync::Mutex<Vec<u8>>>,
        tokio::task::JoinHandle<()>,
    ) {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let port = listener.local_addr().unwrap().port();
        let responses = make_responses(port);
        let captured = Arc::new(std::sync::Mutex::new(Vec::new()));
        let cap2 = captured.clone();
        let handle = tokio::task::spawn_blocking(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            rt.block_on(async move {
                let listener = tokio::net::TcpListener::from_std(listener).unwrap();
                for (idx, resp) in responses.iter().enumerate() {
                    let Ok(Ok((mut sock, _))) =
                        tokio::time::timeout(Duration::from_secs(10), listener.accept()).await
                    else {
                        break;
                    };
                    use tokio::io::{AsyncReadExt, AsyncWriteExt};
                    let mut buf = vec![0u8; 8192];
                    // Read request headers (and a little body, if already sent).
                    let mut got: Vec<u8> = Vec::new();
                    let _ = tokio::time::timeout(Duration::from_millis(300), async {
                        loop {
                            match sock.read(&mut buf).await {
                                Ok(0) | Err(_) => break,
                                Ok(n) => {
                                    got.extend_from_slice(&buf[..n]);
                                    if got.windows(4).any(|w| w == b"\r\n\r\n") && got.len() > 64 {
                                        break;
                                    }
                                }
                            }
                        }
                    })
                    .await;
                    if idx == 0 {
                        *cap2.lock().unwrap() = got;
                    }
                    let _ = sock.write_all(resp).await;
                    let _ = sock.flush().await;
                }
                // Keep listener alive until dropped by task end.
                tokio::time::sleep(Duration::from_millis(50)).await;
            });
        });
        (port, captured, handle)
    }

    fn http_fetch_wat(json: &str) -> String {
        let escaped = json.replace('\\', "\\\\").replace('"', "\\\"");
        format!(
            r#"(module
              (import "foundry" "http_fetch" (func $hf (param i32 i32) (result i64)))
              {HOSTFN_PREAMBLE}
              (data (i32.const 0) "{escaped}")
              (func (export "handle") (param i32 i32) (result i64)
                (call $hf (i32.const 0) (i32.const {len})))
            )"#,
            len = json.len()
        )
    }

    fn local_client() -> reqwest::Client {
        reqwest::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(5))
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .unwrap()
    }

    #[tokio::test]
    async fn http_fetch_rejects_bad_requests_before_network() {
        let eng = Engine::new().unwrap();
        eng.set_http_client(local_client());
        let run = |name: &str, json: &str, limits: ResourceLimits| {
            let wat = http_fetch_wat(json);
            let ing = xingot(name, &wat, limits);
            let eng = &eng;
            async move { eng.execute(&ing, b"").await.unwrap() }
        };
        // Not JSON.
        let wat = format!(
            r#"(module
              (import "foundry" "http_fetch" (func $hf (param i32 i32) (result i64)))
              {HOSTFN_PREAMBLE}
              (data (i32.const 0) "not-json")
              (func (export "handle") (param i32 i32) (result i64)
                (call $hf (i32.const 0) (i32.const 8)))
            )"#
        );
        let ing = xingot("hf-notjson", &wat, ResourceLimits::default());
        assert_eq!(eng.execute(&ing, b"").await.unwrap(), Vec::<u8>::new());
        // Unparseable URL.
        let out = run(
            "hf-badurl",
            r#"{"url":"://nope"}"#,
            ResourceLimits::default(),
        )
        .await;
        assert_eq!(out, Vec::<u8>::new());
        // Non-http(s) scheme.
        let out = run(
            "hf-ftp",
            r#"{"url":"ftp://example.com/x"}"#,
            ResourceLimits::default(),
        )
        .await;
        assert_eq!(out, Vec::<u8>::new());
        // Host not allowed by the ingot allowlist (empty denies all).
        let out = run(
            "hf-denied",
            r#"{"url":"http://127.0.0.1:9/x"}"#,
            ResourceLimits::default(),
        )
        .await;
        assert_eq!(out, Vec::<u8>::new());
        // Disallowed by the floor policy even though the ingot allows "*".
        let limits = ResourceLimits {
            allowed_hosts: vec!["*".into()],
            ..Default::default()
        };
        let wat = http_fetch_wat(r#"{"url":"http://127.0.0.1:9/x"}"#);
        let ing = xingot("hf-floor", &wat, limits);
        let out = eng
            .execute_with_options(
                &ing,
                b"",
                ExecuteOptions {
                    allowed_hosts_floor: Some(vec!["example.com".into()]),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        assert_eq!(out, Vec::<u8>::new());
        // Allowed host but connection refused (closed port) -> empty output.
        let drop_listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let closed_port = drop_listener.local_addr().unwrap().port();
        drop(drop_listener);
        let limits = ResourceLimits {
            allowed_hosts: vec!["127.0.0.1".into()],
            ..Default::default()
        };
        let json = format!(r#"{{"url":"http://127.0.0.1:{closed_port}/x"}}"#);
        let out = run("hf-refused", &json, limits).await;
        assert_eq!(out, Vec::<u8>::new());
        // Invalid guest pointer range.
        let wat = format!(
            r#"(module
              (import "foundry" "http_fetch" (func $hf (param i32 i32) (result i64)))
              {HOSTFN_PREAMBLE}
              (func (export "handle") (param i32 i32) (result i64)
                (call $hf (i32.const -1) (i32.const 4)))
            )"#
        );
        let ing = xingot("hf-badptr", &wat, ResourceLimits::default());
        assert_eq!(eng.execute(&ing, b"").await.unwrap(), Vec::<u8>::new());
    }

    #[tokio::test]
    async fn http_fetch_success_and_redirect_and_oversized() {
        let eng = Engine::new().unwrap();
        eng.set_http_client(local_client());
        let allow_local = || ResourceLimits {
            allowed_hosts: vec!["127.0.0.1".into()],
            ..Default::default()
        };
        // Plain GET success returns the body via the guest alloc path.
        let (port, captured, srv) = spawn_http_stub(|_| {
            vec![b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\nConnection: close\r\n\r\nhello".to_vec()]
        });
        let json = format!(r#"{{"url":"http://127.0.0.1:{port}/ping"}}"#);
        let ing = xingot("hf-ok", &http_fetch_wat(&json), allow_local());
        assert_eq!(eng.execute(&ing, b"").await.unwrap(), b"hello");
        let _ = srv.await;
        assert!(String::from_utf8_lossy(&captured.lock().unwrap()).contains("GET /ping"));
        // POST with body + header + bogus method falling back to GET on the
        // fallback path: use a valid POST here; the server replies fixed bytes.
        let (port, captured, srv) = spawn_http_stub(|_| {
            vec![
                b"HTTP/1.1 201 Created\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok"
                    .to_vec(),
            ]
        });
        let json = format!(
            r#"{{"url":"http://127.0.0.1:{port}/submit","method":"POST","body":"payload","headers":{{"X-Test":"yes"}}}}"#
        );
        let ing = xingot("hf-post", &http_fetch_wat(&json), allow_local());
        assert_eq!(eng.execute(&ing, b"").await.unwrap(), b"ok");
        let _ = srv.await;
        let req = String::from_utf8_lossy(&captured.lock().unwrap()).to_string();
        assert!(req.contains("POST /submit"), "{req}");
        // Redirect with a no-redirect client: body is empty, guest gets nothing.
        let (port, _, srv) = spawn_http_stub(|_| {
            vec![
            b"HTTP/1.1 302 Found\r\nLocation: http://127.0.0.1/elsewhere\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".to_vec(),
        ]
        });
        let json = format!(r#"{{"url":"http://127.0.0.1:{port}/redir"}}"#);
        let ing = xingot("hf-redir", &http_fetch_wat(&json), allow_local());
        assert_eq!(eng.execute(&ing, b"").await.unwrap(), Vec::<u8>::new());
        let _ = srv.await;
        // Declared oversized Content-Length is rejected without reading a body.
        let (port, _, srv) = spawn_http_stub(|_| {
            vec![
                b"HTTP/1.1 200 OK\r\nContent-Length: 2097152\r\nConnection: close\r\n\r\n".to_vec(),
            ]
        });
        let json = format!(r#"{{"url":"http://127.0.0.1:{port}/big"}}"#);
        let ing = xingot("hf-big-cl", &http_fetch_wat(&json), allow_local());
        assert_eq!(eng.execute(&ing, b"").await.unwrap(), Vec::<u8>::new());
        let _ = srv.await;
        // Chunked oversized body (no Content-Length) rejected mid-stream.
        let mut resp: Vec<u8> =
            b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n".to_vec();
        let chunk = vec![b'a'; 1 << 20];
        resp.extend_from_slice(format!("{:x}\r\n", chunk.len()).as_bytes());
        resp.extend_from_slice(&chunk);
        resp.extend_from_slice(b"\r\n1\r\nx\r\n0\r\n\r\n");
        let (port, _, srv) = spawn_http_stub(|_| vec![resp]);
        let json = format!(r#"{{"url":"http://127.0.0.1:{port}/big2"}}"#);
        let ing = xingot("hf-big-stream", &http_fetch_wat(&json), allow_local());
        assert_eq!(eng.execute(&ing, b"").await.unwrap(), Vec::<u8>::new());
        let _ = srv.await;
    }

    #[tokio::test]
    async fn http_fetch_redirect_to_disallowed_host_is_rejected() {
        // Client that follows redirects: the landing host (127.0.0.1) is not
        // the allowed host (localhost), so the body must be withheld.
        let client = reqwest::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(5))
            .redirect(reqwest::redirect::Policy::limited(5))
            .build()
            .unwrap();
        let eng = Engine::new().unwrap();
        eng.set_http_client(client);
        let (port, _, srv) = spawn_http_stub(|port| {
            vec![
                format!(
                    "HTTP/1.1 302 Found\r\nLocation: http://127.0.0.1:{port}/landing\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                )
                .into_bytes(),
                b"HTTP/1.1 200 OK\r\nContent-Length: 6\r\nConnection: close\r\n\r\nlanded".to_vec(),
            ]
        });
        let json = format!(r#"{{"url":"http://localhost:{port}/start"}}"#);
        let limits = ResourceLimits {
            allowed_hosts: vec!["localhost".into()],
            ..Default::default()
        };
        let ing = xingot("hf-final-host", &http_fetch_wat(&json), limits);
        let out = eng.execute(&ing, b"").await.unwrap();
        assert_eq!(out, Vec::<u8>::new());
        let _ = srv.await;
    }
}
