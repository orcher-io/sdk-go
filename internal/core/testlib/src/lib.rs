//! The part of the core library's C interface that the Go loader uses, with a
//! few calls that only its tests make. The core library itself is sdk-core's.

use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

use tokio::sync::Notify;

/// How a call ended.
#[repr(C)]
pub struct OrcherDone {
    id: u64,
    status: i64,
    ptr: *mut u8,
    len: usize,
    handle: *mut std::ffi::c_void,
}

const OK: i64 = 0;
const ENDED: i64 = 1;
const CANCELLED: i64 = 2;
const FAILED: i64 = -1;

type Answer = (i64, Vec<u8>);

struct Shared {
    done: Mutex<VecDeque<(u64, Answer)>>,
    arrived: Condvar,
    cancels: Mutex<HashMap<u64, Arc<Notify>>>,
}

pub struct Runtime {
    tokio: tokio::runtime::Runtime,
    shared: Arc<Shared>,
}

impl Runtime {
    /// Runs `call`, and puts its answer on the queue exactly once: also when
    /// it panics, and when it is cancelled.
    fn start(&self, id: u64, call: impl Future<Output = Answer> + Send + 'static) {
        let shared = Arc::clone(&self.shared);
        let cancel = Arc::new(Notify::new());
        shared
            .cancels
            .lock()
            .unwrap()
            .insert(id, Arc::clone(&cancel));
        let call = self.tokio.spawn(call);
        let abort = call.abort_handle();
        self.tokio.spawn(async move {
            tokio::pin!(call);
            let ended = tokio::select! {
                ended = &mut call => ended,
                () = cancel.notified() => { abort.abort(); call.await }
            };
            let answer = match ended {
                Ok(answer) => answer,
                Err(e) if e.is_cancelled() => (CANCELLED, Vec::new()),
                Err(e) => (FAILED, e.to_string().into_bytes()),
            };
            shared.cancels.lock().unwrap().remove(&id);
            shared.done.lock().unwrap().push_back((id, answer));
            shared.arrived.notify_one();
        });
    }
}

/// Starts a call: 0 once it is queued, -1 for no runtime.
fn start(rt: *const Runtime, id: u64, call: impl Future<Output = Answer> + Send + 'static) -> i32 {
    let Some(rt) = (unsafe { rt.as_ref() }) else {
        return -1;
    };
    rt.start(id, call);
    0
}

/// Bytes for the caller to free. None are null, never Rust's dangling pointer.
fn give(bytes: Vec<u8>) -> (*mut u8, usize) {
    if bytes.is_empty() {
        return (std::ptr::null_mut(), 0);
    }
    let bytes = bytes.into_boxed_slice();
    let len = bytes.len();
    (Box::into_raw(bytes).cast(), len)
}

unsafe fn copied(ptr: *const u8, len: usize) -> Vec<u8> {
    if len == 0 {
        return Vec::new();
    }
    unsafe { std::slice::from_raw_parts(ptr, len) }.to_vec()
}

#[no_mangle]
pub extern "C" fn orcher_abi_version() -> u32 {
    1
}

#[no_mangle]
pub extern "C" fn orcher_runtime_new(_worker_threads: u32) -> *mut Runtime {
    std::panic::catch_unwind(AssertUnwindSafe(|| {
        let Ok(tokio) = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
        else {
            return std::ptr::null_mut();
        };
        let shared = Arc::new(Shared {
            done: Mutex::default(),
            arrived: Condvar::new(),
            cancels: Mutex::default(),
        });
        Box::into_raw(Box::new(Runtime { tokio, shared }))
    }))
    .unwrap_or(std::ptr::null_mut())
}

/// # Safety
/// `rt` is a runtime, and `out` has room for `cap` answers.
#[no_mangle]
pub unsafe extern "C" fn orcher_wait(
    rt: *const Runtime,
    out: *mut OrcherDone,
    cap: usize,
    timeout_ms: u64,
) -> usize {
    let shared = unsafe { &(*rt).shared };
    let done = shared.done.lock().unwrap();
    let (mut done, _) = shared
        .arrived
        .wait_timeout_while(done, Duration::from_millis(timeout_ms), |d| d.is_empty())
        .unwrap();
    let n = done.len().min(cap);
    for (i, (id, (status, bytes))) in done.drain(..n).enumerate() {
        let (ptr, len) = give(bytes);
        unsafe {
            out.add(i).write(OrcherDone {
                id,
                status,
                ptr,
                len,
                handle: std::ptr::null_mut(),
            })
        };
    }
    n
}

/// # Safety
/// `ptr` and `len` are bytes this library returned, freed once.
#[no_mangle]
pub unsafe extern "C" fn orcher_bytes_free(ptr: *mut u8, len: usize) {
    if !ptr.is_null() {
        drop(unsafe { Box::from_raw(std::ptr::slice_from_raw_parts_mut(ptr, len)) });
    }
}

/// # Safety
/// `rt` is a runtime.
#[no_mangle]
pub unsafe extern "C" fn orcher_cancel(rt: *const Runtime, id: u64) {
    if let Some(cancel) = unsafe { &(*rt).shared }.cancels.lock().unwrap().get(&id) {
        cancel.notify_one();
    }
}

/// Answers with the bytes given, after `delay_ms`.
///
/// # Safety
/// `rt` is a runtime, and `ptr` has `len` bytes.
#[no_mangle]
pub unsafe extern "C" fn test_echo(
    rt: *const Runtime,
    id: u64,
    ptr: *const u8,
    len: usize,
    delay_ms: u64,
) -> i32 {
    let bytes = unsafe { copied(ptr, len) };
    start(rt, id, async move {
        if delay_ms > 0 {
            tokio::time::sleep(Duration::from_millis(delay_ms)).await;
        }
        (OK, bytes)
    })
}

/// Ends as a pull does when there is no more work.
///
/// # Safety
/// `rt` is a runtime.
#[no_mangle]
pub unsafe extern "C" fn test_ended(rt: *const Runtime, id: u64) -> i32 {
    start(rt, id, async { (ENDED, Vec::new()) })
}

/// Panics while it runs.
///
/// # Safety
/// `rt` is a runtime.
#[no_mangle]
pub unsafe extern "C" fn test_panic(rt: *const Runtime, id: u64) -> i32 {
    start(rt, id, async { panic!("a test panic") })
}

/// Connects the real core to `url`; answers with the error's text.
///
/// # Safety
/// `rt` is a runtime, and `ptr` has `len` bytes.
#[no_mangle]
pub unsafe extern "C" fn test_connect(
    rt: *const Runtime,
    id: u64,
    ptr: *const u8,
    len: usize,
) -> i32 {
    let url = String::from_utf8_lossy(&unsafe { copied(ptr, len) }).into_owned();
    start(rt, id, async move {
        let options =
            orcher_sdk_core::ConnectOptions::new(url).with_connect_timeout(Duration::from_secs(5));
        match orcher_sdk_core::Connection::connect(options).await {
            Ok(_) => (OK, Vec::new()),
            Err(e) => (FAILED, e.to_string().into_bytes()),
        }
    })
}
