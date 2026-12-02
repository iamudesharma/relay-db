//! Process-local SQLite VFS instrumentation for the embedded benchmark.
//! The real VFS receives its original self pointer. Every real file also keeps
//! its own method table: unix VFS locking modes depend on that table's identity.
use std::{
    ffi::{c_char, c_int, c_void},
    mem::{MaybeUninit, offset_of},
    ptr,
    sync::{
        OnceLock,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
    time::Instant,
};

use anyhow::{Result, anyhow};
use rusqlite::ffi;
use serde_json::{Value, json};

type Vfs = ffi::sqlite3_vfs;
type File = ffi::sqlite3_file;
type Methods = ffi::sqlite3_io_methods;
type Symbol = Option<unsafe extern "C" fn(*mut Vfs, *mut c_void, *const c_char)>;

struct Counters {
    write_bytes: AtomicU64,
    calls: AtomicU64,
    nanos: AtomicU64,
    failed: AtomicU64,
    full: AtomicU64,
    normal: AtomicU64,
    data_only: AtomicU64,
}

const CLASSES: [&str; 4] = ["database", "wal", "rollback_journal", "other"];
static COUNTERS: [Counters; 4] = [const {
    Counters {
        write_bytes: AtomicU64::new(0),
        calls: AtomicU64::new(0),
        nanos: AtomicU64::new(0),
        failed: AtomicU64::new(0),
        full: AtomicU64::new(0),
        normal: AtomicU64::new(0),
        data_only: AtomicU64::new(0),
    }
}; 4];

pub struct Snapshot([[u64; 7]; 4]);
impl Snapshot {
    pub fn now() -> Self {
        Self(std::array::from_fn(|i| {
            let c = &COUNTERS[i];
            [
                c.calls.load(Relaxed),
                c.nanos.load(Relaxed),
                c.failed.load(Relaxed),
                c.full.load(Relaxed),
                c.normal.load(Relaxed),
                c.data_only.load(Relaxed),
                c.write_bytes.load(Relaxed),
            ]
        }))
    }
    pub fn since(&self, start: &Self) -> Value {
        let rows: Vec<_> = (0..CLASSES.len())
            .map(|i| std::array::from_fn::<_, 6, _>(|j| self.0[i][j] - start.0[i][j]))
            .collect();
        let totals = std::array::from_fn::<_, 6, _>(|j| rows.iter().map(|r| r[j]).sum::<u64>());
        json!({"scope":"SQLite VFS xSync completions during workload and drain, all connections in process",
            "columns":["calls","elapsed_ns","errors","sync_full","sync_normal","data_only"],
            "classes":CLASSES,"deltas":rows,"total":totals,
            "successful_xwrite_bytes_by_class":std::array::from_fn::<_,4,_>(|i| self.0[i][6] - start.0[i][6])})
    }
}

fn class(flags: c_int) -> usize {
    if flags & ffi::SQLITE_OPEN_MAIN_DB != 0 {
        0
    } else if flags & ffi::SQLITE_OPEN_WAL != 0 {
        1
    } else if flags
        & (ffi::SQLITE_OPEN_MAIN_JOURNAL
            | ffi::SQLITE_OPEN_TEMP_JOURNAL
            | ffi::SQLITE_OPEN_SUBJOURNAL
            | ffi::SQLITE_OPEN_SUPER_JOURNAL)
        != 0
    {
        2
    } else {
        3
    }
}

#[repr(C)]
struct MeterFile {
    public: File, // SQLite passes a pointer to this first field.
    real: *mut File,
    methods: Methods,
    class: usize,
}

unsafe fn parent(vfs: *mut Vfs) -> *mut Vfs {
    // SAFETY: install wrote the live default VFS pointer here before registration.
    unsafe { (*vfs).pAppData.cast() }
}
unsafe fn real(file: *mut File) -> *mut File {
    // SAFETY: SQLite calls these methods only on handles created by open.
    unsafe { (*file.cast::<MeterFile>()).real }
}

// Preserve signatures, optional callbacks and the exact original VFS/file
// pointer. A trampoline is installed only for a non-null parent callback.
macro_rules! vfs_method {
    ($name:ident, $field:ident, ($($arg:ident: $ty:ty),*) -> $ret:ty) => {
        unsafe extern "C" fn $name(vfs:*mut Vfs,$($arg:$ty),*) -> $ret {
            unsafe {
                let lower=parent(vfs);
                ((*lower).$field.expect("registered VFS callback"))(lower,$($arg),*)
            }
        }
    };
}
macro_rules! file_method {
    ($name:ident, $field:ident, ($($arg:ident: $ty:ty),*) -> $ret:ty) => {
        unsafe extern "C" fn $name(file:*mut File,$($arg:$ty),*) -> $ret {
            unsafe {
                let lower=real(file);
                ((*(*lower).pMethods).$field.expect("opened file callback"))(lower,$($arg),*)
            }
        }
    };
}
macro_rules! delegate {
    ($table:ident, $($field:ident => $name:ident),+ $(,)?) => {
        $(if $table.$field.is_some() { $table.$field=Some($name); })+
    };
}

vfs_method!(delete,xDelete,(name:*const c_char, dir:c_int)->c_int);
vfs_method!(access,xAccess,(name:*const c_char,flags:c_int,result:*mut c_int)->c_int);
vfs_method!(full_path,xFullPathname,(name:*const c_char,len:c_int,out:*mut c_char)->c_int);
vfs_method!(dl_open,xDlOpen,(name:*const c_char)->*mut c_void);
vfs_method!(dl_error,xDlError,(len:c_int,out:*mut c_char)->());
vfs_method!(dl_sym,xDlSym,(handle:*mut c_void,name:*const c_char)->Symbol);
vfs_method!(dl_close,xDlClose,(handle:*mut c_void)->());
vfs_method!(randomness,xRandomness,(len:c_int,out:*mut c_char)->c_int);
vfs_method!(sleep,xSleep,(us:c_int)->c_int);
vfs_method!(current_time,xCurrentTime,(days:*mut f64)->c_int);
vfs_method!(last_error,xGetLastError,(len:c_int,out:*mut c_char)->c_int);
vfs_method!(current_time64,xCurrentTimeInt64,(ms:*mut i64)->c_int);
vfs_method!(set_system_call,xSetSystemCall,(name:*const c_char,func:ffi::sqlite3_syscall_ptr)->c_int);
vfs_method!(get_system_call,xGetSystemCall,(name:*const c_char)->ffi::sqlite3_syscall_ptr);
vfs_method!(next_system_call,xNextSystemCall,(name:*const c_char)->*const c_char);

file_method!(read,xRead,(dst:*mut c_void,len:c_int,offset:i64)->c_int);
unsafe extern "C" fn write(file: *mut File, src: *const c_void, len: c_int, offset: i64) -> c_int {
    // The wrapper owns the real sqlite3_file and forwards the exact offset and bytes.
    unsafe {
        let lower = real(file);
        let callback = (*(*lower).pMethods).xWrite.expect("opened file write");
        let rc = callback(lower, src, len, offset);
        if rc == ffi::SQLITE_OK {
            COUNTERS[(*file.cast::<MeterFile>()).class]
                .write_bytes
                .fetch_add(len as u64, Relaxed);
        }
        rc
    }
}
file_method!(truncate,xTruncate,(size:i64)->c_int);
file_method!(size,xFileSize,(out:*mut i64)->c_int);
file_method!(lock,xLock,(level:c_int)->c_int);
file_method!(unlock,xUnlock,(level:c_int)->c_int);
file_method!(reserved,xCheckReservedLock,(out:*mut c_int)->c_int);
file_method!(control,xFileControl,(op:c_int,arg:*mut c_void)->c_int);
file_method!(sector,xSectorSize,()->c_int);
file_method!(device,xDeviceCharacteristics,()->c_int);
file_method!(shm_map,xShmMap,(page:c_int,size:c_int,extend:c_int,out:*mut *mut c_void)->c_int);
file_method!(shm_lock,xShmLock,(offset:c_int,len:c_int,flags:c_int)->c_int);
file_method!(shm_barrier,xShmBarrier,()->());
file_method!(shm_unmap,xShmUnmap,(delete:c_int)->c_int);
file_method!(fetch,xFetch,(offset:i64,len:c_int,out:*mut *mut c_void)->c_int);
file_method!(unfetch,xUnfetch,(offset:i64,address:*mut c_void)->c_int);

unsafe extern "C" fn sync(file: *mut File, flags: c_int) -> c_int {
    // SAFETY: real is an open SQLite file with the callback we wrapped in open.
    unsafe {
        let lower = real(file);
        let cb = (*(*lower).pMethods).xSync.expect("opened file sync");
        let began = Instant::now();
        let rc = cb(lower, flags);
        let ns = began.elapsed().as_nanos() as u64;
        let c = &COUNTERS[(*file.cast::<MeterFile>()).class];
        c.calls.fetch_add(1, Relaxed);
        c.nanos.fetch_add(ns, Relaxed);
        if rc != ffi::SQLITE_OK {
            c.failed.fetch_add(1, Relaxed);
        }
        match flags & 0xf {
            ffi::SQLITE_SYNC_FULL => {
                c.full.fetch_add(1, Relaxed);
            }
            ffi::SQLITE_SYNC_NORMAL => {
                c.normal.fetch_add(1, Relaxed);
            }
            _ => (),
        }
        if flags & ffi::SQLITE_SYNC_DATAONLY != 0 {
            c.data_only.fetch_add(1, Relaxed);
        }
        rc
    }
}
unsafe extern "C" fn close(file: *mut File) -> c_int {
    // SAFETY: only installed once after successful open. The enclosing MeterFile
    // is owned by SQLite; the original file allocation is owned by this shim.
    unsafe {
        let lower = real(file);
        let rc = ((*(*lower).pMethods).xClose.expect("opened file close"))(lower);
        ffi::sqlite3_free(lower.cast());
        (*file).pMethods = ptr::null();
        rc
    }
}

unsafe extern "C" fn open(
    vfs: *mut Vfs,
    name: *const c_char,
    file: *mut File,
    flags: c_int,
    out: *mut c_int,
) -> c_int {
    // SAFETY: SQLite allocated szOsFile bytes for our output, and the platform's
    // handle gets a separate zeroed, SQLite-aligned allocation of its own size.
    unsafe {
        (*file).pMethods = ptr::null();
        let lower = parent(vfs);
        let bytes = (*lower).szOsFile as usize;
        let handle = ffi::sqlite3_malloc64(bytes as u64).cast::<File>();
        if handle.is_null() {
            return ffi::SQLITE_NOMEM;
        }
        ptr::write_bytes(handle.cast::<u8>(), 0, bytes);
        let rc = ((*lower).xOpen.expect("validated VFS open"))(lower, name, handle, flags, out);
        let methods = (*handle).pMethods;
        if rc != ffi::SQLITE_OK || methods.is_null() || !(1..=3).contains(&(*methods).iVersion) {
            if !methods.is_null()
                && let Some(cleanup) = (*methods).xClose
            {
                cleanup(handle);
            }
            ffi::sqlite3_free(handle.cast());
            return if rc == ffi::SQLITE_OK {
                ffi::SQLITE_CANTOPEN
            } else {
                rc
            };
        }
        // Older C extensions may allocate only the advertised ABI prefix.
        let prefix = match (*methods).iVersion {
            1 => offset_of!(Methods, xShmMap),
            2 => offset_of!(Methods, xFetch),
            _ => size_of::<Methods>(),
        };
        let mut table = MaybeUninit::<Methods>::zeroed();
        ptr::copy_nonoverlapping(
            methods.cast::<u8>(),
            table.as_mut_ptr().cast::<u8>(),
            prefix,
        );
        let mut callbacks = table.assume_init();
        delegate!(callbacks, xClose=>close,xRead=>read,xWrite=>write,xTruncate=>truncate,
            xSync=>sync,xFileSize=>size,xLock=>lock,xUnlock=>unlock,xCheckReservedLock=>reserved,
            xFileControl=>control,xSectorSize=>sector,xDeviceCharacteristics=>device,
            xShmMap=>shm_map,xShmLock=>shm_lock,xShmBarrier=>shm_barrier,xShmUnmap=>shm_unmap,
            xFetch=>fetch,xUnfetch=>unfetch);
        let wrapper = file.cast::<MeterFile>();
        ptr::write(
            wrapper,
            MeterFile {
                public: File {
                    pMethods: ptr::null(),
                },
                real: handle,
                methods: callbacks,
                class: class(flags),
            },
        );
        (*file).pMethods = ptr::addr_of!((*wrapper).methods);
        rc
    }
}

/// Install once before the benchmark opens its catalog or any shard. Retain the
/// method table for the lifetime of this standalone benchmark process.
pub fn install() -> Result<()> {
    static REGISTER: OnceLock<std::result::Result<(), String>> = OnceLock::new();
    REGISTER
        .get_or_init(register)
        .as_ref()
        .map(|_| ())
        .map_err(|e| anyhow!("{e}"))
}

fn register() -> std::result::Result<(), String> {
    // SAFETY: sqlite3_vfs_find initializes SQLite if needed. The default VFS
    // and its lower callbacks are owned by the bundled SQLite for process life.
    unsafe {
        let lower = ffi::sqlite3_vfs_find(ptr::null());
        if lower.is_null()
            || !(1..=3).contains(&(*lower).iVersion)
            || (*lower).xOpen.is_none()
            || (*lower).szOsFile < size_of::<File>() as c_int
        {
            return Err("unsupported SQLite default VFS".into());
        }
        let prefix = match (*lower).iVersion {
            1 => offset_of!(Vfs, xCurrentTimeInt64),
            2 => offset_of!(Vfs, xSetSystemCall),
            _ => size_of::<Vfs>(),
        };
        let mut table = MaybeUninit::<Vfs>::zeroed();
        ptr::copy_nonoverlapping(lower.cast::<u8>(), table.as_mut_ptr().cast::<u8>(), prefix);
        let mut wrapper = Box::new(table.assume_init());
        wrapper.zName = c"relay-benchmark-xsync".as_ptr();
        wrapper.pAppData = lower.cast();
        wrapper.pNext = ptr::null_mut();
        wrapper.szOsFile = size_of::<MeterFile>() as c_int;
        wrapper.xOpen = Some(open);
        delegate!(wrapper,
            xDelete => delete, xAccess => access, xFullPathname => full_path,
            xDlOpen => dl_open, xDlError => dl_error, xDlSym => dl_sym, xDlClose => dl_close,
            xRandomness => randomness, xSleep => sleep, xCurrentTime => current_time,
            xGetLastError => last_error, xCurrentTimeInt64 => current_time64,
            xSetSystemCall => set_system_call, xGetSystemCall => get_system_call,
            xNextSystemCall => next_system_call
        );
        let rc = ffi::sqlite3_vfs_register(&mut *wrapper, 1);
        if rc != ffi::SQLITE_OK {
            return Err(format!("sqlite3_vfs_register returned {rc}"));
        }
        Box::leak(wrapper);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rusqlite::Connection;

    // Exercise a failing VFS callback without relying on a filesystem fault.
    fn verify_failed_sync() {
        unsafe extern "C" fn fail(_file: *mut File, flags: c_int) -> c_int {
            if flags == ffi::SQLITE_SYNC_NORMAL | ffi::SQLITE_SYNC_DATAONLY {
                ffi::SQLITE_IOERR_FSYNC
            } else {
                ffi::SQLITE_MISUSE
            }
        }
        // All pointer/callback fields are nullable in this C table. Only xSync
        // is read by sync; both the real file and its table stay live below.
        let table = Methods {
            iVersion: 1,
            xSync: Some(fail),
            ..unsafe { MaybeUninit::zeroed().assume_init() }
        };
        let mut real = File { pMethods: &table };
        let mut meter = MeterFile {
            public: File {
                pMethods: ptr::null(),
            },
            real: &mut real,
            methods: table,
            class: class(ffi::SQLITE_OPEN_TEMP_DB),
        };
        let before = Snapshot::now();
        let rc = unsafe {
            sync(
                &mut meter.public,
                ffi::SQLITE_SYNC_NORMAL | ffi::SQLITE_SYNC_DATAONLY,
            )
        };
        assert_eq!(rc, ffi::SQLITE_IOERR_FSYNC);
        let row = &Snapshot::now().since(&before)["deltas"][3];
        assert_eq!(row[0], 1);
        assert_eq!(row[2], 1);
        assert_eq!(row[4], 1);
        assert_eq!(row[5], 1);
    }

    #[test]
    fn sqlite_sync_observes_journal_wal_fullsync_checkpoint_and_snapshot_reads() -> Result<()> {
        install()?;
        install()?;
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("sqlite.db");
        let before = Snapshot::now();
        let db = Connection::open(&path)?;
        db.execute_batch(
            "PRAGMA synchronous=FULL;
            CREATE TABLE records(id INTEGER PRIMARY KEY, value TEXT);
            INSERT INTO records VALUES(1,'before');",
        )?;
        let rollback = Snapshot::now().since(&before);
        assert!(rollback["deltas"][2][0].as_u64().unwrap() > 0);
        let mode: String = db.query_row("PRAGMA journal_mode=WAL", [], |r| r.get(0))?;
        assert_eq!(mode, "wal");
        db.execute_batch(
            "PRAGMA wal_autocheckpoint=0; PRAGMA fullfsync=ON; PRAGMA checkpoint_fullfsync=ON;
            PRAGMA mmap_size=1048576;",
        )?;
        let reader = Connection::open(&path)?;
        reader.execute_batch("BEGIN")?;
        let read = || -> rusqlite::Result<String> {
            reader.query_row("SELECT value FROM records WHERE id=1", [], |r| r.get(0))
        };
        assert_eq!(read()?, "before");
        let begin = Snapshot::now();
        db.execute("UPDATE records SET value='after' WHERE id=1", [])?;
        assert_eq!(read()?, "before");
        reader.execute_batch("COMMIT")?;
        assert_eq!(read()?, "after");
        let commit = Snapshot::now().since(&begin);
        assert!(
            commit["deltas"][1][3].as_u64().unwrap() > 0,
            "WAL received SQLITE_SYNC_FULL"
        );
        let checkpoint = Snapshot::now();
        let busy: i64 = db.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |r| r.get(0))?;
        assert_eq!(busy, 0);
        let checked = Snapshot::now().since(&checkpoint);
        assert!(
            checked["deltas"][0][3].as_u64().unwrap() > 0,
            "database received SQLITE_SYNC_FULL"
        );
        let before_read = Snapshot::now();
        assert_eq!(read()?, "after");
        assert_eq!(Snapshot::now().since(&before_read)["total"][0], 0);
        assert_eq!(Snapshot::now().since(&begin)["total"][2], 0);
        drop(reader);
        drop(db);
        let reopened = Connection::open(path)?;
        assert_eq!(
            reopened.query_row::<String, _, _>("PRAGMA integrity_check", [], |r| r.get(0))?,
            "ok"
        );
        verify_failed_sync();
        Ok(())
    }
}
