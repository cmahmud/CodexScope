use std::time::{Duration, SystemTime};
use thiserror::Error;

#[allow(dead_code)]
#[derive(Debug, Clone, Error)]
pub enum StatusError {
    #[error("process inspection is unsupported")]
    Unsupported,
    #[error("process inspection failed")]
    Failed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProcessIdentity {
    pub pid: u32,
    pub started_at: SystemTime,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProcessInfo {
    pub identity: ProcessIdentity,
    pub executable_basename: String,
    pub parent_pid: Option<u32>,
    pub parent_started_at: Option<SystemTime>,
}

pub trait ProcessInspector {
    fn inspect(&self, pid: u32) -> Result<Option<ProcessIdentity>, StatusError>;

    fn enumerate(&self) -> Result<Vec<ProcessInfo>, StatusError>;
}

#[derive(Debug, Default, Clone, Copy)]
pub struct PlatformProcessInspector;

#[cfg(windows)]
impl ProcessInspector for PlatformProcessInspector {
    fn inspect(&self, pid: u32) -> Result<Option<ProcessIdentity>, StatusError> {
        use windows_sys::Win32::Foundation::CloseHandle;
        use windows_sys::Win32::System::Threading::{
            GetProcessTimes, OpenProcess, PROCESS_QUERY_LIMITED_INFORMATION,
        };
        let handle = unsafe { OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, 0, pid) };
        if handle.is_null() {
            return Ok(None);
        }
        let mut creation = std::mem::MaybeUninit::zeroed();
        let mut exit = std::mem::MaybeUninit::zeroed();
        let mut kernel = std::mem::MaybeUninit::zeroed();
        let mut user = std::mem::MaybeUninit::zeroed();
        let result = unsafe {
            GetProcessTimes(
                handle,
                creation.as_mut_ptr(),
                exit.as_mut_ptr(),
                kernel.as_mut_ptr(),
                user.as_mut_ptr(),
            )
        };
        unsafe { CloseHandle(handle) };
        if result == 0 {
            return Err(StatusError::Failed);
        }
        let file_time = unsafe { creation.assume_init() };
        let ticks =
            (u64::from(file_time.dwHighDateTime) << 32) | u64::from(file_time.dwLowDateTime);
        const UNIX_EPOCH_FILETIME_TICKS: u64 = 116_444_736_000_000_000;
        let started_at = ticks
            .checked_sub(UNIX_EPOCH_FILETIME_TICKS)
            .map(|value| SystemTime::UNIX_EPOCH + Duration::from_nanos(value.saturating_mul(100)))
            .ok_or(StatusError::Failed)?;
        Ok(Some(ProcessIdentity { pid, started_at }))
    }

    fn enumerate(&self) -> Result<Vec<ProcessInfo>, StatusError> {
        use std::ffi::OsString;
        use std::os::windows::ffi::OsStringExt;
        use windows_sys::Win32::Foundation::CloseHandle;
        use windows_sys::Win32::System::Diagnostics::ToolHelp::{
            CreateToolhelp32Snapshot, PROCESSENTRY32W, Process32FirstW, Process32NextW,
            TH32CS_SNAPPROCESS,
        };
        let snapshot = unsafe { CreateToolhelp32Snapshot(TH32CS_SNAPPROCESS, 0) };
        if snapshot == windows_sys::Win32::Foundation::INVALID_HANDLE_VALUE {
            return Err(StatusError::Failed);
        }
        let mut entry: PROCESSENTRY32W = unsafe { std::mem::zeroed() };
        entry.dwSize = std::mem::size_of::<PROCESSENTRY32W>() as u32;
        let mut result = Vec::new();
        let mut first = true;
        loop {
            let ok = unsafe {
                if first {
                    first = false;
                    Process32FirstW(snapshot, &mut entry)
                } else {
                    Process32NextW(snapshot, &mut entry)
                }
            };
            if ok == 0 {
                break;
            }
            let end = entry
                .szExeFile
                .iter()
                .position(|value| *value == 0)
                .unwrap_or(entry.szExeFile.len());
            let executable_basename = OsString::from_wide(&entry.szExeFile[..end])
                .to_string_lossy()
                .into_owned();
            if let Ok(Some(identity)) = self.inspect(entry.th32ProcessID) {
                let parent_pid =
                    (entry.th32ParentProcessID != 0).then_some(entry.th32ParentProcessID);
                let parent_started_at = parent_pid
                    .and_then(|pid| self.inspect(pid).ok().flatten())
                    .map(|identity| identity.started_at);
                result.push(ProcessInfo {
                    identity,
                    executable_basename,
                    parent_pid,
                    parent_started_at,
                });
            }
        }
        unsafe { CloseHandle(snapshot) };
        Ok(result)
    }
}

#[cfg(not(windows))]
impl ProcessInspector for PlatformProcessInspector {
    fn inspect(&self, _pid: u32) -> Result<Option<ProcessIdentity>, StatusError> {
        Err(StatusError::Unsupported)
    }

    fn enumerate(&self) -> Result<Vec<ProcessInfo>, StatusError> {
        Err(StatusError::Unsupported)
    }
}

#[cfg(windows)]
pub fn current_process_started_at(pid: u32) -> Option<SystemTime> {
    PlatformProcessInspector
        .inspect(pid)
        .ok()
        .flatten()
        .map(|p| p.started_at)
}

#[cfg(not(windows))]
pub fn current_process_started_at(_pid: u32) -> Option<SystemTime> {
    Some(SystemTime::now())
}

#[cfg(test)]
pub struct FakeProcessInspector {
    pub identity: Result<Option<ProcessIdentity>, StatusError>,
    pub processes: Result<Vec<ProcessInfo>, StatusError>,
}

#[cfg(test)]
impl ProcessInspector for FakeProcessInspector {
    fn inspect(&self, _pid: u32) -> Result<Option<ProcessIdentity>, StatusError> {
        self.identity.clone()
    }

    fn enumerate(&self) -> Result<Vec<ProcessInfo>, StatusError> {
        self.processes.clone()
    }
}
