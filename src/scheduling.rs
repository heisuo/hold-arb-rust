//! Lower only the calling Linux thread. Do not use realtime FIFO on a shared VPS.
pub fn background() {
    #[cfg(target_os = "linux")]
    unsafe {
        libc::setpriority(libc::PRIO_PROCESS, 0, 10);
    }
}
