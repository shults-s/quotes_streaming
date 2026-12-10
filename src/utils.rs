use log::info;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

pub fn reg_sigint_handler() -> Result<Arc<AtomicBool>, ctrlc::Error> {
    let is_running = Arc::new(AtomicBool::new(true));
    let flag = Arc::clone(&is_running);
    ctrlc::set_handler(move || {
        info!("Interruption requested via Ctrl+C.");
        flag.store(false, Ordering::SeqCst);
    })?;
    return Ok(is_running);
}
