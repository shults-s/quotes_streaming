use log::info;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

pub fn reg_sigint_handler(is_running: Arc<AtomicBool>) -> Result<(), ctrlc::Error> {
    Ok(ctrlc::set_handler(move || {
        info!("Interruption requested via Ctrl+C.");
        is_running.store(false, Ordering::SeqCst);
    })?)
}
