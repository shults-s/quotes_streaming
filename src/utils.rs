use crate::sync::CancToken;
use log::info;

pub fn reg_sigint_handler(app_canc_token: CancToken) -> Result<(), ctrlc::Error> {
    Ok(ctrlc::set_handler(move || {
        info!("Interruption requested via Ctrl+C.");
        app_canc_token.cancel();
    })?)
}
