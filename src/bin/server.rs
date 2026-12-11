use clap::Parser;
use log::{error, info};
use quotes_streaming::protocol::SERVER_DEFAULT_ADDR;
use quotes_streaming::tickers::TickerCatalog;
use quotes_streaming::utils::reg_sigint_handler;
use std::fs::File;
use std::io::BufReader;
use std::net::{SocketAddr, TcpListener};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

const INCOMING_POLLING_INT: Duration = Duration::from_millis(100);

#[derive(Debug, Parser)]
struct ServerArgs {
    #[arg(short, long, value_name = "ip:port", default_value = SERVER_DEFAULT_ADDR)]
    addr: SocketAddr,

    #[arg(
        short = 'f',
        long,
        value_name = "path",
        default_value = "./assets/tickers.txt"
    )]
    tickers_file: PathBuf,
}

fn main() -> anyhow::Result<()> {
    let args = ServerArgs::parse();

    simple_logger::init()?;

    let reader = BufReader::new(File::open(&args.tickers_file)?);
    let tickers = Arc::new(TickerCatalog::load(reader)?);

    info!(
        "Loaded {} tickers from '{}'.",
        tickers.len(),
        &args.tickers_file.display()
    );

    let is_running = reg_sigint_handler()?;

    let listener = TcpListener::bind(args.addr)?;
    listener.set_nonblocking(true)?;

    info!("Started listening: {}", args.addr);

    for res in listener.incoming() {
        match res {
            Ok(stream) => match stream.peer_addr() {
                Ok(peer) => {
                    info!("Connection established: {peer}");
                }
                Err(e) => {
                    error!("Unable to retrieve peer address: {e}")
                }
            },
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                if !is_running.load(Ordering::SeqCst) {
                    info!("Shutdown.");
                    break;
                }
                std::thread::sleep(INCOMING_POLLING_INT);
            }
            Err(e) => {
                error!("Connection failed: {e}")
            }
        }
    }

    Ok(())
}
