use clap::Parser;
use log::{error, info};
use quotes_streaming::protocol::{
    Command, SERVER_DEFAULT_ADDR_STR, build_command_response, parse_command_request,
};
use quotes_streaming::tickers::TickerCatalog;
use quotes_streaming::utils::reg_sigint_handler;
use std::fs::File;
use std::io::{BufRead, BufReader, Write};
use std::net::{SocketAddr, TcpListener, TcpStream};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

const INCOMING_POLLING_INT: Duration = Duration::from_millis(100);

#[derive(Debug, Parser)]
struct ServerArgs {
    #[arg(short, long, value_name = "ip:port", default_value = SERVER_DEFAULT_ADDR_STR)]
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

    let is_running = Arc::new(AtomicBool::new(true));
    reg_sigint_handler(Arc::clone(&is_running))?;

    let listener = TcpListener::bind(args.addr)?;
    listener.set_nonblocking(true)?;

    info!("Started listening commands on {}.", args.addr);

    for incoming in listener.incoming() {
        match incoming {
            Ok(stream) => {
                if let Err(e) = process_command(stream, Arc::clone(&tickers)) {
                    error!("Failed to process command: {e}")
                }
            }
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                if !is_running.load(Ordering::SeqCst) {
                    break;
                }
                std::thread::sleep(INCOMING_POLLING_INT);
            }
            Err(e) => {
                error!("Failed to establish connection: {e}")
            }
        }
    }

    info!("Shutdown.");

    Ok(())
}

fn process_command(mut stream: TcpStream, tickers: Arc<TickerCatalog>) -> anyhow::Result<()> {
    let client_addr = stream.peer_addr()?;
    info!("{client_addr}: Connection established.");

    let mut reader = BufReader::new(stream.try_clone()?);
    let mut req = String::new();
    reader.read_line(&mut req)?;

    let res = parse_command_request(&req, &tickers);
    match &res {
        Ok(Command::Stream { udp_addr, tickers }) => {
            info!(
                "{client_addr}: Requested streaming tickers '{}' --> {}.",
                tickers.join("', '"),
                udp_addr
            );
        }
        Ok(Command::Stop) => {
            info!("{client_addr}: Requested streaming termination.");
        }
        Err(e) => {
            error!("{client_addr}: Failed to process command. {e}");
        }
    }

    let resp = build_command_response(&res);
    stream.write_all(resp.as_bytes())?;
    stream.flush()?;

    Ok(())
}
