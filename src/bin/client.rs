use anyhow::Context;
use clap::Parser;
use itertools::Itertools;
use log::{error, info, warn};
use quotes_streaming::protocol::{
    AUTO_ASSIGNED_PORT_STR, CLIENT_DEFAULT_IP, Command, PING_INT, SERVER_LOCAL_ADDR_STR,
    build_command_request, build_ping_request, parse_command_response, parse_quote_message,
};
use quotes_streaming::quote::STOCK_QUOTE_WIRED_STR_MAX_LEN;
use quotes_streaming::tickers::TickerCatalog;
use quotes_streaming::utils::reg_sigint_handler;
use std::fs::File;
use std::io::{BufRead, BufReader, Write};
use std::net::{SocketAddr, TcpStream, UdpSocket};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

const QUOTES_POLLING_INT: Duration = Duration::from_millis(100);
const PING_POLLING_INT: Duration = Duration::from_millis(100);
const FAILED_CONSEC_PINGS_MAX_NUM: usize = 3;

const DEFAULT_TICKERS_NUM: usize = 3;

#[derive(Debug, Parser)]
struct ClientArgs {
    #[arg(short, long, value_name = "ip:port", default_value = SERVER_LOCAL_ADDR_STR)]
    srv_addr: SocketAddr,

    #[arg(short, long, value_name = "port", default_value = AUTO_ASSIGNED_PORT_STR)]
    udp_port: u16,

    #[arg(short = 't', long, value_name = "list", default_value = "")]
    tickers: String,

    #[arg(
        short = 'f',
        long,
        value_name = "path",
        default_value = "./assets/tickers.txt"
    )]
    tickers_file: PathBuf,
}

fn main() -> anyhow::Result<()> {
    let args = ClientArgs::parse();

    simple_logger::init()?;

    let tickers = if args.tickers.is_empty() {
        let tickers_file = File::open(args.tickers_file)
            .with_context(|| "Failed to read tickers list file.".to_owned())?;
        let reader = BufReader::new(tickers_file);
        let tickers = Arc::new(TickerCatalog::load(reader)?);
        let tickers = tickers.get_many(DEFAULT_TICKERS_NUM)?;
        warn!(
            "No tickers provided, randomly selected: {}.",
            tickers.iter().join(", ")
        );
        tickers
    } else {
        args.tickers.split(',').map(|t| t.to_owned()).collect()
    };

    let is_running = Arc::new(AtomicBool::new(true));
    reg_sigint_handler(Arc::clone(&is_running))?;

    let quotes_sock = UdpSocket::bind(SocketAddr::new(CLIENT_DEFAULT_IP, args.udp_port))
        .with_context(|| "Failed to start listening quotes.".to_owned())?;
    quotes_sock.set_nonblocking(true)?;
    let udp_addr = quotes_sock.local_addr()?;
    info!("Started listening quotes on {udp_addr}.");

    let mut cmd_stream = TcpStream::connect(args.srv_addr).with_context(|| {
        format!(
            "Failed to establish connection with server {}.",
            args.srv_addr
        )
    })?;
    let mut resp_reader = BufReader::new(cmd_stream.try_clone()?);
    info!("Connection established with server {}.", args.srv_addr);

    info!("Requesting quotes streaming.");
    let cmd = Command::Stream {
        udp_addr: SocketAddr::new(cmd_stream.local_addr()?.ip(), udp_addr.port()),
        tickers,
    };
    cmd_stream.write_all(build_command_request(&cmd).as_bytes())?;
    cmd_stream.flush()?;

    let mut resp_buf = String::new();
    match resp_reader.read_line(&mut resp_buf) {
        Ok(0) => {
            is_running.store(false, Ordering::SeqCst);
            error!("Server closed connection.");
        }
        Ok(_) => match parse_command_response(&resp_buf) {
            Ok(msg) => info!("Server response: {msg}."),
            Err(msg) => {
                is_running.store(false, Ordering::SeqCst);
                return Err(anyhow::Error::msg(format!("Server response: {msg}")));
            }
        },
        Err(e) => return Err(e.into()),
    }

    let mut ping_thr: Option<JoinHandle<()>> = None;

    let mut quote_buf = [0u8; STOCK_QUOTE_WIRED_STR_MAX_LEN + 1];
    while is_running.load(Ordering::SeqCst) {
        match quotes_sock.recv_from(&mut quote_buf) {
            Ok((size, ping_addr)) => match std::str::from_utf8(&quote_buf[..size]) {
                Ok(msg) => {
                    if ping_thr.is_none() {
                        match start_pinging(ping_addr, Arc::clone(&is_running)) {
                            Ok(thr) => ping_thr = Some(thr),
                            Err(e) => {
                                is_running.store(false, Ordering::SeqCst);
                                error!("Failed to start pinging: {e}.");
                                break;
                            }
                        }
                    }
                    match parse_quote_message(msg) {
                        Ok(quote) => {
                            info!("Received quote. {quote}")
                        }
                        Err(e) => error!("Failed to parse quote: {e}"),
                    }
                }
                Err(e) => error!("Failed to construct quote string: {e}"),
            },
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                std::thread::sleep(QUOTES_POLLING_INT);
            }
            Err(e) => error!("Failed to receive quote: {e}"),
        }
    }

    if let Some(thr) = ping_thr {
        thr.join().unwrap();
    }

    info!("Requesting streaming termination.");
    cmd_stream.write_all(build_command_request(&Command::Stop).as_bytes())?;
    cmd_stream.flush()?;

    info!("Shutdown.");
    Ok(())
}

fn start_pinging(
    ping_addr: SocketAddr,
    is_running: Arc<AtomicBool>,
) -> anyhow::Result<JoinHandle<()>> {
    info!("Starting pinging {ping_addr}.");
    let ping_sock = UdpSocket::bind(ping_addr)?;
    let req = build_ping_request();
    Ok(std::thread::spawn(move || {
        let timer = Instant::now();
        let mut last_ping = timer.elapsed();
        let mut consec_failed_pings_num = 0;
        while is_running.load(Ordering::SeqCst) {
            let from_start = timer.elapsed();
            if from_start - last_ping >= PING_INT {
                match ping_sock.send(req.as_bytes()) {
                    Ok(_) => consec_failed_pings_num = 0,
                    Err(e) => {
                        consec_failed_pings_num += 1;
                        if consec_failed_pings_num == FAILED_CONSEC_PINGS_MAX_NUM {
                            is_running.store(false, Ordering::SeqCst);
                            error!("Failed {consec_failed_pings_num} consecutive pings: {e}");
                            break;
                        }
                    }
                }
                last_ping = from_start;
            }
            std::thread::sleep(PING_POLLING_INT);
        }
    }))
}
