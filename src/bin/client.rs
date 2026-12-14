use anyhow::Context;
use clap::Parser;
use itertools::Itertools;
use log::{error, info, warn};
use quotes_streaming::protocol::*;
use quotes_streaming::quote::STOCK_QUOTE_WIRED_STR_MAX_LEN;
use quotes_streaming::tickers::TickerCatalog;
use quotes_streaming::utils::reg_sigint_handler;
use std::fs::File;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{SocketAddr, TcpStream, UdpSocket};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

const POLLING_INT: Duration = Duration::from_millis(100);
const FAILED_CONSEC_PINGS_MAX_NUM: usize = 3;

const DEFAULT_TICKERS_NUM: usize = 3;

#[derive(Debug, Parser)]
struct ClientArgs {
    #[arg(short, long, value_name = "ip:port", default_value = SERVER_LOCAL_ADDR_STR)]
    srv_addr: SocketAddr,

    #[arg(short, long, value_name = "port", default_value = AUTO_ASSIGNED_PORT_STR)]
    quotes_port: u16,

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
        let reader = BufReader::new(
            File::open(args.tickers_file)
                .with_context(|| "Failed to read tickers list file.".to_owned())?,
        );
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

    let quotes_sock = UdpSocket::bind(SocketAddr::new(CLIENT_DEFAULT_IP, args.quotes_port))
        .with_context(|| "Failed to start listening quotes.".to_owned())?;
    quotes_sock.set_nonblocking(true)?;
    let quotes_addr = quotes_sock.local_addr()?;
    info!("Started listening quotes on {quotes_addr}.");

    let mut cmd_stream = TcpStream::connect(args.srv_addr).with_context(|| {
        format!(
            "Failed to establish connection with server {}.",
            args.srv_addr
        )
    })?;
    let mut resp_reader = BufReader::new(cmd_stream.try_clone()?);
    let self_ip = cmd_stream.local_addr()?.ip();
    info!("Connection established with server {}.", args.srv_addr);

    let cmd = Command::Stream {
        quotes_addr: SocketAddr::new(self_ip, quotes_addr.port()),
        tickers,
    };
    send_command(&mut cmd_stream, &cmd)?;
    info!("Requested quotes streaming.");

    let mut resp_buf = String::new();
    match resp_reader.read_line(&mut resp_buf) {
        Ok(0) => {
            is_running.store(false, Ordering::SeqCst);
            info!("Server closed connection.");
        }
        Ok(_) => match parse_command_response(&resp_buf) {
            Ok(msg) => info!("Server response: {msg}"),
            Err(msg) => {
                is_running.store(false, Ordering::SeqCst);
                return Err(anyhow::Error::msg(format!("Server response: {msg}")));
            }
        },
        Err(e) => return Err(e.into()),
    }

    cmd_stream.set_nonblocking(true)?;
    let health_checker_thr = start_health_checker(resp_reader, Arc::clone(&is_running));
    let mut pinger_thr: Option<JoinHandle<anyhow::Result<()>>> = None;

    let mut quote_buf = [0u8; STOCK_QUOTE_WIRED_STR_MAX_LEN + 1];
    while is_running.load(Ordering::SeqCst) {
        match quotes_sock.recv_from(&mut quote_buf) {
            Ok((size, ping_addr)) => match std::str::from_utf8(&quote_buf[..size]) {
                Ok(msg) => {
                    if pinger_thr.is_none() {
                        match start_pinger(
                            quotes_sock.try_clone()?,
                            ping_addr,
                            Arc::clone(&is_running),
                        ) {
                            Ok(thr) => pinger_thr = Some(thr),
                            Err(e) => {
                                is_running.store(false, Ordering::SeqCst);
                                error!("Failed to start pinging: {e}.");
                                break;
                            }
                        }
                    }
                    match parse_quote_message(msg) {
                        Ok(quote) => info!("Received quote. {quote}"),
                        Err(e) => error!("Failed to parse quote: {e}"),
                    }
                }
                Err(e) => error!("Failed to construct quote string: {e}"),
            },
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                std::thread::sleep(POLLING_INT);
            }
            Err(e) => error!("Failed to receive quote: {e}"),
        }
    }

    if let Some(thr) = pinger_thr
        && let Err(e) = thr.join().unwrap()
    {
        return Err(e);
    }

    if let Err(e) = health_checker_thr.join().unwrap() {
        return Err(e);
    }

    cmd_stream.shutdown(std::net::Shutdown::Both)?;
    info!("Shutdown.");
    Ok(())
}

fn send_command(stream: &mut TcpStream, cmd: &Command) -> std::io::Result<()> {
    stream.write_all(build_command_request(cmd).as_bytes())?;
    stream.flush()
}

fn start_health_checker(
    mut resp_reader: BufReader<TcpStream>,
    is_running: Arc<AtomicBool>,
) -> JoinHandle<anyhow::Result<()>> {
    std::thread::spawn(move || {
        loop {
            match resp_reader.read(&mut [0u8; 1]) {
                Ok(0) => {
                    info!("Server closed connection.");
                    is_running.store(false, Ordering::SeqCst);
                    break;
                }
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    if !is_running.load(Ordering::SeqCst) {
                        break;
                    }
                    std::thread::sleep(POLLING_INT);
                }
                Err(e) => {
                    is_running.store(false, Ordering::SeqCst);
                    return Err(anyhow::Error::msg(format!("Connection reset: {e}")));
                }
                _ => {}
            };
        }
        Ok(())
    })
}

fn start_pinger(
    ping_sock: UdpSocket,
    ping_addr: SocketAddr,
    is_running: Arc<AtomicBool>,
) -> anyhow::Result<JoinHandle<anyhow::Result<()>>> {
    info!("Started pinging {ping_addr}.");
    Ok(std::thread::spawn(move || {
        let timer = Instant::now();
        let mut last_ping = timer.elapsed();
        let mut consec_failed_pings_num = 0;
        while is_running.load(Ordering::SeqCst) {
            let from_start = timer.elapsed();
            if from_start - last_ping >= PING_INT {
                match ping_sock.send_to(PING_REQ, ping_addr) {
                    Ok(_) => consec_failed_pings_num = 0,
                    Err(e) => {
                        consec_failed_pings_num += 1;
                        if consec_failed_pings_num == FAILED_CONSEC_PINGS_MAX_NUM {
                            is_running.store(false, Ordering::SeqCst);
                            return Err(e).with_context(|| {
                                format!("Failed {consec_failed_pings_num} consecutive pings.")
                            });
                        }
                    }
                }
                last_ping = from_start;
            }
            std::thread::sleep(POLLING_INT);
        }
        info!("Stopped pinging {ping_addr}.");
        Ok(())
    }))
}
