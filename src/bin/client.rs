use anyhow::Context;
use clap::Parser;
use itertools::Itertools;
use log::{error, info, warn};
use quotes_streaming::protocol::*;
use quotes_streaming::quote::STOCK_QUOTE_WIRED_STR_MAX_LEN;
use quotes_streaming::sync::{AutoResetEvent, CancToken};
use quotes_streaming::tickers::TickerCat;
use quotes_streaming::utils::reg_sigint_handler;
use std::fs::File;
use std::io::{BufRead, BufReader, Write};
use std::net::{SocketAddr, TcpStream, UdpSocket};
use std::path::PathBuf;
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
        let tickers_cat = TickerCat::load(BufReader::new(
            File::open(args.tickers_file)
                .with_context(|| "Failed to read tickers list file.".to_owned())?,
        ))?;
        let tickers = tickers_cat.get_many(DEFAULT_TICKERS_NUM);
        warn!(
            "No tickers provided, randomly selected: {}.",
            tickers.iter().sorted().join(", ")
        );
        tickers
    } else {
        args.tickers.split(',').map(|t| t.to_owned()).collect()
    };

    let app_canc_token = CancToken::new();
    reg_sigint_handler(CancToken::clone(&app_canc_token))?;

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
    cmd_stream.set_nonblocking(true)?;
    let resp_reader = BufReader::new(cmd_stream.try_clone()?);
    let self_ip = cmd_stream.local_addr()?.ip();
    info!("Connection established with server {}.", args.srv_addr);

    let cmd = Command::Stream {
        quotes_addr: SocketAddr::new(self_ip, quotes_addr.port()),
        tickers,
    };
    send_command(&mut cmd_stream, &cmd)?;
    info!("Requested quotes streaming.");

    let (resp_event, resp_reader_thr) =
        run_resp_reader(resp_reader, CancToken::clone(&app_canc_token));
    proc_resp(AutoResetEvent::clone(&resp_event))?;

    let mut pinger_thr: Option<JoinHandle<anyhow::Result<()>>> = None;

    let mut quote_buf = [0u8; STOCK_QUOTE_WIRED_STR_MAX_LEN + 1];
    while !app_canc_token.is_canc_requested() {
        match quotes_sock.recv_from(&mut quote_buf) {
            Ok((size, ping_addr)) => match std::str::from_utf8(&quote_buf[..size]) {
                Ok(msg) => {
                    if pinger_thr.is_none() {
                        match run_pinger(
                            quotes_sock.try_clone()?,
                            ping_addr,
                            CancToken::clone(&app_canc_token),
                        ) {
                            Ok(thr) => pinger_thr = Some(thr),
                            Err(e) => {
                                app_canc_token.cancel();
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

    // FOR_REVIEWER:
    // Throughout this text, I intentionally call .unwrap() on threads and mutexes.
    // If a thread panics,
    // I would prefer for the entire application to crash (in this particular task).
    // Could you please clarify the reasonable limits for this approach — specifically,
    // when should one begin implementing proper error handling for mutexes,
    // and in what cases can it be omitted?
    if let Some(thr) = pinger_thr
        && let Err(e) = thr.join().unwrap()
    {
        return Err(e);
    }

    resp_reader_thr.join().unwrap(); // FOR_REVIEWER: or _ = resp_reader_thr.join()?
    if let Err(msg) = resp_event.get() {
        return Err(anyhow::Error::msg(msg));
    }

    cmd_stream.shutdown(std::net::Shutdown::Both)?;
    info!("Shutdown.");
    Ok(())
}

fn proc_resp(resp_event: AutoResetEvent<Result<String, String>>) -> anyhow::Result<()> {
    match resp_event.wait() {
        Ok(msg) => {
            info!("Server response: {msg}");
            Ok(())
        }
        Err(msg) => Err(anyhow::Error::msg(msg)),
    }
}

fn send_command(stream: &mut TcpStream, cmd: &Command) -> std::io::Result<()> {
    stream.write_all(build_command_request(cmd).as_bytes())?;
    stream.flush()
}

fn run_resp_reader(
    mut resp_reader: BufReader<TcpStream>,
    app_canc_token: CancToken,
) -> (AutoResetEvent<Result<String, String>>, JoinHandle<()>) {
    let empty_resp = "".to_owned();
    let resp_event = AutoResetEvent::new(Ok(empty_resp));
    (
        AutoResetEvent::clone(&resp_event),
        std::thread::spawn(move || {
            let mut resp_buf = String::new();
            loop {
                match resp_reader.read_line(&mut resp_buf) {
                    Ok(0) => {
                        app_canc_token.cancel();
                        resp_event.set(Err("Server closed connection.".to_owned()));
                        break;
                    }
                    Ok(size) => {
                        resp_event.set(parse_command_response(&resp_buf[..size]));
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                        if app_canc_token.is_canc_requested() {
                            break;
                        }
                        std::thread::sleep(POLLING_INT);
                    }
                    Err(e) => {
                        app_canc_token.cancel();
                        resp_event.set(Err(format!("Connection reset: {e}")));
                        break;
                    }
                }
            }
        }),
    )
}

fn run_pinger(
    ping_sock: UdpSocket,
    ping_addr: SocketAddr,
    app_canc_token: CancToken,
) -> anyhow::Result<JoinHandle<anyhow::Result<()>>> {
    info!("Started pinging {ping_addr}.");
    Ok(std::thread::spawn(move || {
        let timer = Instant::now();
        let mut last_ping_time = timer.elapsed();
        let mut consec_failed_pings_num = 0;
        while !app_canc_token.is_canc_requested() {
            let time_from_start = timer.elapsed();
            if time_from_start - last_ping_time >= PING_INT {
                match ping_sock.send_to(PING_REQ, ping_addr) {
                    Ok(_) => consec_failed_pings_num = 0,
                    Err(e) => {
                        consec_failed_pings_num += 1;
                        if consec_failed_pings_num == FAILED_CONSEC_PINGS_MAX_NUM {
                            app_canc_token.cancel();
                            return Err(e).with_context(|| {
                                format!("Failed {consec_failed_pings_num} consecutive pings.")
                            });
                        }
                    }
                }
                last_ping_time = time_from_start;
            }
            std::thread::sleep(POLLING_INT);
        }
        info!("Stopped pinging {ping_addr}.");
        Ok(())
    }))
}
