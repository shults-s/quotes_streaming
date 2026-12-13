use anyhow::Context;
use chrono::Utc;
use clap::Parser;
use itertools::Itertools;
use log::{error, info};
use quotes_streaming::protocol::*;
use quotes_streaming::quote::StockQuote;
use quotes_streaming::tickers::TickerCatalog;
use quotes_streaming::utils::reg_sigint_handler;
use rand::RngExt;
use std::collections::HashSet;
use std::fs::File;
use std::io::{BufRead, BufReader, Write};
use std::net::{IpAddr, SocketAddr, TcpListener, TcpStream, UdpSocket};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::thread::JoinHandle;
use std::time::Duration;

const INCOMING_POLLING_INT: Duration = Duration::from_millis(100);
const QUOTES_GEN_INT: Duration = Duration::from_millis(100);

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

    let reader = BufReader::new(
        File::open(&args.tickers_file)
            .with_context(|| "Failed to read tickers list file.".to_owned())?,
    );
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

    let quotes_gen_started: Arc<AtomicBool> = Arc::new(AtomicBool::new(false));
    let quotes_subs = Arc::new(Mutex::new(Vec::<mpsc::Sender<StockQuote>>::new()));
    for incoming in listener.incoming() {
        match incoming {
            Ok(stream) => {
                process_connection(
                    stream,
                    Arc::clone(&tickers),
                    Arc::clone(&quotes_gen_started),
                    Arc::clone(&quotes_subs),
                    Arc::clone(&is_running),
                );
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

fn process_connection(
    stream: TcpStream,
    tickers: Arc<TickerCatalog>,
    quotes_gen_started: Arc<AtomicBool>,
    quotes_subs: Arc<Mutex<Vec<mpsc::Sender<StockQuote>>>>,
    is_running: Arc<AtomicBool>,
) -> JoinHandle<()> {
    std::thread::spawn(move || {
        if let Err(e) =
            process_connection_impl(stream, tickers, quotes_gen_started, quotes_subs, is_running)
        {
            error!("Failed to process connection: {e}");
        }
    })
}

fn process_connection_impl(
    mut stream: TcpStream,
    tickers_cat: Arc<TickerCatalog>,
    quotes_gen_started: Arc<AtomicBool>,
    quotes_subs: Arc<Mutex<Vec<mpsc::Sender<StockQuote>>>>,
    is_running: Arc<AtomicBool>,
) -> anyhow::Result<()> {
    let client_addr = stream.peer_addr()?;
    let self_addr = stream.local_addr()?;
    info!("{client_addr}: Connection established.");

    stream.set_nonblocking(false)?;

    let mut streamer: Option<(mpsc::Sender<StockQuote>, JoinHandle<()>)> = None;
    let mut reader = BufReader::new(stream.try_clone()?);
    let mut req = String::new();
    loop {
        match reader.read_line(&mut req) {
            Ok(0) => {
                error!("{client_addr}: Connection reset.");
                break;
            }
            Ok(_) => {
                let cmd = parse_command_request(&req, &tickers_cat);
                let res = match cmd {
                    Ok(Command::Stream { udp_addr, tickers }) => {
                        info!(
                            "{client_addr}: Requested streaming tickers '{}' to {}.",
                            tickers.iter().join("', '"),
                            udp_addr
                        );
                        if !quotes_gen_started.load(Ordering::SeqCst) {
                            start_quotes_generator(
                                Arc::clone(&quotes_subs),
                                Arc::clone(&tickers_cat),
                                Arc::clone(&is_running),
                            );
                        }
                        if streamer.is_some() {
                            Err("Streaming is already in progress.".into())
                        } else {
                            match start_quotes_streamer(self_addr.ip(), udp_addr, tickers) {
                                Ok((tx, thr)) => {
                                    streamer = Some((tx, thr));
                                }
                                Err(e) => {
                                    return Err(e.into());
                                }
                            }
                            Ok(())
                        }
                    }
                    Ok(Command::Stop) => {
                        info!("{client_addr}: Requested streaming termination.");
                        if let Some((tx, thr)) = streamer.take() {
                            drop(tx);
                            thr.join().unwrap();
                            Ok(())
                        } else {
                            Err("Streaming was not yet requested.".to_owned())
                        }
                    }
                    Err(e) => Err(e.to_string()),
                };
                if let Err(msg) = &res {
                    error!("{client_addr}: {msg}");
                }
                let resp = build_command_response(&res);
                stream.write_all(resp.as_bytes())?;
                stream.flush()?;
            }
            Err(e) => {
                error!("{client_addr}: Failed to read request: {e}");
                break;
            }
        }
    }

    stream.shutdown(std::net::Shutdown::Both)?;
    info!("{client_addr}: Connection closed.");
    Ok(())
}

fn start_quotes_generator(
    subs: Arc<Mutex<Vec<mpsc::Sender<StockQuote>>>>,
    tickers_cat: Arc<TickerCatalog>,
    is_running: Arc<AtomicBool>,
) -> JoinHandle<()> {
    std::thread::spawn(move || {
        let mut rng = rand::rng();
        let mut dead_sub_idxs = Vec::new();
        while is_running.load(Ordering::SeqCst) {
            let ticker = tickers_cat.get_one();
            let price = rng.random::<f64>().abs();
            let (price, volume) = match ticker.as_str() {
                "AAPL" | "AMD" | "AMZN" | "GOOG" | "INTC" | "MSFT" | "NVDA" => {
                    (price * 10.0 + 100.0, rng.random_range(1000..7000))
                }
                _ => (price * 10.0 + 1.0, rng.random_range(100..1100)),
            };
            let quote = StockQuote::new(ticker, price, volume, Utc::now()).unwrap();
            let mut txs = subs.lock().unwrap();
            dead_sub_idxs.clear();
            for (idx, tx) in txs.iter().enumerate() {
                if tx.send(quote.clone()).is_err() {
                    dead_sub_idxs.push(idx);
                }
            }
            for sub_idx in &dead_sub_idxs {
                txs.swap_remove(*sub_idx);
            }
            std::thread::sleep(QUOTES_GEN_INT);
        }
    })
}

fn start_quotes_streamer(
    from_ip: IpAddr,
    client_addr: SocketAddr,
    tickers: HashSet<String>,
) -> anyhow::Result<(mpsc::Sender<StockQuote>, JoinHandle<()>)> {
    let ping_sock = UdpSocket::bind(SocketAddr::new(from_ip, AUTO_ASSIGNED_PORT))?;
    info!("Started streaming quotes to {client_addr}.");
    let (tx, rx) = mpsc::channel();
    Ok((
        tx,
        std::thread::spawn(move || {
            loop {
                match rx.recv() {
                    Ok(quote) => {
                        if !tickers.contains(&quote.ticker) {
                            continue;
                        }
                        let quote = quote.to_wire_line();
                        if let Err(e) = ping_sock.send_to(quote.as_bytes(), client_addr) {
                            error!("{client_addr}: Failed to send quote: {e}");
                        }
                    }
                    Err(_) => break,
                }
            }
        }),
    ))
}
