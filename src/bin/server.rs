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
use rand::rngs::ThreadRng;
use std::collections::HashSet;
use std::fs::File;
use std::io::{BufRead, BufReader, Write};
use std::net::{IpAddr, SocketAddr, TcpListener, TcpStream, UdpSocket};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::TryRecvError;
use std::sync::{Arc, Mutex, mpsc};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

const QUOTES_GEN_INT: Duration = Duration::from_millis(100);
const POLLING_INT: Duration = Duration::from_millis(100);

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

struct StreamerDescr {
    canc_token: Arc<AtomicBool>,
    streamer_thr: JoinHandle<()>,
    health_checker_thr: JoinHandle<()>,
}

struct ClientDescr {
    is_finished: Arc<AtomicBool>,
    client_thr: JoinHandle<()>,
}

fn main() -> anyhow::Result<()> {
    let args = ServerArgs::parse();

    simple_logger::init()?;

    let tickers_cat = Arc::new(TickerCatalog::load(BufReader::new(
        File::open(&args.tickers_file)
            .with_context(|| "Failed to read tickers list file.".to_owned())?,
    ))?);

    info!(
        "Loaded {} tickers from '{}'.",
        tickers_cat.len(),
        &args.tickers_file.display()
    );

    let is_running = Arc::new(AtomicBool::new(true));
    reg_sigint_handler(Arc::clone(&is_running))?;

    let listener = TcpListener::bind(args.addr)?;
    listener.set_nonblocking(true)?;
    info!("Started listening commands on {}.", args.addr);

    let clients = Arc::new(Mutex::new(Vec::<ClientDescr>::new()));
    let clients_finalizer_thr =
        start_clients_finalizer(Arc::clone(&clients), Arc::clone(&is_running));

    let quotes_gen_started: Arc<AtomicBool> = Arc::new(AtomicBool::new(false));
    let quotes_subs = Arc::new(Mutex::new(Vec::<mpsc::Sender<StockQuote>>::new()));
    for incoming in listener.incoming() {
        match incoming {
            Ok(stream) => {
                let client = process_client(
                    stream,
                    Arc::clone(&tickers_cat),
                    Arc::clone(&quotes_gen_started),
                    Arc::clone(&quotes_subs),
                    Arc::clone(&is_running),
                );
                clients.lock().unwrap().push(client);
            }
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                if !is_running.load(Ordering::SeqCst) {
                    break;
                }
                std::thread::sleep(POLLING_INT);
            }
            Err(e) => {
                error!("Failed to establish connection: {e}")
            }
        }
    }

    clients_finalizer_thr.join().unwrap();
    while let Some(descr) = clients.lock().unwrap().pop() {
        descr.client_thr.join().unwrap();
    }

    info!("Shutdown.");

    Ok(())
}

fn start_clients_finalizer(
    clients: Arc<Mutex<Vec<ClientDescr>>>,
    is_running: Arc<AtomicBool>,
) -> JoinHandle<()> {
    std::thread::spawn(move || {
        let mut finished_idxs = Vec::new();
        while is_running.load(Ordering::SeqCst) {
            std::thread::sleep(POLLING_INT);
            finished_idxs.clear();
            let mut clients = clients.lock().unwrap();
            for (idx, descr) in clients.iter().enumerate() {
                if descr.is_finished.load(Ordering::SeqCst) {
                    finished_idxs.push(idx);
                }
            }
            for idx in &finished_idxs {
                let descr = clients.swap_remove(*idx);
                _ = descr.client_thr.join();
            }
        }
    })
}

fn process_client(
    cmd_stream: TcpStream,
    tickers_cat: Arc<TickerCatalog>,
    quotes_gen_started: Arc<AtomicBool>,
    quotes_subs: Arc<Mutex<Vec<mpsc::Sender<StockQuote>>>>,
    is_running: Arc<AtomicBool>,
) -> ClientDescr {
    let is_finished = Arc::new(AtomicBool::new(false));
    ClientDescr {
        is_finished: Arc::clone(&is_finished),
        client_thr: std::thread::spawn(move || {
            if let Err(e) = process_client_impl(
                cmd_stream,
                tickers_cat,
                quotes_gen_started,
                quotes_subs,
                is_running,
            ) {
                error!("Failed to process connection: {e}");
            }
            is_finished.store(true, Ordering::SeqCst);
        }),
    }
}

fn process_client_impl(
    mut cmd_stream: TcpStream,
    tickers_cat: Arc<TickerCatalog>,
    quotes_gen_started: Arc<AtomicBool>,
    quotes_subs: Arc<Mutex<Vec<mpsc::Sender<StockQuote>>>>,
    is_running: Arc<AtomicBool>,
) -> anyhow::Result<()> {
    let client_addr = cmd_stream.peer_addr()?;
    let self_addr = cmd_stream.local_addr()?;
    info!("{client_addr}: Connection established.");

    cmd_stream.set_nonblocking(true)?;
    let mut req_reader = BufReader::new(cmd_stream.try_clone()?);
    let mut req = String::new();
    let mut quotes_streamer: Option<StreamerDescr> = None;
    loop {
        match req_reader.read_line(&mut req) {
            Ok(0) => {
                info!("{client_addr}: Connection closed.");
                break;
            }
            Ok(_) => {
                let resp = process_cmd(
                    self_addr,
                    client_addr,
                    &req,
                    &tickers_cat,
                    &quotes_gen_started,
                    &quotes_subs,
                    &mut quotes_streamer,
                    &is_running,
                )?;
                cmd_stream.write_all(resp.as_bytes())?;
                cmd_stream.flush()?;
            }
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                if let Some(descr) = &quotes_streamer {
                    if descr.canc_token.load(Ordering::SeqCst) {
                        break;
                    }
                    if !is_running.load(Ordering::SeqCst) {
                        descr.canc_token.store(true, Ordering::SeqCst);
                    }
                }
                std::thread::sleep(POLLING_INT);
            }
            Err(e) => {
                error!("{client_addr}: Failed to read request: {e}");
                break;
            }
        }
    }

    if let Some(descr) = quotes_streamer {
        stop_quotes_streamer(descr);
    }

    cmd_stream.shutdown(std::net::Shutdown::Both)?;
    info!("{client_addr}: Connection shutdown.");
    Ok(())
}

fn process_cmd(
    self_addr: SocketAddr,
    client_addr: SocketAddr,
    req: &String,
    tickers_cat: &Arc<TickerCatalog>,
    quotes_gen_started: &Arc<AtomicBool>,
    quotes_subs: &Arc<Mutex<Vec<mpsc::Sender<StockQuote>>>>,
    quotes_streamer: &mut Option<StreamerDescr>,
    is_running: &Arc<AtomicBool>,
) -> anyhow::Result<String> {
    let cmd = parse_command_request(&req, &tickers_cat);
    let res = match cmd {
        Ok(Command::Stream {
            quotes_addr,
            tickers,
        }) => {
            info!(
                "{client_addr}: Requested streaming tickers {} to {}.",
                tickers.iter().join(", "),
                quotes_addr
            );
            if !quotes_gen_started.load(Ordering::SeqCst) {
                start_quotes_generator(
                    Arc::clone(&quotes_subs),
                    Arc::clone(&tickers_cat),
                    Arc::clone(&is_running),
                );
                quotes_gen_started.store(true, Ordering::SeqCst);
            }
            if quotes_streamer.is_some() {
                Err("Streaming is already in progress.".into())
            } else {
                match start_quotes_streamer(self_addr.ip(), client_addr, quotes_addr, tickers) {
                    Ok((tx, descr)) => {
                        quotes_subs.lock().unwrap().push(tx);
                        *quotes_streamer = Some(descr);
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
            if let Some(descr) = quotes_streamer.take() {
                stop_quotes_streamer(descr);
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
    Ok(build_command_response(&res))
}

fn start_quotes_generator(
    subs: Arc<Mutex<Vec<mpsc::Sender<StockQuote>>>>,
    tickers_cat: Arc<TickerCatalog>,
    is_running: Arc<AtomicBool>,
) -> JoinHandle<()> {
    std::thread::spawn(move || {
        info!("Started generating quotes.");
        let mut dead_sub_idxs = Vec::new();
        let mut rng = rand::rng();
        while is_running.load(Ordering::SeqCst) {
            let quote = gen_quote(tickers_cat.get_one(), &mut rng);
            send_quote(&quote, &subs, &mut dead_sub_idxs);
            std::thread::sleep(QUOTES_GEN_INT);
        }
        info!("Stopped generating quotes.");
    })
}

fn send_quote(
    quote: &StockQuote,
    subs: &Arc<Mutex<Vec<mpsc::Sender<StockQuote>>>>,
    dead_sub_idxs: &mut Vec<usize>,
) {
    dead_sub_idxs.clear();

    let mut subs = subs.lock().unwrap();
    for (idx, tx) in subs.iter().enumerate() {
        if tx.send(quote.clone()).is_err() {
            dead_sub_idxs.push(idx);
        }
    }

    for sub_idx in dead_sub_idxs {
        subs.swap_remove(*sub_idx);
    }
}

fn gen_quote(ticker: String, rng: &mut ThreadRng) -> StockQuote {
    let price = rng.random::<f64>().abs();
    let (price, volume) = match ticker.as_str() {
        "AAPL" | "AMD" | "AMZN" | "GOOG" | "INTC" | "MSFT" | "NVDA" => {
            (price * 10.0 + 100.0, rng.random_range(1000..7000))
        }
        _ => (price * 10.0 + 1.0, rng.random_range(100..1100)),
    };
    StockQuote::new(ticker, price, volume, Utc::now()).unwrap()
}

fn start_quotes_streamer(
    from_ip: IpAddr,
    client_addr: SocketAddr,
    quotes_addr: SocketAddr,
    tickers: HashSet<String>,
) -> anyhow::Result<(mpsc::Sender<StockQuote>, StreamerDescr)> {
    let quotes_sock = UdpSocket::bind(SocketAddr::new(from_ip, AUTO_ASSIGN_PORT))?;
    let health_check_sock = quotes_sock.try_clone()?;
    health_check_sock.set_nonblocking(true)?;

    info!("{client_addr}: Started streaming quotes to {quotes_addr}.");

    let (tx, rx) = mpsc::channel();
    let canc_token = Arc::new(AtomicBool::new(false));
    let streamer_thr = run_streamer(
        rx,
        quotes_sock,
        client_addr,
        quotes_addr,
        tickers,
        Arc::clone(&canc_token),
    );
    let health_checker_thr = run_health_checker(
        health_check_sock,
        client_addr,
        quotes_addr,
        Arc::clone(&canc_token),
    );
    Ok((
        tx,
        StreamerDescr {
            canc_token,
            streamer_thr,
            health_checker_thr,
        },
    ))
}

fn stop_quotes_streamer(descr: StreamerDescr) {
    descr.canc_token.store(true, Ordering::SeqCst);
    descr.streamer_thr.join().unwrap();
    descr.health_checker_thr.join().unwrap();
}

fn run_health_checker(
    health_check_sock: UdpSocket,
    client_addr: SocketAddr,
    quotes_addr: SocketAddr,
    canc_token: Arc<AtomicBool>,
) -> JoinHandle<()> {
    std::thread::spawn(move || {
        let timer = Instant::now();
        let mut last_ping = timer.elapsed();
        let mut ping_buf = [0u8; PING_REQ.len()];
        while !canc_token.load(Ordering::SeqCst) {
            let from_start = timer.elapsed();
            match health_check_sock.recv_from(&mut ping_buf) {
                Ok((size, ping_addr)) => {
                    if ping_addr == quotes_addr && ping_buf[..size].eq(PING_REQ) {
                        last_ping = from_start;
                    }
                }
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                    if from_start - last_ping > PING_TIMEOUT {
                        error!("{client_addr}: Health check timed out.");
                        canc_token.store(true, Ordering::SeqCst);
                    }
                    std::thread::sleep(POLLING_INT);
                }
                Err(e) => error!("{client_addr}: Failed to receive ping: {e}"),
            }
        }
    })
}

fn run_streamer(
    rx: mpsc::Receiver<StockQuote>,
    quotes_sock: UdpSocket,
    client_addr: SocketAddr,
    quotes_addr: SocketAddr,
    tickers: HashSet<String>,
    canc_token: Arc<AtomicBool>,
) -> JoinHandle<()> {
    std::thread::spawn(move || {
        loop {
            match rx.try_recv() {
                Ok(quote) => {
                    if !tickers.contains(&quote.ticker) {
                        continue;
                    }
                    let quote = quote.to_wire_line();
                    if let Err(e) = quotes_sock.send_to(quote.as_bytes(), quotes_addr) {
                        error!("{client_addr}: Failed to send quote: {e}");
                    }
                }
                Err(TryRecvError::Empty) => {
                    if canc_token.load(Ordering::SeqCst) {
                        break;
                    }
                    std::thread::sleep(QUOTES_GEN_INT);
                }
                Err(TryRecvError::Disconnected) => break,
            }
        }
        info!("{client_addr}: Stopped streaming quotes to {quotes_addr}.");
    })
}
