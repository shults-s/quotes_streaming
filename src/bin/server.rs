use chrono::Utc;
use clap::Parser;
use itertools::Itertools;
use log::{error, info};
use quotes_streaming::protocol::{
    AUTO_ASSIGNED_PORT, Command, SERVER_DEFAULT_ADDR_STR, build_command_response,
    parse_command_request,
};
use quotes_streaming::quote::StockQuote;
use quotes_streaming::tickers::TickerCatalog;
use quotes_streaming::utils::reg_sigint_handler;
use rand::RngExt;
use std::collections::hash_map::Entry;
use std::collections::{HashMap, HashSet, VecDeque};
use std::fs::File;
use std::io::{BufRead, BufReader, Write};
use std::net::{IpAddr, SocketAddr, TcpListener, TcpStream, UdpSocket};
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, mpsc};
use std::thread::JoinHandle;
use std::time::Duration;

// const FINALIZER_POLLING_INT: Duration = Duration::from_millis(100);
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

struct ClientDescr {
    pub addr: SocketAddr,
    pub thr: JoinHandle<()>,
    pub tx: mpsc::Sender<Command>,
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

    info!("Start listening commands on {}.", args.addr);
    let listener = TcpListener::bind(args.addr)?;
    listener.set_nonblocking(true)?;

    // let finalization_queue = Arc::new(Mutex::new(VecDeque::<JoinHandle<()>>::new()));
    // let finalizer_thr =
    //     start_finalizer_thr(Arc::clone(&finalization_queue), Arc::clone(&is_running));

    let mut client_descrs = HashMap::<SocketAddr, ClientDescr>::new();
    let mut quote_gen_thr: Option<JoinHandle<()>> = None;
    let quote_subs = Arc::new(Mutex::new(Vec::<mpsc::Sender<StockQuote>>::new()));

    for incoming in listener.incoming() {
        match incoming {
            Ok(stream) => {
                if let Err(e) = process_connection(
                    stream,
                    &tickers,
                    &mut client_descrs,
                    &mut quote_gen_thr,
                    &quote_subs,
                    &is_running,
                ) {
                    error!("Failed to process connection: {e}")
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

    if let Some(thr) = quote_gen_thr {
        thr.join().unwrap();
    }

    // info!("Processed clients: {}.", finalizer_thr.join().unwrap());
    info!("Shutdown.");

    Ok(())
}

// fn start_finalizer_thr(
//     thr_queue: Arc<Mutex<VecDeque<JoinHandle<()>>>>,
//     is_running: Arc<AtomicBool>,
// ) -> JoinHandle<usize> {
//     std::thread::spawn(move || {
//         let mut clients_num = 0;
//         while is_running.load(Ordering::SeqCst) {
//             let mut queue = thr_queue.lock().unwrap();
//             while let Some(thr) = queue.pop_front() {
//                 thr.join().unwrap();
//                 clients_num += 1;
//             }
//             std::thread::sleep(FINALIZER_POLLING_INT);
//         }
//         clients_num
//     })
// }

fn process_connection(
    mut stream: TcpStream,
    tickers: &Arc<TickerCatalog>,
    client_descrs: &mut HashMap<SocketAddr, ClientDescr>,
    quote_gen_thr: &mut Option<JoinHandle<()>>,
    quote_subs: &Arc<Mutex<Vec<mpsc::Sender<StockQuote>>>>,
    is_running: &Arc<AtomicBool>,
) -> anyhow::Result<()> {
    let client_addr = stream.peer_addr()?;
    let self_addr = stream.local_addr()?;
    info!("{client_addr}: Connection established.");

    let mut reader = BufReader::new(stream.try_clone()?);
    let mut req = String::new();
    reader.read_line(&mut req)?;

    let cmd = parse_command_request(&req, &tickers);
    // let resp = build_command_response(&cmd);
    match cmd {
        Ok(cmd) => {
            if quote_gen_thr.is_none() && matches!(cmd, Command::Stream { .. }) {
                *quote_gen_thr = Some(start_quote_generator(
                    Arc::clone(quote_subs),
                    Arc::clone(tickers),
                    Arc::clone(is_running),
                ));
            }
            let res = match client_descrs.entry(client_addr) {
                Entry::Occupied(o) => o.get().tx.send(cmd),
                Entry::Vacant(v) => {
                    let client = v.insert(start_client_handler(client_addr));
                    client.tx.send(cmd)
                }
            };
            if res.is_err() {
                client_descrs.remove(&client_addr);
                info!("{client_addr}: Stop.");
            }
        }
        Err(e) => {
            error!("{client_addr}: Failed to process command: {e}");
        }
    }

    // stream.write_all(resp.as_bytes())?;
    // stream.flush()?;

    Ok(())
}

fn start_client_handler(client_addr: SocketAddr) -> ClientDescr {
    let (tx, rx) = mpsc::channel();
    let thr = std::thread::spawn(move || {
        loop {
            match &rx.recv() {
                Ok(cmd) => match cmd {
                    Command::Stream { udp_addr, tickers } => {
                        info!(
                            "{client_addr}: Requested streaming tickers '{}' to {}.",
                            tickers.iter().join("', '"),
                            udp_addr
                        );
                        // start_streaming_quotes(self_addr.ip(), udp_addr, tickers);
                    }
                    Command::Stop => {
                        info!("{client_addr}: Requested streaming termination.");
                        break;
                    }
                },
                Err(_) => break,
            }
        }
        drop(rx);
    });
    ClientDescr {
        addr: client_addr,
        thr,
        tx,
    }
}

fn start_quote_generator(
    subs: Arc<Mutex<Vec<mpsc::Sender<StockQuote>>>>,
    tickers: Arc<TickerCatalog>,
    is_running: Arc<AtomicBool>,
) -> JoinHandle<()> {
    std::thread::spawn(move || {
        let mut rng = rand::rng();
        let mut dead_sub_idxs = Vec::new();
        while is_running.load(Ordering::SeqCst) {
            let ticker = tickers.get_one();
            let price = rng.random::<f64>().abs();
            let (price, volume) = match ticker.as_str() {
                "AAPL" | "AMD" | "AMZN" | "GOOG" | "INTC" | "MSFT" | "NVDA" => {
                    (price * 10.0 + 100.0, rng.random_range(1000..7000))
                }
                _ => (price * 10.0 + 1.0, rng.random_range(100..1100)),
            };
            match StockQuote::new(ticker, price, volume, Utc::now()) {
                Ok(quote) => match subs.lock() {
                    Ok(mut txs) => {
                        dead_sub_idxs.clear();
                        for (idx, tx) in txs.iter().enumerate() {
                            if tx.send(quote.clone()).is_err() {
                                dead_sub_idxs.push(idx);
                            }
                        }
                        for sub_idx in &dead_sub_idxs {
                            txs.swap_remove(*sub_idx);
                        }
                    }
                    Err(e) => {
                        error!("Failed to lock subscribers: {e}");
                    }
                },
                Err(e) => {
                    error!("Generated bad quote: {e}");
                    break;
                }
            }
            std::thread::sleep(QUOTES_GEN_INT);
        }
    })
}

fn start_quote_streamer(
    from_ip: IpAddr,
    client_addr: SocketAddr,
    tickers: HashSet<String>,
) -> anyhow::Result<JoinHandle<()>> {
    info!("Start streaming quotes to {client_addr}.");
    let ping_sock = UdpSocket::bind(SocketAddr::new(from_ip, AUTO_ASSIGNED_PORT))?;
    let (tx, rx) = mpsc::channel();
    Ok(std::thread::spawn(move || {}))
}
