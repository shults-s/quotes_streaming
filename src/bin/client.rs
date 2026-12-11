use clap::Parser;
use log::{info, warn};
use quotes_streaming::protocol::SERVER_DEFAULT_ADDR;
use quotes_streaming::tickers::TickerCatalog;
use quotes_streaming::utils::reg_sigint_handler;
use std::fs::File;
use std::io::BufReader;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;

const CLIENT_DEFAULT_UDP_PORT: u16 = 777;
const CLIENT_MAX_INSTANCES: u32 = 255;

const DEFAULT_TICKERS_NUM: usize = 3;

#[derive(Debug, Parser)]
struct ClientArgs {
    #[arg(short, long, value_name = "ip:port", default_value = SERVER_DEFAULT_ADDR)]
    server_addr: SocketAddr,

    #[arg(short, long, value_name = "port", default_value = "0")]
    udp_port: u16,

    #[arg(short = 't', long, value_name = "list", default_value = "rand")]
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
    let mut args = ClientArgs::parse();

    simple_logger::init()?;

    if args.udp_port == 0 {
        let offset = (std::process::id() % CLIENT_MAX_INSTANCES) as u16;
        args.udp_port = CLIENT_DEFAULT_UDP_PORT + offset;
        warn!("No UDP port provided, trying to use {}.", args.udp_port);
    }

    let tickers = if args.tickers == "rand" {
        let reader = BufReader::new(File::open(args.tickers_file)?);
        let tickers = Arc::new(TickerCatalog::load(reader)?);
        let tickers = tickers.get_many(DEFAULT_TICKERS_NUM)?;
        warn!(
            "No tickers provided, randomly selected: {}.",
            tickers.join(", ")
        );
        tickers
    } else {
        args.tickers.split(',').map(|t| t.to_owned()).collect()
    };

    let is_running = reg_sigint_handler()?;

    Ok(())
}
