use clap::Parser;
use log::warn;
use quotes_streaming::protocol::SERVER_DEFAULT_ADDR;
use quotes_streaming::utils::reg_sigint_handler;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::process;

const CLIENT_DEFAULT_UDP_PORT: u16 = 777;
const CLIENT_MAX_INSTANCES: u32 = 255;

#[derive(Debug, Parser)]
struct ClientArgs {
    #[arg(short, long, value_name = "ip:port", default_value = SERVER_DEFAULT_ADDR)]
    server_addr: SocketAddr,

    #[arg(short, long, value_name = "port", default_value = "0")]
    udp_port: u16,

    #[arg(
        short,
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
        let offset = (process::id() % CLIENT_MAX_INSTANCES) as u16;
        args.udp_port = CLIENT_DEFAULT_UDP_PORT + offset;
        warn!("No port provided, trying to use {}.", args.udp_port);
    }

    let is_running = reg_sigint_handler()?;

    Ok(())
}
