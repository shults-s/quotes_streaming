use clap::Parser;
use quotes_streaming::utils::reg_sigint_handler;
use std::net::SocketAddr;
use std::path::PathBuf;

#[derive(Debug, Parser)]
struct ClientArgs {
    #[arg(short, long, value_name = "ip:port", default_value = "0.0.0.0:333")]
    server_addr: SocketAddr,

    #[arg(short, long, value_name = "port")]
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
    let args = ClientArgs::parse();

    simple_logger::init()?;

    let is_running = reg_sigint_handler()?;

    Ok(())
}
