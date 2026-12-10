use clap::Parser;
use quotes_streaming::protocol::SERVER_DEFAULT_ADDR;
use quotes_streaming::utils::reg_sigint_handler;
use std::net::SocketAddr;
use std::path::PathBuf;

#[derive(Debug, Parser)]
struct ServerArgs {
    #[arg(short, long, value_name = "ip:port", default_value = SERVER_DEFAULT_ADDR)]
    addr: SocketAddr,

    #[arg(
        short,
        long,
        value_name = "path",
        default_value = "./assets/tickers.txt"
    )]
    tickers_file: PathBuf,
}

fn main() -> anyhow::Result<()> {
    let args = ServerArgs::parse();

    simple_logger::init()?;

    let is_running = reg_sigint_handler()?;

    Ok(())
}
