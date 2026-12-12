use anyhow::Context;
use clap::Parser;
use log::{error, info, warn};
use quotes_streaming::protocol::{
    CLIENT_DEFAULT_IP, Command, SERVER_LOCAL_ADDR_STR, build_command_request,
    parse_command_response,
};
use quotes_streaming::tickers::TickerCatalog;
use quotes_streaming::utils::reg_sigint_handler;
use std::fs::File;
use std::io::ErrorKind::UnexpectedEof;
use std::io::{BufRead, BufReader, Write};
use std::net::{SocketAddr, TcpStream, UdpSocket};
use std::path::PathBuf;
use std::sync::Arc;

const DEFAULT_TICKERS_NUM: usize = 3;

#[derive(Debug, Parser)]
struct ClientArgs {
    #[arg(short, long, value_name = "ip:port", default_value = SERVER_LOCAL_ADDR_STR)]
    server_addr: SocketAddr,

    #[arg(short, long, value_name = "port", default_value = "0")]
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

    let quotes_socket = UdpSocket::bind(SocketAddr::new(CLIENT_DEFAULT_IP, args.udp_port))?;
    let udp_addr = quotes_socket.local_addr()?;
    info!("Started listening quotes on {udp_addr}.");

    let mut cmd_stream = TcpStream::connect(args.server_addr)
        .with_context(|| format!("Failed to connect to server {}.", args.server_addr))?;
    let mut cmd_reader = BufReader::new(cmd_stream.try_clone()?);
    info!("{}: Connection established.", args.server_addr);

    let cmd = Command::Stream {
        udp_addr: SocketAddr::new(cmd_stream.local_addr()?.ip(), udp_addr.port()),
        tickers,
    };
    cmd_stream.write_all(build_command_request(&cmd).as_bytes())?;
    info!("Requested streaming tickers: {}.", args.server_addr);

    let mut resp = String::new();
    match cmd_reader.read_line(&mut resp) {
        Ok(0) => {
            return Err(std::io::Error::new(UnexpectedEof, "Server closed connection.").into());
        }
        Ok(_) => match parse_command_response(&resp) {
            Ok(msg) => info!("Server response: {msg}."),
            Err(msg) => error!("Server response: {msg}"),
        },
        Err(e) => return Err(e.into()),
    }

    Ok(())
}
