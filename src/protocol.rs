use crate::quote::{StockQuote, StockQuoteError};
use crate::tickers::TickerCatalog;
use const_format::formatcp;
use itertools::Itertools;
use std::collections::HashSet;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::str::FromStr;
use std::time::Duration;
use thiserror::Error;

pub const SERVER_DEFAULT_PORT: u16 = 333;
pub const SERVER_DEFAULT_ADDR_STR: &str = formatcp!("0.0.0.0:{SERVER_DEFAULT_PORT}");
pub const SERVER_LOCAL_ADDR_STR: &str = formatcp!("127.0.0.1:{SERVER_DEFAULT_PORT}");

pub const CLIENT_DEFAULT_IP: IpAddr = IpAddr::V4(Ipv4Addr::UNSPECIFIED);

pub const AUTO_ASSIGNED_PORT: u16 = 0;
pub const AUTO_ASSIGNED_PORT_STR: &str = formatcp!("{}", AUTO_ASSIGNED_PORT);

pub const PING_TIMEOUT: Duration = Duration::from_secs(5);
pub const PING_INT: Duration = Duration::from_secs(2);

const STREAM_CMD: &str = "STREAM";
const STOP_CMD: &str = "STOP";

const PING_MSG: &str = "PING";
const OK_MSG: &str = "OK";
const ERR_MSG_PREFIX: &str = "ERR:";

#[derive(Debug, Error)]
pub enum CommandParsingError {
    #[error("Invalid command '{0}'.")]
    InvalidCommand(String),

    #[error("Empty command.")]
    EmptyCommand,

    #[error("Invalid UDP address.")]
    InvalidAddr,

    #[error("Empty tickers list.")]
    EmptyTickers,

    #[error("Unknown tickers: '{}'.", err_join_tickers(.0))]
    UnknownTickers(Vec<String>),
}

fn err_join_tickers(tickers: &[String]) -> String {
    tickers.join("', '")
}

#[derive(Debug, PartialEq)]
pub enum Command {
    Stream {
        udp_addr: SocketAddr,
        tickers: HashSet<String>,
    },
    Stop,
}

pub fn build_quote_message(quote: &StockQuote) -> String {
    format!("{}\n", quote.to_wire_line())
}

pub fn parse_quote_message(msg: &str) -> Result<StockQuote, StockQuoteError> {
    StockQuote::from_wire_line(msg)
}

pub fn build_ping_request() -> String {
    format!("{PING_MSG}\n")
}

pub fn check_ping_request(req: &str) -> bool {
    req == PING_MSG
}

pub fn build_command_request(cmd: &Command) -> String {
    match cmd {
        Command::Stream { udp_addr, tickers } => {
            format!("{STREAM_CMD} {udp_addr} {}\n", tickers.iter().join(","))
        }
        Command::Stop => format!("{STOP_CMD}\n"),
    }
}

pub fn parse_command_request(
    req: &str,
    cat: &TickerCatalog,
) -> Result<Command, CommandParsingError> {
    let mut parts = req.split_whitespace();
    match parts.next() {
        Some(STREAM_CMD) => {
            let Some(udp_addr) = parts
                .next()
                .and_then(|addr| SocketAddr::from_str(addr).ok())
            else {
                return Err(CommandParsingError::InvalidAddr);
            };

            let Some(tickers) = parts.next().and_then(|tickers| {
                let tickers = tickers
                    .split(',')
                    .map(str::to_string)
                    .collect::<HashSet<String>>();
                (!tickers.is_empty()).then_some(tickers)
            }) else {
                return Err(CommandParsingError::EmptyTickers);
            };

            if let Some(missing) = cat.find_missing(&tickers) {
                return Err(CommandParsingError::UnknownTickers(missing));
            }

            Ok(Command::Stream { udp_addr, tickers })
        }
        Some(STOP_CMD) => Ok(Command::Stop),
        Some(cmd) => Err(CommandParsingError::InvalidCommand(cmd.into())),
        None => Err(CommandParsingError::EmptyCommand),
    }
}

pub fn build_command_response(res: &Result<Command, CommandParsingError>) -> String {
    match res {
        Ok(_) => format!("{OK_MSG}\n"),
        Err(e) => format!("{ERR_MSG_PREFIX} {e}\n"),
    }
}

pub fn parse_command_response(resp: &str) -> Result<String, String> {
    let resp = resp.trim();
    if resp.starts_with(OK_MSG) {
        Ok(resp.into())
    } else if resp.starts_with(ERR_MSG_PREFIX) {
        Err(resp.trim_start_matches(ERR_MSG_PREFIX).trim().into())
    } else {
        Err(format!("Unknown response '{resp}'."))
    }
}
