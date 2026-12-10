use std::num::{ParseFloatError, ParseIntError};
use thiserror::Error;

const STOCK_QUOTE_FIELDS_NUM: usize = 4;

#[derive(Debug, Error)]
pub enum StockQuoteError {
    #[error("Invalid number of quote fields. Expected {STOCK_QUOTE_FIELDS_NUM}, given {0}.")]
    InvalidNumberOfFields(usize),

    #[error("Empty quote ticker.")]
    EmptyTicker,

    #[error("Invalid quote price '{0}'.")]
    InvalidPrice(String, #[source] ParseFloatError),

    #[error("Invalid quote volume '{0}'.")]
    InvalidVolume(String, #[source] ParseIntError),

    #[error("Invalid quote timestamp '{0}'.")]
    InvalidTimestamp(String, #[source] ParseIntError),
}

#[derive(Debug, Clone)]
pub struct StockQuote {
    pub ticker: String,
    pub price: f64,
    pub volume: u32,
    pub timestamp_ms: u64,
}

impl StockQuote {
    pub fn to_wire_line(&self) -> String {
        format!(
            "{}|{}|{}|{}",
            self.ticker, self.price, self.volume, self.timestamp_ms
        )
    }

    pub fn from_wire_line(line: &str) -> Result<Self, StockQuoteError> {
        let fields = line.split('|').collect::<Vec<_>>();
        if fields.len() != STOCK_QUOTE_FIELDS_NUM {
            return Err(StockQuoteError::InvalidNumberOfFields(fields.len()));
        }

        let ticker = fields[0].trim().to_string();
        if ticker.is_empty() {
            return Err(StockQuoteError::EmptyTicker);
        }

        let price = fields[1]
            .parse::<f64>()
            .map_err(|e| StockQuoteError::InvalidPrice(fields[1].into(), e))?;

        let volume = fields[2]
            .parse::<u32>()
            .map_err(|e| StockQuoteError::InvalidVolume(fields[2].into(), e))?;

        let timestamp_ms = fields[3]
            .parse::<u64>()
            .map_err(|e| StockQuoteError::InvalidTimestamp(fields[3].into(), e))?;

        Ok(Self {
            ticker,
            price,
            volume,
            timestamp_ms,
        })
    }
}
