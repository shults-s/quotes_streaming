use chrono::{DateTime, Utc};
use regex::regex;
use std::fmt::Display;
use std::num::{ParseFloatError, ParseIntError};
use thiserror::Error;

// ticker: 5 bytes, price: 10 bytes (1'000'000.00), volume: 10 bytes, timestamp_ms: 20 bytes.
pub const STOCK_QUOTE_WIRED_STR_MAX_LEN: usize = 45;

const STOCK_QUOTE_MAX_PRICE: f64 = 1_000_000.00; // Historical: Berkshire Hathaway ~$809'350.
const STOCK_QUOTE_TICKER_MAX_LEN: usize = 5;
const STOCK_QUOTE_FIELDS_NUM: usize = 4;

#[derive(Debug, Error)]
pub enum StockQuoteError {
    #[error("Invalid number of quote fields. Expected {STOCK_QUOTE_FIELDS_NUM}, given {0}.")]
    InvalidNumberOfFields(usize),

    #[error("Empty quote ticker.")]
    EmptyTicker,

    #[error("Invalid quote field value. {0}")]
    InvalidFieldValue(String),

    #[error("Invalid quote price '{0}'.")]
    InvalidPriceFormat(String, #[source] ParseFloatError),

    #[error("Invalid quote volume '{0}'.")]
    InvalidVolumeFormat(String, #[source] ParseIntError),

    #[error("Invalid quote timestamp '{0}'.")]
    InvalidTimestampFormat(String, #[source] ParseIntError),
}

#[derive(Debug, Clone)]
pub struct StockQuote {
    pub ticker: String,
    pub price: f64,
    pub volume: u32,
    pub time: DateTime<Utc>,
}

impl Display for StockQuote {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "[{}] {}: price={:.2}, vol={}",
            self.time.format("%Y-%m-%d %H:%M:%S.%3f"),
            self.ticker,
            self.price,
            self.volume
        )
    }
}

pub fn validate_ticker(ticker: &str) -> Result<(), StockQuoteError> {
    if ticker.is_empty() {
        return Err(StockQuoteError::EmptyTicker);
    }

    if ticker.len() > STOCK_QUOTE_TICKER_MAX_LEN {
        return Err(StockQuoteError::InvalidFieldValue(format!(
            "Ticker length '{}' is outside of range 1..={STOCK_QUOTE_TICKER_MAX_LEN}.",
            ticker.len()
        )));
    }

    if !regex!(r"^[A-Z0-9\.\-/]+$").is_match(&ticker) {
        return Err(StockQuoteError::InvalidFieldValue(format!(
            "Ticker '{}' contains characters out of permitted A-Z, 0-9, ., -, /.",
            ticker
        )));
    }

    Ok(())
}

impl StockQuote {
    pub fn new(
        ticker: String,
        price: f64,
        volume: u32,
        time: DateTime<Utc>,
    ) -> Result<Self, StockQuoteError> {
        if price < 0.0 || price > STOCK_QUOTE_MAX_PRICE {
            return Err(StockQuoteError::InvalidFieldValue(format!(
                "Price '{price:.2}' is outside of range 0..={STOCK_QUOTE_MAX_PRICE}."
            )));
        }

        validate_ticker(&ticker)?;

        Ok(Self {
            ticker,
            price,
            volume,
            time,
        })
    }

    pub fn to_wire_line(&self) -> String {
        format!(
            "{}|{:.2}|{}|{}",
            self.ticker,
            self.price,
            self.volume,
            self.time.timestamp_millis()
        )
    }

    pub fn from_wire_line(line: &str) -> Result<Self, StockQuoteError> {
        let fields = line.split('|').collect::<Vec<_>>();
        if fields.len() != STOCK_QUOTE_FIELDS_NUM {
            return Err(StockQuoteError::InvalidNumberOfFields(fields.len()));
        }

        let ticker = fields[0].trim().to_owned();

        let price = fields[1]
            .parse::<f64>()
            .map_err(|e| StockQuoteError::InvalidPriceFormat(fields[1].into(), e))?;

        let volume = fields[2]
            .parse::<u32>()
            .map_err(|e| StockQuoteError::InvalidVolumeFormat(fields[2].into(), e))?;

        let timestamp_ms = fields[3]
            .parse::<i64>()
            .map_err(|e| StockQuoteError::InvalidTimestampFormat(fields[3].into(), e))?;

        let Some(time) = DateTime::from_timestamp_millis(timestamp_ms) else {
            let min = DateTime::<Utc>::MIN_UTC.timestamp_millis();
            let max = DateTime::<Utc>::MAX_UTC.timestamp_millis();
            return Err(StockQuoteError::InvalidFieldValue(format!(
                "Timestamp '{timestamp_ms}' is outside of range {min}..={max}."
            )));
        };

        Self::new(ticker, price, volume, time)
    }
}
