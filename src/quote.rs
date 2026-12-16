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

#[derive(Debug, Clone, PartialEq)]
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

    if !regex!(r"^[A-Z0-9\.\-/]+$").is_match(ticker) {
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
        validate_ticker(&ticker)?;

        if price < 0.0 || price > STOCK_QUOTE_MAX_PRICE {
            return Err(StockQuoteError::InvalidFieldValue(format!(
                "Price '{price:.2}' is outside of range 0..={STOCK_QUOTE_MAX_PRICE}."
            )));
        }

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

#[cfg(test)]
mod tests {
    use crate::quote::{STOCK_QUOTE_MAX_PRICE, StockQuote, StockQuoteError, validate_ticker};
    use chrono::{DateTime, Utc};

    #[test]
    fn test_ticker_validation_valid_ticker() {
        assert!(matches!(validate_ticker("0-9Z"), Ok(())));
        assert!(matches!(validate_ticker("A0.9"), Ok(())));
        assert!(matches!(validate_ticker("AAA/A"), Ok(())));
    }

    #[test]
    fn test_ticker_validation_empty_ticker() {
        assert!(matches!(
            validate_ticker(""),
            Err(StockQuoteError::EmptyTicker)
        ));
    }

    #[test]
    fn test_ticker_validation_too_long() {
        assert!(matches!(
            validate_ticker("TOOLONG"),
            Err(StockQuoteError::InvalidFieldValue(..))
        ));
    }

    #[test]
    fn test_ticker_validation_bad_chars() {
        assert!(matches!(
            validate_ticker("a"),
            Err(StockQuoteError::InvalidFieldValue(..))
        ));

        assert!(matches!(
            validate_ticker("A A"),
            Err(StockQuoteError::InvalidFieldValue(..))
        ));
    }

    #[test]
    fn test_quote_serialize_parse_round_trip() {
        let quote = StockQuote::new(
            "AAPL".to_owned(),
            100.0,
            1000,
            DateTime::from_timestamp_millis(1797425629257).unwrap(),
        )
        .unwrap();

        let wired = quote.to_wire_line();
        assert_eq!(wired, "AAPL|100.00|1000|1797425629257");

        let quote2 = StockQuote::from_wire_line(&wired).unwrap();
        assert_eq!(quote, quote2);
    }

    #[test]
    fn test_quote_construct_bad_price() {
        let quote = StockQuote::new(
            "AAPL".to_owned(),
            -0.01,
            1000,
            DateTime::from_timestamp_millis(1797425629257).unwrap(),
        );
        assert!(matches!(quote, Err(StockQuoteError::InvalidFieldValue(..))));

        let quote = StockQuote::new(
            "AAPL".to_owned(),
            STOCK_QUOTE_MAX_PRICE + 0.01,
            1000,
            DateTime::from_timestamp_millis(1797425629257).unwrap(),
        );
        assert!(matches!(quote, Err(StockQuoteError::InvalidFieldValue(..))));
    }

    #[test]
    fn test_quote_parse_bad_fields_num() {
        let quote = StockQuote::from_wire_line("AAPL|100|00|1000|1797425629257");
        assert!(matches!(
            quote,
            Err(StockQuoteError::InvalidNumberOfFields(..))
        ));
    }

    #[test]
    fn test_quote_parse_bad_price_format() {
        let quote = StockQuote::from_wire_line("AAPL|100 00|1000|1797425629257");
        assert!(matches!(
            quote,
            Err(StockQuoteError::InvalidPriceFormat(..))
        ));
    }

    #[test]
    fn test_quote_parse_bad_volume_format() {
        let quote = StockQuote::from_wire_line("AAPL|100.00|10 00|1797425629257");
        assert!(matches!(
            quote,
            Err(StockQuoteError::InvalidVolumeFormat(..))
        ));
    }

    #[test]
    fn test_quote_parse_bad_timestamp() {
        let quote = StockQuote::from_wire_line("AAPL|100.00|1000|17974 25629257");
        assert!(matches!(
            quote,
            Err(StockQuoteError::InvalidTimestampFormat(..))
        ));

        let min = DateTime::<Utc>::MIN_UTC.timestamp_millis();
        let quote = StockQuote::from_wire_line(&format!("AAPL|100.00|1000|{}", min - 1));
        assert!(matches!(quote, Err(StockQuoteError::InvalidFieldValue(..))));

        let max = DateTime::<Utc>::MAX_UTC.timestamp_millis();
        let quote = StockQuote::from_wire_line(&format!("AAPL|100.00|1000|{}", max + 1));
        assert!(matches!(quote, Err(StockQuoteError::InvalidFieldValue(..))));
    }
}
