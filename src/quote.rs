use std::error::Error;
use std::fmt::Display;
use std::num::{ParseFloatError, ParseIntError};

const STOCK_QUOTE_FIELDS_NUM: usize = 4;

#[derive(Debug)]
pub enum StockQuoteError {
    InvalidNumberOfFields(usize),
    InvalidPrice(ParseFloatError),
    InvalidVolume(ParseIntError),
    InvalidTimestamp(ParseIntError),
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

        let price = fields[1]
            .parse::<f64>()
            .map_err(StockQuoteError::InvalidPrice)?;

        let volume = fields[2]
            .parse::<u32>()
            .map_err(StockQuoteError::InvalidVolume)?;

        let timestamp_ms = fields[3]
            .parse::<u64>()
            .map_err(StockQuoteError::InvalidTimestamp)?;

        Ok(Self {
            ticker,
            price,
            volume,
            timestamp_ms,
        })
    }
}

impl Display for StockQuoteError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InvalidNumberOfFields(n) => write!(
                f,
                "Invalid number of fields. Expected {}, given {}.",
                STOCK_QUOTE_FIELDS_NUM, n
            ),
            Self::InvalidPrice(_) => write!(f, "Invalid price."),
            Self::InvalidVolume(_) => write!(f, "Invalid volume."),
            Self::InvalidTimestamp(_) => write!(f, "Invalid timestamp."),
        }
    }
}

impl Error for StockQuoteError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::InvalidNumberOfFields(_) => None,
            Self::InvalidPrice(e) => Some(e),
            Self::InvalidVolume(e) | Self::InvalidTimestamp(e) => Some(e),
        }
    }
}
