use std::collections::HashSet;
use std::io::BufRead;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum TickerCatalogError {
    #[error("No tickers found.")]
    EmptyStorage,

    #[error("Failed to read tickers.")]
    ReadError(#[from] std::io::Error),
}

pub struct TickerCatalog {
    tickers: HashSet<String>,
}

impl TickerCatalog {
    pub fn load(reader: impl BufRead) -> Result<Self, TickerCatalogError> {
        let tickers = Self::load_impl(reader)?;
        if tickers.is_empty() {
            return Err(TickerCatalogError::EmptyStorage);
        }
        Ok(Self { tickers })
    }

    fn load_impl(reader: impl BufRead) -> std::io::Result<HashSet<String>> {
        reader
            .lines()
            .filter_map(|line_res| match line_res {
                Ok(ticker) => {
                    let ticker = ticker.trim();
                    if ticker.is_empty() {
                        None
                    } else {
                        Some(Ok(ticker.into()))
                    }
                }
                Err(e) => Some(Err(e)),
            })
            .collect()
    }

    pub fn has_ticker(&self, ticker: &str) -> bool {
        self.tickers.contains(ticker)
    }

    pub fn get_missing(&self, tickers: &[String]) -> Option<Vec<String>> {
        let missing = tickers
            .iter()
            .filter_map(|t| (!self.tickers.contains(t)).then_some(t.clone()))
            .collect::<Vec<_>>();
        (!missing.is_empty()).then_some(missing)
    }
}
