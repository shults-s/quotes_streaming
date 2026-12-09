use std::collections::HashSet;
use std::io::BufRead;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum TickerStorageError {
    #[error("No tickers found.")]
    EmptyStorage,

    #[error("Failed to read tickers.")]
    ReadError(#[from] std::io::Error),
}

pub struct TickerStorage {
    tickers: HashSet<String>,
}

impl TickerStorage {
    pub fn load(src: impl BufRead) -> Result<Self, TickerStorageError> {
        // let mut tickers = HashSet::new();
        // for line in src.lines() {
        //     let line = line?;
        //     let line = line.trim();
        //     if !line.is_empty() {
        //         tickers.insert(line.into());
        //     }
        // }
        let tickers = Self::load_impl(src)?;
        if tickers.len() == 0 {
            return Err(TickerStorageError::EmptyStorage);
        }
        Ok(Self { tickers })
    }

    fn load_impl(src: impl BufRead) -> std::io::Result<HashSet<String>> {
        src.lines()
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

    pub fn get_missing<'a>(&self, tickers: &[&'a str]) -> Option<Vec<&'a str>> {
        let missing: Vec<&'a str> = tickers
            .iter()
            .copied()
            .filter(|&ticker| !self.tickers.contains(ticker))
            .collect();
        (!missing.is_empty()).then_some(missing)
    }
}
