use crate::quote::validate_ticker;
use indexmap::IndexSet;
use rand::RngExt;
use rand::seq::IteratorRandom;
use std::collections::HashSet;
use std::io::BufRead;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum TickerCatalogError {
    #[error("No tickers found.")]
    EmptyTickers,

    #[error("Failed to read tickers.")]
    ReadError(#[from] std::io::Error),

    #[error("Requested {0} tickers, available {1}.")]
    TooMuchTickers(usize, usize),
}

pub struct TickerCatalog {
    tickers: IndexSet<String>,
}

impl TickerCatalog {
    pub fn load(reader: impl BufRead) -> Result<Self, TickerCatalogError> {
        let tickers = Self::load_impl(reader)?;
        if tickers.is_empty() {
            return Err(TickerCatalogError::EmptyTickers);
        }
        Ok(Self { tickers })
    }

    fn load_impl(reader: impl BufRead) -> std::io::Result<IndexSet<String>> {
        reader
            .lines()
            .filter_map(|line_res| match line_res {
                Ok(ticker) => {
                    let ticker = ticker.trim();
                    if validate_ticker(&ticker).is_err() {
                        None
                    } else {
                        Some(Ok(ticker.into()))
                    }
                }
                Err(e) => Some(Err(e)),
            })
            .collect()
    }

    pub fn len(&self) -> usize {
        self.tickers.len()
    }

    pub fn has_ticker(&self, ticker: &str) -> bool {
        self.tickers.contains(ticker)
    }

    pub fn find_missing<'a>(
        &self,
        tickers: impl IntoIterator<Item = &'a String>,
    ) -> Option<Vec<String>> {
        let missing = tickers
            .into_iter()
            .filter_map(|t| (!self.tickers.contains(t)).then_some(t.clone()))
            .collect::<Vec<_>>();
        (!missing.is_empty()).then_some(missing)
    }

    pub fn get_one(&self) -> String {
        let idx = rand::rng().random_range(..self.tickers.len());
        self.tickers.get_index(idx).unwrap().clone()
    }

    pub fn get_many(&self, count: usize) -> Result<HashSet<String>, TickerCatalogError> {
        let len = self.tickers.len();
        if count > len {
            return Err(TickerCatalogError::TooMuchTickers(count, len));
        }
        Ok((0..len)
            .sample(&mut rand::rng(), count)
            .iter()
            .map(|&idx| self.tickers.get_index(idx).unwrap().clone())
            .collect())
    }
}
