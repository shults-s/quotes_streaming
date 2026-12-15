use crate::quote::validate_ticker;
use indexmap::IndexSet;
use rand::RngExt;
use rand::seq::IteratorRandom;
use std::collections::HashSet;
use std::io::BufRead;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum TickerCatError {
    #[error("No tickers found.")]
    EmptyTickers,

    #[error("Failed to read tickers.")]
    ReadError(#[from] std::io::Error),
}

pub struct TickerCat {
    tickers: IndexSet<String>,
}

impl TickerCat {
    pub fn load(reader: impl BufRead) -> Result<Self, TickerCatError> {
        let tickers = Self::load_impl(reader)?;
        if tickers.is_empty() {
            return Err(TickerCatError::EmptyTickers);
        }
        Ok(Self { tickers })
    }

    fn load_impl(reader: impl BufRead) -> std::io::Result<IndexSet<String>> {
        reader
            .lines()
            .filter_map(|line_res| match line_res {
                Ok(ticker) => {
                    let ticker = ticker.trim();
                    if validate_ticker(ticker).is_err() {
                        None
                    } else {
                        Some(Ok(ticker.into()))
                    }
                }
                Err(e) => Some(Err(e)),
            })
            .collect()
    }

    #[expect(clippy::len_without_is_empty)]
    pub fn len(&self) -> usize {
        self.tickers.len()
    }

    pub fn has_ticker(&self, ticker: &str) -> bool {
        self.tickers.contains(ticker)
    }

    pub fn get_one(&self) -> String {
        let idx = rand::rng().random_range(..self.tickers.len());
        self.tickers.get_index(idx).unwrap().clone()
    }

    pub fn get_many(&self, count: usize) -> HashSet<String> {
        let len = self.tickers.len();
        (0..len)
            .sample(&mut rand::rng(), count.min(len))
            .iter()
            .map(|&idx| self.tickers.get_index(idx).unwrap().clone())
            .collect()
    }

    pub fn find_missing<'a>(
        &self,
        tickers: impl IntoIterator<Item = &'a String>,
    ) -> Option<HashSet<String>> {
        let missing = tickers
            .into_iter()
            .filter_map(|t| (!self.tickers.contains(t)).then_some(t.clone()))
            .collect::<HashSet<_>>();
        (!missing.is_empty()).then_some(missing)
    }
}

#[cfg(test)]
mod tests {
    use crate::tickers::{TickerCat, TickerCatError};
    use itertools::Itertools;
    use std::{collections::HashSet, io::Cursor};

    #[test]
    fn test_ticker_cat_load_empty() {
        let src = Cursor::new("\n\n\n");
        let cat = TickerCat::load(src);
        assert!(matches!(cat, Err(TickerCatError::EmptyTickers)));
    }

    #[test]
    fn test_ticker_cat_load_valid() {
        let src = Cursor::new("AMD\nAMZN\n\nBRK.A\nAMD\n");
        let cat = TickerCat::load(src);

        assert!(cat.is_ok());

        let cat = cat.unwrap();
        assert_eq!(cat.len(), 3);
        assert!(cat.has_ticker("AMD"));
        assert!(cat.has_ticker("AMZN"));
        assert!(cat.has_ticker("BRK.A"));
    }

    #[test]
    fn test_ticker_cat_bad_tickers() {
        let src = Cursor::new("AMD\nAMZN\nTOOLONG\nbad chars\n");
        let cat = TickerCat::load(src);
        assert!(cat.is_ok());
        assert_eq!(cat.unwrap().len(), 2);
    }

    #[test]
    fn test_ticker_cat_get_one() {
        let src = Cursor::new("AAPL");
        let cat = TickerCat::load(src).unwrap();
        assert_eq!(cat.get_one(), "AAPL".to_owned());
    }

    #[test]
    fn test_ticker_cat_get_many_too_much() {
        let src = Cursor::new("AAPL\nNVDA\nTSLA");
        let cat = TickerCat::load(src).unwrap();
        assert!(matches!(cat.get_many(4).len(), 3));
    }

    #[test]
    fn test_ticker_cat_get_many_valid() {
        let src = Cursor::new("AAPL\nNVDA\nTSLA");
        let cat = TickerCat::load(src).unwrap();
        assert_eq!(
            cat.get_many(3).into_iter().sorted().collect::<Vec<_>>(),
            vec!["AAPL".to_owned(), "NVDA".to_owned(), "TSLA".to_owned()]
        );
    }

    #[test]
    fn test_ticker_cat_find_missing() {
        let src = Cursor::new("AMD\nAMZN\n");
        let cat = TickerCat::load(src).unwrap();
        assert_eq!(
            cat.find_missing([&"AMD".into(), &"AMZN".into(), &"AAPL".into()]),
            Some(["AAPL".into()].into_iter().collect::<HashSet<String>>())
        );
    }
}
