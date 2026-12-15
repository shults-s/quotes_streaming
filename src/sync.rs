use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex};

#[derive(Debug, Clone)]
pub struct CancToken {
    token: Arc<AtomicBool>,
}

#[derive(Debug, Clone)]
pub struct AutoResetEvent<T: Clone> {
    data: Arc<(Mutex<T>, Condvar)>,
}

impl CancToken {
    pub fn new() -> Self {
        Self {
            token: Arc::new(AtomicBool::new(false)),
        }
    }

    pub fn cancel(&self) {
        self.token.store(true, Ordering::SeqCst);
    }

    pub fn is_canc_requested(&self) -> bool {
        self.token.load(Ordering::SeqCst)
    }
}

impl Default for CancToken {
    fn default() -> Self {
        Self::new()
    }
}

impl<T: Clone> AutoResetEvent<T> {
    pub fn new(val: T) -> Self {
        Self {
            data: Arc::new((Mutex::new(val), Condvar::new())),
        }
    }

    pub fn get(&self) -> T {
        self.data.0.lock().unwrap().clone()
    }

    pub fn set(&self, val: T) {
        let (mtx, cvar) = self.data.as_ref();
        *mtx.lock().unwrap() = val;
        cvar.notify_all();
    }

    pub fn wait(&self) -> T {
        let (mtx, cvar) = self.data.as_ref();
        let val = mtx.lock().unwrap();
        cvar.wait(val).unwrap().clone()
    }
}
