//! Counts what each address holds (connections, live sockets).

use std::collections::HashMap;
use std::net::IpAddr;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

/// How many places every address holds. Addresses without a place take no memory.
#[derive(Debug, Default)]
pub struct AddressCounter {
    held: Mutex<HashMap<IpAddr, usize>>,
}

/// One place of an address. Dropping it gives the place back.
#[derive(Debug)]
pub struct AddressPlace {
    counter: Arc<AddressCounter>,
    ip: IpAddr,
}

impl AddressCounter {
    fn held(&self) -> MutexGuard<'_, HashMap<IpAddr, usize>> {
        self.held.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// A place for `ip`, or nothing if it already holds `max`.
    pub fn take(self: &Arc<Self>, ip: IpAddr, max: usize) -> Option<AddressPlace> {
        let mut held = self.held();
        let count = held.get(&ip).copied().unwrap_or(0);
        if count >= max {
            return None;
        }
        held.insert(ip, count + 1);
        Some(AddressPlace {
            counter: Arc::clone(self),
            ip,
        })
    }
}

impl Drop for AddressPlace {
    fn drop(&mut self) {
        let mut held = self.counter.held();
        if let Some(count) = held.get_mut(&self.ip) {
            *count -= 1;
            if *count == 0 {
                held.remove(&self.ip);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_place_comes_back_and_an_empty_address_is_forgotten() {
        let counter = Arc::new(AddressCounter::default());
        let ip = IpAddr::from([203, 0, 113, 7]);
        let first = counter.take(ip, 2);
        let second = counter.take(ip, 2);
        assert!(first.is_some() && second.is_some());
        assert!(counter.take(ip, 2).is_none());
        assert!(counter.take(IpAddr::from([203, 0, 113, 8]), 2).is_some());
        drop(first);
        assert!(counter.take(ip, 2).is_some());
        drop(second);
        assert!(counter.held().is_empty());
    }
}
