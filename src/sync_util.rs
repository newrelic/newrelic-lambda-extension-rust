// Copyright New Relic, Inc. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! Poison-tolerant `Mutex` locking. A panic in one thread while it holds a lock "poisons" it, and
//! `lock().unwrap()` in every other thread would then panic too, taking the extension down (a dead
//! extension fails the customer's invocation with `Extension.Crash`). The buffers guarded here stay
//! structurally valid after a panic, so we keep using the data instead.

use std::sync::{Mutex, MutexGuard, PoisonError};

pub trait LockExt<T> {
    fn lock_safe(&self) -> MutexGuard<'_, T>;
}

impl<T> LockExt<T> for Mutex<T> {
    fn lock_safe(&self) -> MutexGuard<'_, T> {
        self.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    #[test]
    fn lock_safe_keeps_working_after_another_thread_panicked_holding_the_lock() {
        let m = Arc::new(Mutex::new(vec![1]));
        let m2 = Arc::clone(&m);
        let _ = std::thread::spawn(move || {
            let _g = m2.lock().unwrap();
            panic!("poison the lock");
        })
        .join();
        assert!(m.lock().is_err(), "precondition: the mutex is poisoned");
        m.lock_safe().push(2);
        assert_eq!(*m.lock_safe(), vec![1, 2]);
    }
}
