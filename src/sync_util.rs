// Copyright New Relic, Inc. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! Poison-tolerant `Mutex` locking. A panic in one thread while it holds a lock "poisons" it, and
//! `lock().unwrap()` in every other thread would then panic too, taking the extension down (a dead
//! extension fails the customer's invocation with `Extension.Crash`). The buffers guarded here stay
//! structurally valid after a panic, so we keep using the data instead.

use std::sync::{Mutex, MutexGuard};
use tracing::warn;

pub trait LockExt<T> {
    fn lock_safe(&self) -> MutexGuard<'_, T>;
}

impl<T> LockExt<T> for Mutex<T> {
    fn lock_safe(&self) -> MutexGuard<'_, T> {
        self.lock().unwrap_or_else(|poisoned| {
            // Clear the flag so this logs once per poisoning, not on every later lock.
            warn!("A mutex was poisoned by a panic in another thread; recovering its data and continuing");
            self.clear_poison();
            poisoned.into_inner()
        })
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

    #[test]
    fn recovering_a_poisoned_lock_warns_once_and_then_stays_quiet() {
        let m = Arc::new(Mutex::new(0u32));
        let m2 = Arc::clone(&m);
        let _ = std::thread::spawn(move || {
            let _g = m2.lock().unwrap();
            panic!("poison the lock");
        })
        .join();

        let buf = crate::log_hygiene_local_tests::Buf::default();
        let sub = tracing_subscriber::fmt()
            .with_writer(buf.clone())
            .with_max_level(tracing::Level::TRACE)
            .with_ansi(false)
            .finish();
        tracing::subscriber::with_default(sub, || {
            drop(m.lock_safe()); // recovers: must warn
            drop(m.lock_safe()); // already recovered: must not warn again
            drop(m.lock_safe());
        });
        let logged = String::from_utf8_lossy(&buf.0.lock().unwrap()).to_string();
        assert_eq!(
            logged.matches("WARN").count(),
            1,
            "expected exactly one WARN, got: {logged}"
        );
        assert!(logged.contains("poisoned"), "{logged}");
    }
}
