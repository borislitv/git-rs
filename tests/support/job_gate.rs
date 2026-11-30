use git_rs::Result;
use git_rs_core::Control;
use std::{
    sync::{Condvar, Mutex},
    time::{Duration, Instant},
};

#[derive(Default)]
pub struct Gate(Mutex<bool>, Condvar);

impl Gate {
    pub fn open(&self) {
        *self.0.lock().unwrap() = true;
        self.1.notify_all();
    }

    pub fn wait(&self, control: &Control) -> Result<()> {
        let mut open = self.0.lock().unwrap();
        while !*open {
            control.check()?;
            open = self
                .1
                .wait_timeout(open, control.remaining().min(Duration::from_millis(10)))
                .unwrap()
                .0;
        }
        Ok(())
    }
}

#[track_caller]
pub fn until(mut condition: impl FnMut() -> bool) {
    let deadline = Instant::now() + Duration::from_secs(3);
    while !condition() {
        assert!(Instant::now() < deadline, "job state did not converge");
        std::thread::yield_now();
    }
}
