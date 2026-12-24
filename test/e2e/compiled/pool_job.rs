//! Test job and command for test/e2e/compiled, copied into the app.

use std::io::Write;

use laravel::console::command;
use laravel::prelude::*;
use laravel::queue::{Queueable, job};

fn note(line: String) {
    if let Ok(mut f) = std::fs::OpenOptions::new().create(true).append(true).open("/srv/app/shared/jobs.log") {
        let _ = f.write_all(format!("{line} {}\n", std::process::id()).as_bytes());
    }
}

/// Notes its start, works `ms` and notes its end.
#[derive(Queueable)]
pub struct PoolJob {
    pub n: u32,
    pub ms: u64,
}

#[job]
impl PoolJob {
    async fn handle(self) -> laravel::Result<()> {
        note(format!("start {}", self.n));
        tokio::time::sleep(std::time::Duration::from_millis(self.ms)).await;
        note(format!("done {}", self.n));
        Ok(())
    }
}

/// Dispatch pool test jobs.
#[command("pool:dispatch")]
pub async fn pool_dispatch(
    #[arg(long, default_value_t = 1)] count: u32,
    #[arg(long, default_value_t = 0)] ms: u64,
) -> laravel::Result<()> {
    for n in 0..count {
        PoolJob { n, ms }.dispatch().on_connection("redis".to_owned()).on_queue("default".to_owned()).await?;
    }
    Ok(())
}
