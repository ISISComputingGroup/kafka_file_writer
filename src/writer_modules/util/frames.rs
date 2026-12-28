use std::time::Duration;

pub fn is_within_run(
    t: Duration,
    run_start_time_since_epoch: Duration,
    run_stop_time_since_epoch: Option<Duration>,
) -> bool {
    (t >= run_start_time_since_epoch) && (t <= run_stop_time_since_epoch.unwrap_or(Duration::MAX))
}

pub fn is_vetoed(active_vetoes: u32, enabled_vetoes: u32) -> bool {
    (active_vetoes & enabled_vetoes) != 0
}
