//! Fixed work, timed. The same work takes longer on a slower core.

use crate::Res;
use std::hint::black_box;
use std::time::Instant;

pub fn run() -> Res<()> {
    let mut times = Vec::new();
    for _ in 0..5 {
        let start = Instant::now();
        let mut x: u64 = 1;
        for i in 0..100_000_000u64 {
            x = x.wrapping_mul(6364136223846793005).wrapping_add(black_box(i));
        }
        black_box(x);
        times.push(start.elapsed().as_secs_f64() * 1000.0);
    }
    times.sort_by(f64::total_cmp);
    println!("{}", serde_json::json!({"median_ms": times[2], "all_ms": times}));
    Ok(())
}
