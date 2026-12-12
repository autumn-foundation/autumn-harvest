//! `cargo xtask ci dst-seeds`: the seed plan of a nightly DST job.
//!
//! Each job of `dst-nightly.yml` explores new seeds on each run. This
//! command reads the dispatch inputs and the run number, checks them, and
//! writes the seed variables of the harness to `GITHUB_ENV`.

use std::process::ExitCode;

use smop::prelude::*;

use super::runner::append_github_env;

/// The largest `seeds` input, in digits.
pub const MAX_SEEDS_DIGITS: usize = 9;
/// The largest `seed_base` input, in digits.
pub const MAX_BASE_DIGITS: usize = 18;
/// The shards of one sweep run.
pub const SHARDS: u64 = 4;
/// The largest seed count of one shard. A run strides past this many seeds
/// per shard, so two runs never share a seed.
pub const SHARD_STRIDE: u64 = 999_999_999;
/// The seeds of one autoresearch run.
pub const AUTORESEARCH_SEEDS: u64 = 5000;

/// Each seed plan of `cargo xtask ci dst-seeds`.
#[derive(Debug, Clone, Copy, Subcommand)]
pub enum Plan {
    /// The sweep, differential and world jobs.
    ///
    /// Reads `SEEDS`, `SEED_BASE`, `SHARD` and `RUN_NUMBER`. Writes
    /// `HARVEST_DST_SEED_BASE` and `HARVEST_DST_SEEDS`, and the group commit
    /// pair, which takes a tenth of the seeds.
    Sweep,
    /// The autoresearch job. Reads `SEED_BASE` and `RUN_NUMBER`. Writes
    /// `HARVEST_SIM_SEED_BASE` and `HARVEST_SIM_SEEDS`.
    Autoresearch,
}

/// Parses an optional decimal input of at most `max_digits` digits.
///
/// An empty value is `None`. A leading zero is decimal, not octal.
pub fn decimal(name: &str, value: &str, max_digits: usize) -> Result<Option<u64>> {
    if value.is_empty() {
        return Ok(None);
    }
    ensure!(
        value.bytes().all(|b| b.is_ascii_digit()),
        "{name} is not a decimal number: '{value}'"
    );
    ensure!(
        value.len() <= max_digits,
        "{name} must have at most {max_digits} digits"
    );
    Ok(Some(value.parse()?))
}

/// The seed plan of one sweep shard.
#[derive(Debug, PartialEq, Eq)]
pub struct SweepPlan {
    /// The first seed of the shard.
    pub base: u64,
    /// The seeds of the shard.
    pub seeds: u64,
    /// The seeds of the group commit sweep: a tenth, and at least one.
    pub group_seeds: u64,
}

/// Plans one sweep shard.
///
/// Without `seed_base`, the base moves by a fixed stride per run. The plan
/// stays below `i64::MAX`, so each harness can parse it.
pub fn sweep_plan(
    seeds: Option<u64>,
    seed_base: Option<u64>,
    shard: u64,
    run_number: u64,
) -> Result<SweepPlan> {
    let seeds = seeds.context("SEEDS is empty")?;
    let base = match seed_base {
        Some(base) => base,
        None => run_number
            .checked_mul(SHARDS * SHARD_STRIDE)
            .context("the run number overflows the seed base")?,
    };
    let base = shard
        .checked_mul(seeds)
        .and_then(|offset| base.checked_add(offset))
        .filter(|base| i64::try_from(*base).is_ok())
        .context("the seed base is past i64::MAX")?;
    Ok(SweepPlan {
        base,
        seeds,
        group_seeds: (seeds / 10).max(1),
    })
}

/// Plans one autoresearch run: [`AUTORESEARCH_SEEDS`] new seeds per run.
pub fn autoresearch_base(seed_base: Option<u64>, run_number: u64) -> Result<u64> {
    seed_base.map_or_else(
        || {
            run_number
                .checked_mul(AUTORESEARCH_SEEDS)
                .context("the run number overflows the seed base")
        },
        Ok,
    )
}

/// Runs `cargo xtask ci dst-seeds`.
pub fn run(plan: Plan) -> Result<ExitCode> {
    let seed_base = decimal(
        "seed_base",
        &env::var_or("SEED_BASE", String::new())?,
        MAX_BASE_DIGITS,
    )?;
    let run_number: u64 = env::var("RUN_NUMBER")?;
    match plan {
        Plan::Sweep => {
            let seeds = decimal(
                "seeds",
                &env::var_or("SEEDS", String::new())?,
                MAX_SEEDS_DIGITS,
            )?;
            let shard: u64 = env::var("SHARD")?;
            let plan = sweep_plan(seeds, seed_base, shard, run_number)?;
            println!("shard {shard}: {} seeds from {}", plan.seeds, plan.base);
            append_github_env("HARVEST_DST_SEED_BASE", &plan.base.to_string())?;
            append_github_env("HARVEST_DST_SEEDS", &plan.seeds.to_string())?;
            append_github_env("HARVEST_DST_GROUP_SEED_BASE", &plan.base.to_string())?;
            append_github_env("HARVEST_DST_GROUP_SEEDS", &plan.group_seeds.to_string())?;
        }
        Plan::Autoresearch => {
            let base = autoresearch_base(seed_base, run_number)?;
            println!("{AUTORESEARCH_SEEDS} seeds from {base}");
            append_github_env("HARVEST_SIM_SEED_BASE", &base.to_string())?;
            append_github_env("HARVEST_SIM_SEEDS", &AUTORESEARCH_SEEDS.to_string())?;
        }
    }
    Ok(ExitCode::SUCCESS)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_decimal_input_is_parsed_in_base_ten() {
        assert_eq!(decimal("s", "", 9).unwrap(), None);
        assert_eq!(decimal("s", "0010", 9).unwrap(), Some(10));
        assert!(decimal("s", "1e3", 9).is_err());
        assert!(decimal("s", "-1", 9).is_err());
        assert!(decimal("s", "1234567890", 9).is_err());
    }

    #[test]
    fn a_run_strides_past_every_shard_of_the_last_run() {
        let plan = sweep_plan(Some(1_000_000), None, 2, 7).unwrap();
        assert_eq!(plan.base, 7 * 4 * 999_999_999 + 2 * 1_000_000);
        assert_eq!(plan.seeds, 1_000_000);
        assert_eq!(plan.group_seeds, 100_000);
    }

    #[test]
    fn an_explicit_base_replaces_the_run_stride() {
        let plan = sweep_plan(Some(5), Some(100), 3, 7).unwrap();
        assert_eq!(plan.base, 115);
        assert_eq!(plan.group_seeds, 1);
    }

    #[test]
    fn a_base_past_i64_max_is_refused() {
        assert!(sweep_plan(Some(999_999_999), Some(999_999_999_999_999_999), 3, 0).is_ok());
        assert!(sweep_plan(Some(1), Some(u64::MAX), 0, 0).is_err());
        assert!(sweep_plan(Some(1), None, 0, u64::MAX).is_err());
        assert!(sweep_plan(None, None, 0, 1).is_err());
    }

    #[test]
    fn autoresearch_explores_new_seeds_per_run() {
        assert_eq!(autoresearch_base(None, 3).unwrap(), 15_000);
        assert_eq!(autoresearch_base(Some(9), 3).unwrap(), 9);
    }
}
