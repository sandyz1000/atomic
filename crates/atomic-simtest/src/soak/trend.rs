//! Detecting steady growth in a resource series.
//!
//! The soak samples resident memory, open files and threads of each process. A leak shows as
//! a series that keeps rising after the process has warmed up. [`assess`] fits a least-squares
//! line to the post-warm-up samples and fails a series when all three conditions hold:
//!
//! 1. the fitted growth over the observed span (`slope * span`) exceeds
//!    `max(min_growth, max_growth_fraction * baseline)`, where the baseline is the median of
//!    the first tenth of the post-warm-up samples;
//! 2. the line explains the data (`r2 >= min_r2`), so a sawtooth or a noisy plateau does not
//!    count as growth;
//! 3. there are at least `min_samples` post-warm-up samples.
//!
//! A series with fewer samples is reported as [`Verdict::TooFewSamples`], which does not fail
//! the run.

use serde::Serialize;

/// Result of a least-squares line fit `value = intercept + slope * t`.
#[derive(Debug, Clone, Copy, PartialEq, Serialize)]
pub struct Fit {
    pub slope: f64,
    pub intercept: f64,
    /// Coefficient of determination in `0.0..=1.0`; 1.0 when the points are collinear or flat.
    pub r2: f64,
}

/// Fits a line to `(t, value)` points. Returns `None` for fewer than two points or when all
/// `t` are equal.
pub fn linear_fit(points: &[(f64, f64)]) -> Option<Fit> {
    if points.len() < 2 {
        return None;
    }
    let n = points.len() as f64;
    let mean_t = points.iter().map(|p| p.0).sum::<f64>() / n;
    let mean_v = points.iter().map(|p| p.1).sum::<f64>() / n;
    let (mut stt, mut stv, mut svv) = (0.0, 0.0, 0.0);
    for &(t, v) in points {
        stt += (t - mean_t) * (t - mean_t);
        stv += (t - mean_t) * (v - mean_v);
        svv += (v - mean_v) * (v - mean_v);
    }
    if stt == 0.0 {
        return None;
    }
    let slope = stv / stt;
    let r2 = if svv == 0.0 {
        1.0
    } else {
        (stv * stv / (stt * svv)).clamp(0.0, 1.0)
    };
    Some(Fit {
        slope,
        intercept: mean_v - slope * mean_t,
        r2,
    })
}

/// Thresholds for [`assess`].
#[derive(Debug, Clone, Copy, PartialEq, Serialize)]
pub struct GrowthPolicy {
    /// Samples taken before `first sample time + warmup_secs` are ignored.
    pub warmup_secs: f64,
    pub min_samples: usize,
    /// Growth over the observed span above this fraction of the baseline fails.
    pub max_growth_fraction: f64,
    /// Growth below this absolute amount never fails, whatever the baseline.
    pub min_growth: f64,
    pub min_r2: f64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Verdict {
    Ok,
    Grows,
    TooFewSamples,
}

/// What [`assess`] found for one series.
#[derive(Debug, Clone, Copy, PartialEq, Serialize)]
pub struct GrowthReport {
    pub verdict: Verdict,
    /// Post-warm-up samples used.
    pub samples: usize,
    pub baseline: f64,
    /// Fitted change per hour.
    pub slope_per_hour: f64,
    /// Fitted change over the post-warm-up span.
    pub growth: f64,
    pub growth_fraction: f64,
    pub r2: f64,
}

impl GrowthReport {
    fn too_few(samples: usize) -> Self {
        Self {
            verdict: Verdict::TooFewSamples,
            samples,
            baseline: 0.0,
            slope_per_hour: 0.0,
            growth: 0.0,
            growth_fraction: 0.0,
            r2: 0.0,
        }
    }
}

/// Judges one series of `(seconds, value)` points, ordered by time, from one process.
pub fn assess(points: &[(f64, f64)], policy: GrowthPolicy) -> GrowthReport {
    let Some(&(first_t, _)) = points.first() else {
        return GrowthReport::too_few(0);
    };
    let settled: Vec<(f64, f64)> = points
        .iter()
        .copied()
        .filter(|&(t, _)| t >= first_t + policy.warmup_secs)
        .collect();
    if settled.len() < policy.min_samples {
        return GrowthReport::too_few(settled.len());
    }
    let Some(fit) = linear_fit(&settled) else {
        return GrowthReport::too_few(settled.len());
    };

    let head = (settled.len() / 10).max(3).min(settled.len());
    let mut head_values: Vec<f64> = settled[..head].iter().map(|p| p.1).collect();
    head_values.sort_by(f64::total_cmp);
    let baseline = head_values[head_values.len() / 2];

    let span = settled[settled.len() - 1].0 - settled[0].0;
    let growth = fit.slope * span;
    let growth_fraction = if baseline > 0.0 {
        growth / baseline
    } else {
        f64::INFINITY
    };
    let limit = policy.min_growth.max(policy.max_growth_fraction * baseline);
    let verdict = if growth > limit && fit.r2 >= policy.min_r2 {
        Verdict::Grows
    } else {
        Verdict::Ok
    };
    GrowthReport {
        verdict,
        samples: settled.len(),
        baseline,
        slope_per_hour: fit.slope * 3600.0,
        growth,
        growth_fraction,
        r2: fit.r2,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn policy() -> GrowthPolicy {
        GrowthPolicy {
            warmup_secs: 20.0,
            min_samples: 12,
            max_growth_fraction: 0.5,
            min_growth: 10.0,
            min_r2: 0.5,
        }
    }

    fn series(f: impl Fn(f64) -> f64, count: usize) -> Vec<(f64, f64)> {
        (0..count)
            .map(|i| (i as f64 * 10.0, f(i as f64 * 10.0)))
            .collect()
    }

    #[test]
    fn test_fit_exact() {
        let fit = linear_fit(&[(0.0, 1.0), (1.0, 3.0), (2.0, 5.0)]).expect("fit");
        assert!((fit.slope - 2.0).abs() < 1e-9);
        assert!((fit.intercept - 1.0).abs() < 1e-9);
        assert!((fit.r2 - 1.0).abs() < 1e-9);
    }

    #[test]
    fn test_fit_degenerate() {
        assert!(linear_fit(&[(1.0, 1.0)]).is_none());
        assert!(linear_fit(&[(1.0, 1.0), (1.0, 2.0)]).is_none());
    }

    #[test]
    fn test_flat_ok() {
        let report = assess(&series(|_| 100.0, 40), policy());
        assert_eq!(report.verdict, Verdict::Ok);
        assert_eq!(report.baseline, 100.0);
    }

    #[test]
    fn test_leak_flagged() {
        // 100 grows by 2 per second: about +760 over the 380 s span, far above half of 100.
        let report = assess(&series(|t| 100.0 + 2.0 * t, 40), policy());
        assert_eq!(report.verdict, Verdict::Grows);
        assert!(report.slope_per_hour > 7000.0);
    }

    #[test]
    fn test_small_drift_allowed() {
        // Grows 5 over the span: under min_growth even though the fit is perfect.
        let report = assess(&series(|t| 100.0 + 0.0125 * t, 40), policy());
        assert_eq!(report.verdict, Verdict::Ok);
    }

    #[test]
    fn test_sawtooth_allowed() {
        // Rises then drops back every 10 samples: no trend, low r2.
        let report = assess(
            &series(|t| 100.0 + ((t / 10.0) % 10.0) * 20.0, 60),
            policy(),
        );
        assert_eq!(report.verdict, Verdict::Ok);
    }

    #[test]
    fn test_warmup_dropped() {
        // A steep start-up ramp inside the warm-up window, then flat.
        let report = assess(
            &series(|t| if t < 20.0 { 10.0 + 50.0 * t } else { 1000.0 }, 40),
            policy(),
        );
        assert_eq!(report.verdict, Verdict::Ok);
        assert_eq!(report.baseline, 1000.0);
    }

    #[test]
    fn test_short_series() {
        let report = assess(&series(|t| t, 10), policy());
        assert_eq!(report.verdict, Verdict::TooFewSamples);
    }

    #[test]
    fn test_empty_series() {
        assert_eq!(assess(&[], policy()).verdict, Verdict::TooFewSamples);
    }
}
