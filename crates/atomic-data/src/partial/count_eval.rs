use crate::partial::approx_eval::ApproximateEvaluator;
use atomic_utils::bounded_double::BoundedDouble;
use statrs::{
    distribution::{DiscreteCDF, Poisson},
    statistics::Distribution,
};

/// An ApproximateEvaluator for counts.
pub struct CountEvaluator {
    total_outputs: usize,
    confidence: f64,
    outputs_merged: usize,
    sum: usize,
}

impl CountEvaluator {
    pub fn new(total_outputs: usize, confidence: f64) -> Self {
        CountEvaluator {
            total_outputs,
            confidence,
            outputs_merged: 0,
            sum: 0,
        }
    }
}

impl ApproximateEvaluator<usize, BoundedDouble> for CountEvaluator {
    fn merge(&mut self, _output_id: usize, task_result: &usize) {
        self.outputs_merged += 1;
        self.sum += task_result;
    }

    fn current_result(&self) -> BoundedDouble {
        if self.outputs_merged == 0 || self.sum == 0 {
            BoundedDouble::from((0.0, 0.0, 0.0, f64::MAX))
        } else if self.outputs_merged == self.total_outputs {
            BoundedDouble::from((self.sum as f64, 1.0_f64, self.sum as f64, self.sum as f64))
        } else {
            let p = self.outputs_merged as f64 / self.total_outputs as f64;
            bound(self.confidence, self.sum as f64, p)
        }
    }
}

pub fn bound(confidence: f64, sum: f64, p: f64) -> BoundedDouble {
    // "sum" elements have been observed having scanned a fraction
    // p of the data. This suggests data is counted at a rate of sum / p across the whole data
    // set. The total expected count from the rest is distributed as
    // (1-p) Poisson(sum / p) = Poisson(sum*(1-p)/p)
    let lambda = sum * (1.0f64 - p) / p;
    // A zero sum observed so far predicts nothing more, so there is no distribution to bound.
    let Ok(dist) = Poisson::new(lambda) else {
        return BoundedDouble::from((sum, confidence, sum, sum));
    };

    // Not quite symmetric; calculate interval straight from the discrete distribution.
    // The remaining (unobserved) count lies within [low_interval, high_interval] with
    // probability `confidence`, taken from the Poisson inverse CDF at the two tail points.
    let low_interval = dist.inverse_cdf((1.0 - confidence) / 2.0) as f64;
    let high_interval = dist.inverse_cdf((1.0 + confidence) / 2.0) as f64;

    // Add 'sum' to each because distribution is just of remaining count, not observed
    BoundedDouble::from((
        sum + dist.mean().unwrap_or(lambda),
        confidence,
        sum + low_interval,
        sum + high_interval,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_bound_zero_sum() {
        let b = bound(0.9, 0.0, 0.5);
        assert_eq!(b.mean, 0.0);
        assert_eq!(b.low, 0.0);
        assert_eq!(b.high, 0.0);
    }

    #[test]
    fn test_bound_interval() {
        let b = bound(0.9, 100.0, 0.5);
        assert!(b.low <= b.mean && b.mean <= b.high);
        assert!(b.mean > 100.0);
    }
}
