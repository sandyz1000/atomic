use rand::{RngExt, SeedableRng};
use rand_distr::{Distribution, Poisson};
use rand_pcg::Pcg64;

/// Default maximum gap-sampling fraction.
/// For sampling fractions <= this value, the gap sampling optimization will be applied.
/// Above this value, it is assumed that "traditional" Bernoulli sampling is faster. The
/// optimal value for this will depend on the RNG.  More expensive RNGs will tend to make
/// the optimal value higher. The most reliable way to determine this value for a new RNG
/// is to experiment. When tuning for a new RNG, expect a value of 0.5 to be close in
/// most cases, as an initial guess.
// TODO: tune for PCG64, performance is similar and around same order of magnitude
// of XORShift so shouldn't be too far off
pub const DEFAULT_MAX_GAP_SAMPLING_FRACTION: f64 = 0.4;

/// Default epsilon for floating point numbers sampled from the RNG.
/// The gap-sampling compute logic requires taking log(x), where x is sampled from an RNG.
/// To guard against errors from taking log(0), a positive epsilon lower bound is applied.
/// A good value for this parameter is at or near the minimum positive floating
/// point value returned by for the RNG being used.
// TODO: this is a straight port, it may not apply exactly to pcg64 rng but should be mostly fine;
// double check; an XORShift generator is used by default
pub const RNG_EPSILON: f64 = 5e-11;

/// Sampling fraction arguments may be results of computation, and subject to floating
/// point jitter.  I check the arguments with this epsilon slop factor to prevent spurious
/// warnings for cases such as summing some numbers to get a sampling fraction of 1.000000001
pub const ROUNDING_EPSILON: f64 = 1e-6;

/// A sampler was built with a fraction it cannot sample from.
#[derive(Debug, Clone, Copy, PartialEq, thiserror::Error)]
pub enum SamplerError {
    #[error("sampling fraction {0} is not a finite number")]
    NonFinite(f64),
    #[error("sampling fraction {0} is outside [0, 1] (allowing {ROUNDING_EPSILON} of slack)")]
    OutOfRange(f64),
}

pub type RSamplerFunc<T> =
    Box<dyn Fn(Box<dyn Iterator<Item = T>>) -> Box<dyn Iterator<Item = T>> + 'static>;

pub trait RandomSampler<T>: Send + Sync {
    /// Returns a function which returns random samples,
    /// the sampler is thread-safe as the RNG is seeded with random seeds per thread.
    fn get_sampler(&self, seed: Option<u64>) -> RSamplerFunc<T>;
}

pub fn get_default_rng() -> Pcg64 {
    Pcg64::new(
        0xcafe_f00d_d15e_a5e5,
        0x0a02_bdbf_7bb3_c0a7_ac28_fa16_a64a_bf96,
    )
}

pub fn rng_from_seed(seed: u64) -> Pcg64 {
    Pcg64::seed_from_u64(seed)
}

/// Get a new rng with random thread local random seed
fn random_rng() -> Pcg64 {
    Pcg64::seed_from_u64(rand::random::<u64>())
}

#[derive(Clone, Copy)]
pub struct PoissonSampler {
    fraction: f64,
    use_gap_sampling_if_possible: bool,
    /// Built once at construction so the per-partition closure has nothing left to unwrap.
    dist: Option<Poisson<f64>>,
}

impl PoissonSampler {
    /// Builds a with-replacement sampler that emits each element `Poisson(fraction)` times.
    /// A `fraction` of zero or less yields an empty sample.
    ///
    /// # Errors
    ///
    /// [`SamplerError::NonFinite`] if `fraction` is NaN or infinite.
    pub fn try_new(
        fraction: f64,
        use_gap_sampling_if_possible: bool,
    ) -> Result<PoissonSampler, SamplerError> {
        if !fraction.is_finite() {
            return Err(SamplerError::NonFinite(fraction));
        }
        // `Poisson::new` only rejects a non-positive or non-finite rate, both excluded here.
        let dist = if fraction > 0.0 {
            Poisson::new(fraction).ok()
        } else {
            None
        };
        Ok(PoissonSampler {
            fraction,
            use_gap_sampling_if_possible,
            dist,
        })
    }

    /// Like [`try_new`](Self::try_new) for a fraction known to be finite.
    ///
    /// # Panics
    ///
    /// Panics on a non-finite `fraction`, at construction on the driver rather than inside
    /// a worker's per-partition closure. Prefer [`try_new`](Self::try_new) for a fraction
    /// that comes from user input.
    pub fn new(fraction: f64, use_gap_sampling_if_possible: bool) -> PoissonSampler {
        Self::try_new(fraction, use_gap_sampling_if_possible).unwrap_or_else(|e| panic!("{e}"))
    }
}

impl<T: Clone + 'static> RandomSampler<T> for PoissonSampler {
    fn get_sampler(&self, seed: Option<u64>) -> RSamplerFunc<T> {
        let fraction = self.fraction;
        let use_gap_sampling_if_possible = self.use_gap_sampling_if_possible;
        let dist = self.dist;

        Box::new(
            move |items: Box<dyn Iterator<Item = T>>| -> Box<dyn Iterator<Item = T>> {
                match dist {
                    Some(dist) if fraction > 0.0 => {
                        let use_gap_sampling = use_gap_sampling_if_possible
                            && fraction <= DEFAULT_MAX_GAP_SAMPLING_FRACTION;

                        let mut gap_sampling = if use_gap_sampling {
                            // Initialize here and move to avoid constructing a new one each iteration
                            Some(GapSamplingReplacement::new(fraction, RNG_EPSILON))
                        } else {
                            None
                        };

                        let mut rng: Pcg64 = match seed {
                            Some(s) => rng_from_seed(s),
                            None => random_rng(),
                        };

                        Box::new(items.flat_map(move |item| {
                            let count = match gap_sampling.as_mut() {
                                Some(gap) => gap.sample(),
                                None => dist.sample(&mut rng) as u64,
                            };
                            if count != 0 {
                                vec![item; count as usize]
                            } else {
                                vec![]
                            }
                        }))
                    }
                    _ => Box::new(std::iter::empty()),
                }
            },
        )
    }
}

#[derive(Clone, Copy)]
pub struct BernoulliSampler {
    fraction: f64,
}

impl BernoulliSampler {
    /// Builds a without-replacement sampler that keeps each element with probability
    /// `fraction`.
    ///
    /// # Errors
    ///
    /// [`SamplerError::NonFinite`] for NaN or infinity, [`SamplerError::OutOfRange`] for a
    /// fraction outside `[0, 1]` beyond a small rounding slack.
    pub fn try_new(fraction: f64) -> Result<BernoulliSampler, SamplerError> {
        if !fraction.is_finite() {
            return Err(SamplerError::NonFinite(fraction));
        }
        if !((0.0 - ROUNDING_EPSILON)..=(1.0 + ROUNDING_EPSILON)).contains(&fraction) {
            return Err(SamplerError::OutOfRange(fraction));
        }
        Ok(BernoulliSampler { fraction })
    }

    /// Like [`try_new`](Self::try_new) for a fraction known to be valid.
    ///
    /// # Panics
    ///
    /// Panics on an invalid `fraction`, at construction on the driver. Prefer
    /// [`try_new`](Self::try_new) for a fraction that comes from user input.
    pub fn new(fraction: f64) -> BernoulliSampler {
        Self::try_new(fraction).unwrap_or_else(|e| panic!("{e}"))
    }

    fn sample(&self, gap_sampling: Option<&mut GapSamplingReplacement>, rng: &mut Pcg64) -> u64 {
        match self.fraction {
            v if v <= 0.0 => 0,
            v if v >= 1.0 => 1,
            v if v <= DEFAULT_MAX_GAP_SAMPLING_FRACTION => match gap_sampling {
                Some(gap) => gap.sample(),
                None => u64::from(rng.random::<f64>() <= v),
            },
            v if rng.random::<f64>() <= v => 1,
            _ => 0,
        }
    }
}

impl<T: 'static> RandomSampler<T> for BernoulliSampler {
    fn get_sampler(&self, seed: Option<u64>) -> RSamplerFunc<T> {
        let fraction = self.fraction;
        let mine = *self;

        Box::new(
            move |items: Box<dyn Iterator<Item = T>>| -> Box<dyn Iterator<Item = T>> {
                let mut gap_sampling = if fraction > 0.0 && fraction < 1.0 {
                    Some(GapSamplingReplacement::new(fraction, RNG_EPSILON))
                } else {
                    None
                };

                let mut rng: Pcg64 = match seed {
                    Some(s) => rng_from_seed(s),
                    None => random_rng(),
                };

                Box::new(items.filter(move |_| mine.sample(gap_sampling.as_mut(), &mut rng) > 0))
            },
        )
    }
}

struct GapSamplingReplacement {
    fraction: f64,
    epsilon: f64,
    q: f64,
    rng: rand_pcg::Pcg64,
    count_for_dropping: u64,
}

impl GapSamplingReplacement {
    fn new(fraction: f64, epsilon: f64) -> GapSamplingReplacement {
        assert!(fraction > 0.0 && fraction < 1.0);
        assert!(epsilon > 0.0);

        let mut sampler = GapSamplingReplacement {
            q: (-fraction).exp(),
            fraction,
            epsilon,
            rng: random_rng(),
            count_for_dropping: 0,
        };
        // Advance to first sample as part of object construction.
        sampler.advance();
        sampler
    }

    fn sample(&mut self) -> u64 {
        if self.count_for_dropping > 0 {
            self.count_for_dropping -= 1;
            0
        } else {
            let r = self.poisson_ge1();
            self.advance();
            r
        }
    }

    /// Sample from Poisson distribution, conditioned such that the sampled value is >= 1.
    /// This is an adaptation from the algorithm for generating
    /// [Poisson distributed random variables](http://en.wikipedia.org/wiki/Poisson_distribution)
    fn poisson_ge1(&mut self) -> u64 {
        // simulate that the standard poisson sampling
        // gave us at least one iteration, for a sample of >= 1
        let mut pp: f64 = self.q + ((1.0 - self.q) * self.rng.random::<f64>());
        let mut r = 1;

        // now continue with standard poisson sampling algorithm
        pp *= self.rng.random::<f64>();
        while pp > self.q {
            r += 1;
            pp *= self.rng.random::<f64>()
        }
        r
    }

    /// Skip elements with replication factor zero (i.e. elements that won't be sampled).
    /// Samples 'k' from geometric distribution P(k) = (1-q)(q)^k, where q = e^(-f), that is
    /// q is the probability of Poisson(0; f)
    fn advance(&mut self) {
        let u = self.epsilon.max(self.rng.random::<f64>());
        self.count_for_dropping = (u.log(std::f64::consts::E) / (-self.fraction)) as u64;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn count_sampled(sampler: &impl RandomSampler<i32>) -> usize {
        sampler.get_sampler(Some(7))(Box::new(0..10_000)).count()
    }

    #[test]
    fn test_poisson_non_finite() {
        assert_eq!(
            PoissonSampler::try_new(f64::INFINITY, false).err(),
            Some(SamplerError::NonFinite(f64::INFINITY))
        );
        assert!(PoissonSampler::try_new(f64::NAN, true).is_err());
    }

    #[test]
    fn test_poisson_zero_empty() {
        let sampler = PoissonSampler::try_new(0.0, true).expect("zero is valid");
        assert_eq!(count_sampled(&sampler), 0);
    }

    #[test]
    fn test_poisson_fractions() {
        let gap = PoissonSampler::try_new(0.2, true).expect("valid");
        let plain = PoissonSampler::try_new(0.2, false).expect("valid");
        for sampler in [gap, plain] {
            let n = count_sampled(&sampler);
            assert!((1_500..2_500).contains(&n), "expected about 2000, got {n}");
        }
    }

    #[test]
    fn test_bernoulli_range() {
        assert!(BernoulliSampler::try_new(1.5).is_err());
        assert!(BernoulliSampler::try_new(f64::NAN).is_err());
        assert!(BernoulliSampler::try_new(1.0 + ROUNDING_EPSILON / 2.0).is_ok());
    }

    #[test]
    fn test_bernoulli_fractions() {
        for fraction in [0.0, 0.1, 0.9, 1.0] {
            let sampler = BernoulliSampler::try_new(fraction).expect("valid");
            let n = count_sampled(&sampler) as f64 / 10_000.0;
            assert!((n - fraction).abs() < 0.05, "fraction {fraction} gave {n}");
        }
    }
}
