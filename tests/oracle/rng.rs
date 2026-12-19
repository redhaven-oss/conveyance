//! The seed and the step count of a run, the random numbers that the seed gives, and the choices
//! of each step, which a shrink replays.

use std::fmt;

/// The seed when `CONVEYANCE_ORACLE_SEED` is unset.
const SEED: u64 = 20_261_219;
/// The steps of the random test when `CONVEYANCE_ORACLE_STEPS` is unset.
const STEPS: usize = 60;

/// A run's seed and step count, from `CONVEYANCE_ORACLE_SEED` and `CONVEYANCE_ORACLE_STEPS`.
#[derive(Clone, Copy)]
pub struct Run {
    pub seed: u64,
    pub steps: usize,
}

impl Run {
    pub fn from_env() -> Self {
        let seed = std::env::var("CONVEYANCE_ORACLE_SEED")
            .ok()
            .map_or(SEED, |seed| {
                let seed = seed.trim();
                let parsed = match seed.strip_prefix("0x") {
                    Some(hex) => u64::from_str_radix(hex, 16),
                    None => seed.parse(),
                };
                parsed
                    .unwrap_or_else(|_| panic!("CONVEYANCE_ORACLE_SEED is a number, not `{seed}`"))
            });
        let steps = std::env::var("CONVEYANCE_ORACLE_STEPS")
            .ok()
            .map_or(STEPS, |steps| {
                steps.trim().parse().unwrap_or_else(|_| {
                    panic!("CONVEYANCE_ORACLE_STEPS is a number, not `{steps}`")
                })
            });

        Self { seed, steps }
    }

    /// The choices of step `step` of the test `test`. Each step gets a stream of its own, so a
    /// shrink of one step leaves the next steps as they were.
    pub fn step(self, test: &str, step: usize) -> Choices {
        Choices::random(Rng::new(
            self.seed ^ fnv(test) ^ (step as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15),
        ))
    }
}

impl fmt::Display for Run {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "CONVEYANCE_ORACLE_SEED={} CONVEYANCE_ORACLE_STEPS={}",
            self.seed, self.steps
        )
    }
}

/// `SplitMix64`: small, fast, and the same numbers on each machine.
pub struct Rng(u64);

impl Rng {
    pub fn new(seed: u64) -> Self {
        Self(seed)
    }

    pub fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    /// A number in `0..n`.
    pub fn below(&mut self, n: usize) -> usize {
        assert!(n > 0, "a choice needs at least one item");
        usize::try_from(self.next() % n as u64).expect("below `n` fits a usize")
    }
}

/// The choices of one step: drawn at random and kept, or replayed. Past the replayed choices, each
/// choice is the first. A smaller choice is a simpler step: fewer records, a valid field, no
/// outage.
pub struct Choices {
    made: Vec<usize>,
    at: usize,
    rng: Option<Rng>,
}

impl Choices {
    pub fn random(rng: Rng) -> Self {
        Self {
            made: Vec::new(),
            at: 0,
            rng: Some(rng),
        }
    }

    pub fn replay(made: Vec<usize>) -> Self {
        Self {
            made,
            at: 0,
            rng: None,
        }
    }

    /// The choices that the step made.
    pub fn made(&self) -> &[usize] {
        &self.made[..self.at.min(self.made.len())]
    }

    /// A number in `0..n`.
    pub fn below(&mut self, n: usize) -> usize {
        assert!(n > 0, "a choice needs at least one item");
        let choice = match (self.made.get(self.at), &mut self.rng) {
            (Some(&made), _) => made.min(n - 1),
            (None, Some(rng)) => rng.below(n),
            (None, None) => 0,
        };
        if self.at < self.made.len() {
            self.made[self.at] = choice;
        } else {
            self.made.push(choice);
        }
        self.at += 1;
        choice
    }

    pub fn pick<'a, T>(&mut self, items: &'a [T]) -> &'a T {
        &items[self.below(items.len())]
    }

    /// True in `percent` of the choices. The first choice is false.
    pub fn chance(&mut self, percent: usize) -> bool {
        self.below(100) >= 100 - percent
    }
}

/// The choices to try in place of `made`, each one simpler: one choice smaller, or fewer choices.
pub fn simpler(made: &[usize]) -> Vec<Vec<usize>> {
    let mut candidates = Vec::new();
    for (index, &choice) in made.iter().enumerate() {
        if choice > 0 {
            let mut first = made.to_vec();
            first[index] = 0;
            candidates.push(first);
            if choice > 1 {
                let mut smaller = made.to_vec();
                smaller[index] = choice / 2;
                candidates.push(smaller);
                let mut previous = made.to_vec();
                previous[index] = choice - 1;
                candidates.push(previous);
            }
        }
    }
    candidates
}

fn fnv(text: &str) -> u64 {
    text.bytes().fold(0xcbf2_9ce4_8422_2325, |hash, byte| {
        (hash ^ u64::from(byte)).wrapping_mul(0x0100_0000_01b3)
    })
}
