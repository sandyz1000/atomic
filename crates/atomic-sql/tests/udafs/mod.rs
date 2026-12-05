//! Aggregate UDFs with multi-field state, shared by the stage tests and the cluster scenario
//! (`integration/scenarios/sql_cluster`), which include this file so the driver and every
//! worker register the same functions.

#![allow(dead_code)]

use std::sync::Arc;

use atomic_sql::register_aggregate_udf;
use datafusion::arrow::array::{Array, ArrayRef, Float64Array, UInt64Array};
use datafusion::arrow::datatypes::DataType;
use datafusion::common::ScalarValue;
use datafusion::error::{DataFusionError, Result};
use datafusion::logical_expr::{Accumulator, AggregateUDF, Volatility, create_udaf};

/// `sum(w * x) / sum(w)`: two Float64 state fields.
#[derive(Debug, Default)]
pub struct WeightedAvg {
    pub weighted_sum: f64,
    weight: f64,
}

fn floats(array: &ArrayRef) -> Result<&Float64Array> {
    array
        .as_any()
        .downcast_ref::<Float64Array>()
        .ok_or_else(|| DataFusionError::Internal("expected Float64".into()))
}

impl Accumulator for WeightedAvg {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        let (x, w) = (floats(&values[0])?, floats(&values[1])?);
        for i in 0..x.len() {
            if x.is_valid(i) && w.is_valid(i) {
                self.weighted_sum += x.value(i) * w.value(i);
                self.weight += w.value(i);
            }
        }
        Ok(())
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        Ok(ScalarValue::Float64(
            (self.weight != 0.0).then(|| self.weighted_sum / self.weight),
        ))
    }

    fn size(&self) -> usize {
        std::mem::size_of::<Self>()
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        Ok(vec![
            ScalarValue::Float64(Some(self.weighted_sum)),
            ScalarValue::Float64(Some(self.weight)),
        ])
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        let (sums, weights) = (floats(&states[0])?, floats(&states[1])?);
        for i in 0..sums.len() {
            self.weighted_sum += sums.value(i);
            self.weight += weights.value(i);
        }
        Ok(())
    }
}

pub fn weighted_avg() -> AggregateUDF {
    create_udaf(
        "weighted_avg",
        vec![DataType::Float64, DataType::Float64],
        Arc::new(DataType::Float64),
        Volatility::Immutable,
        Arc::new(|_| Ok(Box::new(WeightedAvg::default()))),
        Arc::new(vec![DataType::Float64, DataType::Float64]),
    )
}

register_aggregate_udf!("weighted_avg", || weighted_avg());

/// Population variance from `(count, sum, sum of squares)`: three state fields of two types.
#[derive(Debug, Default)]
pub struct PopVar {
    count: u64,
    sum: f64,
    sum_sq: f64,
}

impl Accumulator for PopVar {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        let x = floats(&values[0])?;
        for v in x.iter().flatten() {
            self.count += 1;
            self.sum += v;
            self.sum_sq += v * v;
        }
        Ok(())
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        let n = self.count as f64;
        Ok(ScalarValue::Float64((self.count > 0).then(|| {
            let mean = self.sum / n;
            self.sum_sq / n - mean * mean
        })))
    }

    fn size(&self) -> usize {
        std::mem::size_of::<Self>()
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        Ok(vec![
            ScalarValue::UInt64(Some(self.count)),
            ScalarValue::Float64(Some(self.sum)),
            ScalarValue::Float64(Some(self.sum_sq)),
        ])
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        let counts = states[0]
            .as_any()
            .downcast_ref::<UInt64Array>()
            .ok_or_else(|| DataFusionError::Internal("expected UInt64".into()))?;
        let (sums, squares) = (floats(&states[1])?, floats(&states[2])?);
        for i in 0..counts.len() {
            self.count += counts.value(i);
            self.sum += sums.value(i);
            self.sum_sq += squares.value(i);
        }
        Ok(())
    }
}

pub fn pop_var() -> AggregateUDF {
    create_udaf(
        "pop_var",
        vec![DataType::Float64],
        Arc::new(DataType::Float64),
        Volatility::Immutable,
        Arc::new(|_| Ok(Box::new(PopVar::default()))),
        Arc::new(vec![DataType::UInt64, DataType::Float64, DataType::Float64]),
    )
}

register_aggregate_udf!("pop_var", || pop_var());
