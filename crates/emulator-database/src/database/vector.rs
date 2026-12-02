use std::{cmp, sync::Arc};

use googleapis::{
    VectorClassification,
    google::firestore::v1::{
        Value, structured_query::find_nearest::DistanceMeasure as ProtoDistanceMeasure,
        value::ValueType,
    },
};

use crate::{GenericDatabaseError, error::Result};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DistanceMeasure {
    Euclidean,
    Cosine,
    DotProduct,
}

impl DistanceMeasure {
    pub(crate) const fn fn_name(self) -> &'static str {
        match self {
            Self::Euclidean => "euclidean_distance",
            Self::Cosine => "cosine_distance",
            Self::DotProduct => "dot_product",
        }
    }

    pub(crate) fn from_pipeline_str(s: &str) -> Result<Self> {
        if s.eq_ignore_ascii_case("euclidean") {
            Ok(Self::Euclidean)
        } else if s.eq_ignore_ascii_case("cosine") {
            Ok(Self::Cosine)
        } else if s.eq_ignore_ascii_case("dot_product") {
            Ok(Self::DotProduct)
        } else {
            Err(GenericDatabaseError::invalid_argument(
                "find_nearest distance_measure must be 'euclidean', 'cosine', or 'dot_product'",
            ))
        }
    }

    pub(crate) fn passes_threshold(self, distance: f64, threshold: f64) -> bool {
        match self {
            Self::Euclidean | Self::Cosine => distance <= threshold,
            Self::DotProduct => distance >= threshold,
        }
    }

    pub(crate) fn cmp_distance(self, a: f64, b: f64) -> cmp::Ordering {
        match self {
            Self::Euclidean | Self::Cosine => a.total_cmp(&b),
            Self::DotProduct => b.total_cmp(&a),
        }
    }
}

impl TryFrom<i32> for DistanceMeasure {
    type Error = GenericDatabaseError;

    fn try_from(value: i32) -> Result<Self> {
        match ProtoDistanceMeasure::try_from(value) {
            Ok(ProtoDistanceMeasure::Euclidean) => Ok(Self::Euclidean),
            Ok(ProtoDistanceMeasure::Cosine) => Ok(Self::Cosine),
            Ok(ProtoDistanceMeasure::DotProduct) => Ok(Self::DotProduct),
            Ok(ProtoDistanceMeasure::Unspecified) | Err(_) => {
                Err(GenericDatabaseError::invalid_argument(
                    "invalid structured_query::find_nearest::DistanceMeasure",
                ))
            }
        }
    }
}

pub(crate) const MAX_FIND_NEAREST_LIMIT: usize = 1000;

pub(crate) fn extract_vector<M: Into<String>>(
    value: &Value,
    on_not_vector: impl FnOnce(&Value) -> M,
) -> Result<&Arc<[f64]>> {
    let Some(ValueType::MapValue(map)) = value.value_type.as_ref() else {
        return Err(GenericDatabaseError::invalid_argument(on_not_vector(value)));
    };
    if let Some(coords) = map.as_vector_arc() {
        return Ok(coords);
    }
    match map.classify_vector() {
        VectorClassification::Valid(_) => {
            unreachable!("MapValue::as_vector_arc handled Valid above")
        }
        VectorClassification::Invalid(err) => Err(GenericDatabaseError::invalid_argument(
            err.as_error_message(),
        )),
        VectorClassification::NotVectorMap(_) => {
            Err(GenericDatabaseError::invalid_argument(on_not_vector(value)))
        }
    }
}

pub(crate) fn validate_query_vector_for_measure(
    query: &[f64],
    measure: DistanceMeasure,
    enterprise_edition: bool,
) -> Result<()> {
    if measure != DistanceMeasure::Cosine {
        return Ok(());
    }
    let mut norm_sq = 0.0_f64;
    let mut all_finite = true;
    for &x in query {
        if !x.is_finite() {
            all_finite = false;
        }
        norm_sq += x * x;
    }
    if !all_finite || !norm_sq.is_finite() {
        return Err(GenericDatabaseError::invalid_argument(
            "cosine_distance(...) result is NaN.",
        ));
    }
    if norm_sq == 0.0 {
        return Err(if enterprise_edition {
            GenericDatabaseError::invalid_argument("cosine_distance(...) result is NaN.")
        } else {
            GenericDatabaseError::failed_precondition(
                "Cannot compute cosine distance against a vector with a magnitude of zero.",
            )
        });
    }
    Ok(())
}

pub(crate) fn validate_query_vector(
    value: &Value,
    measure: DistanceMeasure,
    enterprise_edition: bool,
) -> Result<Arc<[f64]>> {
    let coords = extract_vector(value, |_| "query_vector must be a valid VectorValue")?;
    validate_query_vector_for_measure(coords, measure, enterprise_edition)?;
    Ok(Arc::clone(coords))
}

struct CosineAccumulation {
    dist:      f64,
    norm_a_sq: f64,
    norm_b_sq: f64,
}

fn accumulate_cosine(a: &[f64], b: &[f64], skip_non_finite_b: bool) -> Option<CosineAccumulation> {
    let mut dot = 0.0_f64;
    let mut norm_a_sq = 0.0_f64;
    let mut norm_b_sq = 0.0_f64;
    for (&x, &y) in a.iter().zip(b.iter()) {
        if skip_non_finite_b && !y.is_finite() {
            return None;
        }
        dot += x * y;
        norm_a_sq += x * x;
        norm_b_sq += y * y;
    }
    let denom = (norm_a_sq * norm_b_sq).sqrt();
    Some(CosineAccumulation {
        dist: 1.0 - (dot / denom),
        norm_a_sq,
        norm_b_sq,
    })
}

pub(crate) fn compute_distance(measure: DistanceMeasure, a: &[f64], b: &[f64]) -> Result<f64> {
    debug_assert_eq!(a.len(), b.len());

    let dist = match measure {
        DistanceMeasure::Euclidean => a
            .iter()
            .zip(b.iter())
            .map(|(&x, &y)| {
                let d = x - y;
                d * d
            })
            .sum::<f64>()
            .sqrt(),
        DistanceMeasure::Cosine => {
            accumulate_cosine(a, b, false)
                .expect("skip_non_finite_b=false never returns None")
                .dist
        }
        DistanceMeasure::DotProduct => a.iter().zip(b.iter()).map(|(&x, &y)| x * y).sum::<f64>(),
    };

    if dist.is_nan() {
        return Err(GenericDatabaseError::invalid_argument(format!(
            "{}(...) result is NaN.",
            measure.fn_name()
        )));
    }
    Ok(if dist == 0.0 { 0.0 } else { dist })
}

pub(crate) fn compute_standard_candidate_distance(
    measure: DistanceMeasure,
    query: &[f64],
    candidate: &[f64],
) -> Result<Option<f64>> {
    debug_assert_eq!(query.len(), candidate.len());
    debug_assert!(
        measure != DistanceMeasure::Cosine
            || validate_query_vector_for_measure(query, measure, false).is_ok()
    );

    if measure != DistanceMeasure::Cosine {
        if candidate.iter().any(|y| !y.is_finite()) {
            return Ok(None);
        }
        return compute_distance(measure, query, candidate).map(Some);
    }

    let Some(acc) = accumulate_cosine(query, candidate, true) else {
        return Ok(None);
    };
    if acc.norm_b_sq == 0.0 || acc.norm_a_sq == 0.0 {
        return Err(GenericDatabaseError::failed_precondition(
            "Cannot compute cosine distance against a vector with a magnitude of zero.",
        ));
    }
    if acc.dist.is_nan() {
        return Err(GenericDatabaseError::invalid_argument(
            "cosine_distance(...) result is NaN.",
        ));
    }
    Ok(Some(if acc.dist == 0.0 { 0.0 } else { acc.dist }))
}

pub(crate) fn select_and_sort_nearest<T, F>(
    candidates: &mut Vec<T>,
    limit: Option<usize>,
    mut cmp_fn: F,
) where
    F: FnMut(&T, &T) -> cmp::Ordering,
{
    if let Some(k) = limit {
        if k == 0 {
            candidates.clear();
            return;
        }
        if k < candidates.len() {
            candidates.select_nth_unstable_by(k - 1, &mut cmp_fn);
            candidates.truncate(k);
        }
    }
    candidates.sort_unstable_by(cmp_fn);
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use googleapis::{VECTOR_MAP_TYPE_KEY, VECTOR_MAP_TYPE_SENTINEL, cmp_reference_paths};
    use googletest::prelude::*;

    use super::*;
    use crate::database::reference::DocumentRef;

    #[gtest]
    fn self_cosine_and_unscaled_ieee754_behavior() {
        let self_cos = compute_distance(DistanceMeasure::Cosine, &[1.0, 2.0], &[1.0, 2.0]).unwrap();
        assert_eq!(self_cos.to_bits(), 0.0_f64.to_bits());

        assert_that!(
            compute_distance(DistanceMeasure::Cosine, &[1e200, 0.0], &[1e200, 0.0]),
            err(eq(&GenericDatabaseError::invalid_argument(
                "cosine_distance(...) result is NaN."
            )))
        );

        let e40_self =
            compute_distance(DistanceMeasure::Cosine, &[1e40, 0.0], &[1e40, 0.0]).unwrap();
        assert_eq!(e40_self.to_bits(), 0.0_f64.to_bits());

        let ortho_unit =
            compute_distance(DistanceMeasure::Cosine, &[1.0, 0.0], &[0.0, 1.0]).unwrap();
        assert_eq!(ortho_unit, 1.0);

        let e100_self =
            compute_distance(DistanceMeasure::Cosine, &[1e100, 0.0], &[1e100, 0.0]).unwrap();
        assert_eq!(e100_self, 1.0);

        let e_neg100_45 =
            compute_distance(DistanceMeasure::Cosine, &[1e-100, 1e-100], &[1e-100, 0.0]).unwrap();
        assert_eq!(e_neg100_45, f64::NEG_INFINITY);

        let e_neg100_opp =
            compute_distance(DistanceMeasure::Cosine, &[1e-100, 0.0], &[-1e-100, 0.0]).unwrap();
        assert_eq!(e_neg100_opp, f64::INFINITY);

        assert_that!(
            compute_distance(DistanceMeasure::Cosine, &[1e-200, 0.0], &[1e-200, 0.0]),
            err(eq(&GenericDatabaseError::invalid_argument(
                "cosine_distance(...) result is NaN."
            )))
        );

        let collinear_overshoot = compute_distance(
            DistanceMeasure::Cosine,
            &[1.0000008, 2.0000024, 3.0000056],
            &[1.3333344080000062, 2.6666698826666857, 4.000007490666712],
        )
        .unwrap();
        assert_eq!(collinear_overshoot, -2.220446049250313e-16);
    }

    #[gtest]
    fn euclidean_unscaled_and_negative_zero_normalization() {
        let tiny_underflow =
            compute_distance(DistanceMeasure::Euclidean, &[1e-200, 0.0], &[0.0, 0.0]).unwrap();
        assert_eq!(tiny_underflow.to_bits(), 0.0_f64.to_bits());

        let finite_1e100 =
            compute_distance(DistanceMeasure::Euclidean, &[1e100, 0.0], &[0.0, 0.0]).unwrap();
        assert_eq!(finite_1e100, 1e100);

        let overflow_1e200 =
            compute_distance(DistanceMeasure::Euclidean, &[1e200, 0.0], &[0.0, 0.0]).unwrap();
        assert_eq!(overflow_1e200, f64::INFINITY);

        let euc_neg_zero = compute_distance(DistanceMeasure::Euclidean, &[-0.0], &[-0.0]).unwrap();
        assert_eq!(euc_neg_zero.to_bits(), 0.0_f64.to_bits());

        let dot_neg_zero = compute_distance(DistanceMeasure::DotProduct, &[1.0], &[-0.0]).unwrap();
        assert_eq!(dot_neg_zero.to_bits(), 0.0_f64.to_bits());
    }

    #[gtest]
    fn infinity_and_nan_semantics() {
        let euc_inf = compute_distance(
            DistanceMeasure::Euclidean,
            &[1.0, 2.0],
            &[1.0, f64::INFINITY],
        )
        .unwrap();
        assert_eq!(euc_inf, f64::INFINITY);

        assert_that!(
            compute_distance(
                DistanceMeasure::Euclidean,
                &[f64::INFINITY],
                &[f64::INFINITY],
            ),
            err(eq(&GenericDatabaseError::invalid_argument(
                "euclidean_distance(...) result is NaN."
            )))
        );

        assert_that!(
            compute_distance(DistanceMeasure::Cosine, &[f64::INFINITY, 1.0], &[1.0, 1.0]),
            err(eq(&GenericDatabaseError::invalid_argument(
                "cosine_distance(...) result is NaN."
            )))
        );

        assert_that!(
            compute_distance(
                DistanceMeasure::DotProduct,
                &[f64::INFINITY, f64::INFINITY],
                &[1.0, -1.0],
            ),
            err(eq(&GenericDatabaseError::invalid_argument(
                "dot_product(...) result is NaN."
            )))
        );
    }

    #[gtest]
    fn threshold_inclusivity_and_query_vector_validation() {
        assert!(DistanceMeasure::Euclidean.passes_threshold(2.0, 2.0));
        assert!(!DistanceMeasure::Euclidean.passes_threshold(2.1, 2.0));
        assert!(DistanceMeasure::Cosine.passes_threshold(0.5, 0.5));
        assert!(!DistanceMeasure::Cosine.passes_threshold(0.6, 0.5));
        assert!(DistanceMeasure::DotProduct.passes_threshold(3.0, 3.0));
        assert!(!DistanceMeasure::DotProduct.passes_threshold(2.9, 3.0));

        assert_eq!(
            DistanceMeasure::try_from(ProtoDistanceMeasure::Euclidean as i32).unwrap(),
            DistanceMeasure::Euclidean
        );
        assert_that!(
            DistanceMeasure::try_from(ProtoDistanceMeasure::Unspecified as i32),
            err(eq(&GenericDatabaseError::invalid_argument(
                "invalid structured_query::find_nearest::DistanceMeasure"
            )))
        );
        assert_eq!(
            DistanceMeasure::from_pipeline_str("CoSiNe").unwrap(),
            DistanceMeasure::Cosine
        );
        assert_that!(
            DistanceMeasure::from_pipeline_str("manhattan"),
            err(eq(&GenericDatabaseError::invalid_argument(
                "find_nearest distance_measure must be 'euclidean', 'cosine', or 'dot_product'"
            )))
        );

        assert_that!(
            validate_query_vector(
                &Value::array(vec![Value::double(1.0)]),
                DistanceMeasure::Euclidean,
                false,
            ),
            err(eq(&GenericDatabaseError::invalid_argument(
                "query_vector must be a valid VectorValue"
            )))
        );
        assert_that!(
            validate_query_vector(
                &Value::map(HashMap::from([(
                    VECTOR_MAP_TYPE_KEY.to_string(),
                    Value::string(VECTOR_MAP_TYPE_SENTINEL),
                )])),
                DistanceMeasure::Euclidean,
                false,
            ),
            err(eq(&GenericDatabaseError::invalid_argument(
                "Vector value map is missing 'value' array."
            )))
        );
        assert_that!(
            validate_query_vector(&Value::vector([0.0, 0.0]), DistanceMeasure::Cosine, false),
            err(eq(&GenericDatabaseError::failed_precondition(
                "Cannot compute cosine distance against a vector with a magnitude of zero."
            )))
        );
        assert_that!(
            validate_query_vector(&Value::vector([0.0, 0.0]), DistanceMeasure::Cosine, true),
            err(eq(&GenericDatabaseError::invalid_argument(
                "cosine_distance(...) result is NaN."
            )))
        );
        assert_that!(
            compute_standard_candidate_distance(DistanceMeasure::Cosine, &[1.0, 0.0], &[0.0, 0.0]),
            err(eq(&GenericDatabaseError::failed_precondition(
                "Cannot compute cosine distance against a vector with a magnitude of zero."
            )))
        );
        assert_that!(
            compute_distance(DistanceMeasure::Cosine, &[1.0, 0.0], &[0.0, 0.0]),
            err(eq(&GenericDatabaseError::invalid_argument(
                "cosine_distance(...) result is NaN."
            )))
        );
        assert_that!(
            validate_query_vector(
                &Value::vector([f64::INFINITY, 1.0]),
                DistanceMeasure::Cosine,
                true,
            ),
            err(eq(&GenericDatabaseError::invalid_argument(
                "cosine_distance(...) result is NaN."
            )))
        );
        assert_eq!(
            validate_query_vector(
                &Value::vector([0.0, 0.0]),
                DistanceMeasure::Euclidean,
                false
            )
            .unwrap()
            .as_ref(),
            &[0.0, 0.0]
        );

        assert_that!(
            extract_vector(&Value::integer(7), |_| "custom non-map error"),
            err(eq(&GenericDatabaseError::invalid_argument(
                "custom non-map error"
            )))
        );
        assert_that!(
            extract_vector(
                &Value::map(HashMap::from([("a".to_string(), Value::integer(1))])),
                |_| "custom non-vector map error"
            ),
            err(eq(&GenericDatabaseError::invalid_argument(
                "custom non-vector map error"
            )))
        );
        assert_that!(
            extract_vector(&Value::vector([]), |_| "unused"),
            err(eq(&GenericDatabaseError::invalid_argument(
                "Cannot have a zero length vector."
            )))
        );
        let vec_val = Value::vector([1.5, -2.5]);
        let extracted = extract_vector(&vec_val, |_| "unused").unwrap();
        assert_eq!(extracted.as_ref(), &[1.5, -2.5]);
    }

    #[gtest]
    fn standard_candidate_distance_and_arc_sharing_edge_cases() {
        // Query validation edge cases for Cosine vs Euclidean/DotProduct.
        assert_that!(
            validate_query_vector_for_measure(
                &[0.0, f64::INFINITY],
                DistanceMeasure::Cosine,
                false
            ),
            err(eq(&GenericDatabaseError::invalid_argument(
                "cosine_distance(...) result is NaN."
            )))
        );
        assert_that!(
            validate_query_vector_for_measure(&[1e-200, 0.0], DistanceMeasure::Cosine, false),
            err(eq(&GenericDatabaseError::failed_precondition(
                "Cannot compute cosine distance against a vector with a magnitude of zero."
            )))
        );
        assert_that!(
            validate_query_vector_for_measure(&[1e-200, 0.0], DistanceMeasure::Cosine, true),
            err(eq(&GenericDatabaseError::invalid_argument(
                "cosine_distance(...) result is NaN."
            )))
        );
        assert_that!(
            validate_query_vector_for_measure(&[1e200, 0.0], DistanceMeasure::Cosine, false),
            err(eq(&GenericDatabaseError::invalid_argument(
                "cosine_distance(...) result is NaN."
            )))
        );
        assert_that!(
            validate_query_vector_for_measure(&[1e100, 0.0], DistanceMeasure::Cosine, false),
            ok(())
        );
        assert_that!(
            validate_query_vector_for_measure(
                &[f64::INFINITY, 1.0],
                DistanceMeasure::Euclidean,
                false
            ),
            ok(())
        );
        assert_that!(
            validate_query_vector_for_measure(
                &[f64::INFINITY, 1.0],
                DistanceMeasure::DotProduct,
                false
            ),
            ok(())
        );

        // Standard Cosine skips non-finite candidates (including `[0.0, +Inf]`) without error.
        assert_that!(
            compute_standard_candidate_distance(
                DistanceMeasure::Cosine,
                &[1.0, 0.0],
                &[0.0, f64::INFINITY],
            ),
            ok(none())
        );

        // Standard Cosine rejects zero-norm and underflowing `[1e-200, 0.0]` candidates with
        // FailedPrecondition, and returns Ok(Some(dist)) normalizing `-0.0 -> 0.0`.
        assert_that!(
            compute_standard_candidate_distance(
                DistanceMeasure::Cosine,
                &[1.0, 0.0],
                &[1e-200, 0.0],
            ),
            err(eq(&GenericDatabaseError::failed_precondition(
                "Cannot compute cosine distance against a vector with a magnitude of zero."
            )))
        );
        let cos_zero =
            compute_standard_candidate_distance(DistanceMeasure::Cosine, &[1.0, 0.0], &[1.0, 0.0])
                .unwrap()
                .unwrap();
        assert_eq!(cos_zero.to_bits(), 0.0_f64.to_bits());

        // Standard Cosine overflow to NaN when query norm_a_sq is finite (`1e150^2 = 1e300`)
        // and candidate `[1e200, 0.0]` overflows dot product & norm_b_sq to Inf.
        assert_that!(
            compute_standard_candidate_distance(
                DistanceMeasure::Cosine,
                &[1e150, 0.0],
                &[1e200, 0.0],
            ),
            err(eq(&GenericDatabaseError::invalid_argument(
                "cosine_distance(...) result is NaN."
            )))
        );

        // Standard DotProduct `+Infinity` query vs finite `[0.0, 0.0]` yields `InvalidArgument`.
        assert_that!(
            compute_standard_candidate_distance(
                DistanceMeasure::DotProduct,
                &[f64::INFINITY, 1.0],
                &[0.0, 0.0],
            ),
            err(eq(&GenericDatabaseError::invalid_argument(
                "dot_product(...) result is NaN."
            )))
        );

        // Standard Euclidean & DotProduct `+Infinity` query vs `+Infinity` candidate skips
        // (`Ok(None)`).
        assert_that!(
            compute_standard_candidate_distance(
                DistanceMeasure::Euclidean,
                &[f64::INFINITY, 1.0],
                &[f64::INFINITY, 1.0],
            ),
            ok(none())
        );
        assert_that!(
            compute_standard_candidate_distance(
                DistanceMeasure::DotProduct,
                &[f64::INFINITY, 1.0],
                &[f64::INFINITY, 1.0],
            ),
            ok(none())
        );

        // Arc::ptr_eq sharing from extract_vector and validate_query_vector.
        let val = Value::vector([1.0, 2.0, -0.0]);
        let Some(ValueType::MapValue(map)) = val.value_type.as_ref() else {
            panic!("expected MapValue");
        };
        let stored_arc = map.as_vector_arc().expect("stored vector arc");
        let extracted_arc = extract_vector(&val, |_| "unused").unwrap();
        assert!(Arc::ptr_eq(stored_arc, extracted_arc));
        let validated_arc = validate_query_vector(&val, DistanceMeasure::Cosine, false).unwrap();
        assert!(Arc::ptr_eq(stored_arc, &validated_arc));
    }

    #[gtest]
    fn select_and_sort_nearest_tie_breaks_by_segment_order() {
        let doc_a: DocumentRef = "projects/p/databases/(default)/documents/parents/doc/collection/\
                                  x"
        .parse()
        .unwrap();
        let doc_b: DocumentRef = "projects/p/databases/(default)/documents/parents/doc-1/\
                                  collection/x"
            .parse()
            .unwrap();
        let doc_c: DocumentRef = "projects/p/databases/(default)/documents/collection/a/\
                                  collection/x"
            .parse()
            .unwrap();
        let doc_d: DocumentRef = "projects/p/databases/(default)/documents/collection/z"
            .parse()
            .unwrap();

        let mut candidates = vec![
            (doc_b.clone(), 1.0_f64),
            (doc_a.clone(), 1.0_f64),
            (doc_d.clone(), 0.5_f64),
            (doc_c.clone(), 0.5_f64),
        ];

        select_and_sort_nearest(&mut candidates, Some(3), |(ra, da), (rb, db)| {
            DistanceMeasure::Euclidean
                .cmp_distance(*da, *db)
                .then_with(|| ra.cmp(rb))
        });

        let ordered_names: Vec<String> = candidates.iter().map(|(r, _)| r.to_string()).collect();
        assert_eq!(
            ordered_names,
            vec![doc_c.to_string(), doc_d.to_string(), doc_a.to_string()]
        );

        assert_eq!(
            cmp_reference_paths(&doc_a.to_string(), &doc_b.to_string()),
            cmp::Ordering::Less
        );
        assert_eq!(
            cmp_reference_paths(&doc_c.to_string(), &doc_d.to_string()),
            cmp::Ordering::Less
        );
    }
}
