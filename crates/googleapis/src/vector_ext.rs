use std::{collections::HashMap, sync::Arc};

use crate::google::firestore::v1::{MapValue, Value, value::ValueType};

pub const VECTOR_MAP_TYPE_KEY: &str = "__type__";
pub const VECTOR_MAP_TYPE_SENTINEL: &str = "__vector__";
pub const VECTOR_MAP_VALUE_KEY: &str = "value";
pub const MAX_VECTOR_DIMENSIONS: usize = 2048;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum VectorFormatError {
    ExtraneousEntries,
    MissingValueArray,
    EmptyVector,
    TooManyDimensions,
    NonDoubleElement,
    NanElement,
}

impl VectorFormatError {
    pub const fn as_error_message(self) -> &'static str {
        match self {
            Self::ExtraneousEntries => "Vector value map has extraneous entries.",
            Self::MissingValueArray => "Vector value map is missing 'value' array.",
            Self::EmptyVector => "Cannot have a zero length vector.",
            Self::TooManyDimensions => "Vectors must be at most 2048 dimensions.",
            Self::NonDoubleElement => "Vector must only contain values of type 'double'",
            Self::NanElement => "Vector cannot contain NaN values.",
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum VectorClassification<'a> {
    NotVectorMap(&'a HashMap<String, Value>),
    Valid(&'a [f64]),
    Invalid(VectorFormatError),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RawVectorClassification<'a> {
    NotVectorMap,
    Valid(&'a [Value]),
    Invalid(VectorFormatError),
}

/// Classifies a raw Firestore `MapValue` field map as a non-vector map, a valid `VectorValue`
/// slice, or a malformed vector sentinel map with a typed diagnostic.
pub(crate) fn classify_vector_map(fields: &HashMap<String, Value>) -> RawVectorClassification<'_> {
    let Some(Value {
        value_type: Some(ValueType::StringValue(ty)),
    }) = fields.get(VECTOR_MAP_TYPE_KEY)
    else {
        return RawVectorClassification::NotVectorMap;
    };
    if ty != VECTOR_MAP_TYPE_SENTINEL {
        return RawVectorClassification::NotVectorMap;
    }

    if fields.len() > 2 {
        return RawVectorClassification::Invalid(VectorFormatError::ExtraneousEntries);
    }

    let Some(Value {
        value_type: Some(ValueType::ArrayValue(arr)),
    }) = fields.get(VECTOR_MAP_VALUE_KEY)
    else {
        return RawVectorClassification::Invalid(VectorFormatError::MissingValueArray);
    };

    if arr.values.is_empty() {
        return RawVectorClassification::Invalid(VectorFormatError::EmptyVector);
    }
    if arr.values.len() > MAX_VECTOR_DIMENSIONS {
        return RawVectorClassification::Invalid(VectorFormatError::TooManyDimensions);
    }

    for v in &arr.values {
        match v.value_type {
            Some(ValueType::DoubleValue(d)) => {
                if d.is_nan() {
                    return RawVectorClassification::Invalid(VectorFormatError::NanElement);
                }
            }
            _ => return RawVectorClassification::Invalid(VectorFormatError::NonDoubleElement),
        }
    }

    RawVectorClassification::Valid(&arr.values)
}

impl Value {
    pub fn vector(coords: impl IntoIterator<Item = f64>) -> Self {
        Self {
            value_type: Some(ValueType::MapValue(MapValue::from_coords(
                coords.into_iter().collect(),
            ))),
        }
    }

    pub fn is_vector(&self) -> bool {
        matches!(
            self.value_type.as_ref(),
            Some(ValueType::MapValue(map)) if map.is_vector()
        )
    }

    pub fn as_vector_f64(&self) -> Option<&[f64]> {
        match self.value_type.as_ref() {
            Some(ValueType::MapValue(map)) => map.as_vector_arc().map(Arc::as_ref),
            _ => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use googletest::prelude::*;

    use super::*;

    #[gtest]
    fn valid_vectors_within_1_to_2048_dims_and_special_floats() {
        let one_d = Value::vector([42.5]);
        expect_true!(one_d.is_vector());
        expect_eq!(one_d.as_vector_f64(), Some(&[42.5][..]));
        if let Some(ValueType::MapValue(map)) = one_d.value_type.as_ref() {
            expect_eq!(map.classify_vector(), VectorClassification::Valid(&[42.5]));
        } else {
            panic!("expected MapValue");
        }

        let max_d = Value::vector((0..MAX_VECTOR_DIMENSIONS).map(|i| i as f64));
        expect_true!(max_d.is_vector());
        expect_eq!(
            max_d.as_vector_f64().map(<[f64]>::len),
            Some(MAX_VECTOR_DIMENSIONS)
        );

        let special = Value::vector([-0.0, f64::NEG_INFINITY, f64::INFINITY]);
        expect_true!(special.is_vector());
        let coords = special.as_vector_f64().unwrap();
        expect_eq!(coords.len(), 3);
        expect_eq!(coords[0].to_bits(), (-0.0_f64).to_bits());
        expect_eq!(coords[1], f64::NEG_INFINITY);
        expect_eq!(coords[2], f64::INFINITY);
    }

    #[gtest]
    fn non_vector_maps_and_none_value_type() {
        expect_false!(Value::default().is_vector());
        expect_that!(Value::default().as_vector_f64(), none());

        let regular_fields = HashMap::from([("a".to_string(), Value::integer(1))]);
        let regular_map = MapValue::from(regular_fields.clone());
        expect_eq!(
            regular_map.classify_vector(),
            VectorClassification::NotVectorMap(&regular_fields)
        );
        let regular = Value::map(regular_fields);
        expect_false!(regular.is_vector());
        expect_that!(regular.as_vector_f64(), none());

        let other_type =
            HashMap::from([(VECTOR_MAP_TYPE_KEY.to_string(), Value::string("__other__"))]);
        let other_map = MapValue::from(other_type.clone());
        expect_eq!(
            other_map.classify_vector(),
            VectorClassification::NotVectorMap(&other_type)
        );

        let non_string_type = HashMap::from([(VECTOR_MAP_TYPE_KEY.to_string(), Value::integer(1))]);
        let non_string_map = MapValue::from(non_string_type.clone());
        expect_eq!(
            non_string_map.classify_vector(),
            VectorClassification::NotVectorMap(&non_string_type)
        );
    }

    #[gtest]
    fn classifies_all_six_vector_format_errors_with_exact_messages() {
        let extraneous = HashMap::from([
            (
                VECTOR_MAP_TYPE_KEY.to_string(),
                Value::string(VECTOR_MAP_TYPE_SENTINEL),
            ),
            (
                VECTOR_MAP_VALUE_KEY.to_string(),
                Value::array(vec![Value::double(1.0)]),
            ),
            ("extra".to_string(), Value::integer(1)),
        ]);
        expect_eq!(
            MapValue::from(extraneous.clone()).classify_vector(),
            VectorClassification::Invalid(VectorFormatError::ExtraneousEntries)
        );
        expect_eq!(
            VectorFormatError::ExtraneousEntries.as_error_message(),
            "Vector value map has extraneous entries."
        );
        let extraneous_val = Value::map(extraneous);
        expect_false!(extraneous_val.is_vector());
        expect_that!(extraneous_val.as_vector_f64(), none());

        let missing_value = HashMap::from([(
            VECTOR_MAP_TYPE_KEY.to_string(),
            Value::string(VECTOR_MAP_TYPE_SENTINEL),
        )]);
        expect_eq!(
            MapValue::from(missing_value).classify_vector(),
            VectorClassification::Invalid(VectorFormatError::MissingValueArray)
        );

        let non_array_value = HashMap::from([
            (
                VECTOR_MAP_TYPE_KEY.to_string(),
                Value::string(VECTOR_MAP_TYPE_SENTINEL),
            ),
            (VECTOR_MAP_VALUE_KEY.to_string(), Value::double(1.0)),
        ]);
        expect_eq!(
            MapValue::from(non_array_value).classify_vector(),
            VectorClassification::Invalid(VectorFormatError::MissingValueArray)
        );
        expect_eq!(
            VectorFormatError::MissingValueArray.as_error_message(),
            "Vector value map is missing 'value' array."
        );

        let empty = HashMap::from([
            (
                VECTOR_MAP_TYPE_KEY.to_string(),
                Value::string(VECTOR_MAP_TYPE_SENTINEL),
            ),
            (VECTOR_MAP_VALUE_KEY.to_string(), Value::array(vec![])),
        ]);
        expect_eq!(
            MapValue::from(empty).classify_vector(),
            VectorClassification::Invalid(VectorFormatError::EmptyVector)
        );
        expect_eq!(
            VectorFormatError::EmptyVector.as_error_message(),
            "Cannot have a zero length vector."
        );

        let too_many = HashMap::from([
            (
                VECTOR_MAP_TYPE_KEY.to_string(),
                Value::string(VECTOR_MAP_TYPE_SENTINEL),
            ),
            (
                VECTOR_MAP_VALUE_KEY.to_string(),
                Value::array(vec![Value::double(0.0); MAX_VECTOR_DIMENSIONS + 1]),
            ),
        ]);
        expect_eq!(
            MapValue::from(too_many).classify_vector(),
            VectorClassification::Invalid(VectorFormatError::TooManyDimensions)
        );
        expect_eq!(
            VectorFormatError::TooManyDimensions.as_error_message(),
            "Vectors must be at most 2048 dimensions."
        );

        let non_double = HashMap::from([
            (
                VECTOR_MAP_TYPE_KEY.to_string(),
                Value::string(VECTOR_MAP_TYPE_SENTINEL),
            ),
            (
                VECTOR_MAP_VALUE_KEY.to_string(),
                Value::array(vec![Value::integer(1)]),
            ),
        ]);
        expect_eq!(
            MapValue::from(non_double).classify_vector(),
            VectorClassification::Invalid(VectorFormatError::NonDoubleElement)
        );
        expect_eq!(
            VectorFormatError::NonDoubleElement.as_error_message(),
            "Vector must only contain values of type 'double'"
        );

        let nan_elem = HashMap::from([
            (
                VECTOR_MAP_TYPE_KEY.to_string(),
                Value::string(VECTOR_MAP_TYPE_SENTINEL),
            ),
            (
                VECTOR_MAP_VALUE_KEY.to_string(),
                Value::array(vec![Value::double(1.0), Value::double(f64::NAN)]),
            ),
        ]);
        expect_eq!(
            MapValue::from(nan_elem).classify_vector(),
            VectorClassification::Invalid(VectorFormatError::NanElement)
        );
        expect_eq!(
            VectorFormatError::NanElement.as_error_message(),
            "Vector cannot contain NaN values."
        );
    }
}
