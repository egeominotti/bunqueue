use std::fmt;

use serde_core::de::{self, Deserializer, IgnoredAny, MapAccess, Visitor};
use serde_core::ser::{SerializeMap, Serializer};
use serde_core::{Deserialize, Serialize};

use crate::KeepJobs;

impl Serialize for KeepJobs {
    fn serialize<S: Serializer>(&self, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        match self {
            Self::Bool(flag) => serializer.serialize_bool(*flag),
            Self::Count(n) => serializer.serialize_i64(*n),
            Self::Policy { age, count, limit } => {
                let len = usize::from(age.is_some())
                    + usize::from(count.is_some())
                    + usize::from(limit.is_some());
                let mut map = serializer.serialize_map(Some(len))?;
                if let Some(seconds) = age {
                    map.serialize_entry("age", seconds)?;
                }
                if let Some(n) = count {
                    map.serialize_entry("count", n)?;
                }
                if let Some(n) = limit {
                    map.serialize_entry("limit", n)?;
                }
                map.end()
            }
        }
    }
}

impl<'de> Deserialize<'de> for KeepJobs {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
        struct KeepJobsVisitor;

        impl<'de> Visitor<'de> for KeepJobsVisitor {
            type Value = KeepJobs;

            fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
                formatter.write_str("a boolean, integer, or { age?, count?, limit? } object")
            }

            fn visit_bool<E: de::Error>(self, value: bool) -> std::result::Result<KeepJobs, E> {
                Ok(KeepJobs::Bool(value))
            }

            fn visit_i64<E: de::Error>(self, value: i64) -> std::result::Result<KeepJobs, E> {
                Ok(KeepJobs::Count(value))
            }

            fn visit_u64<E: de::Error>(self, value: u64) -> std::result::Result<KeepJobs, E> {
                i64::try_from(value)
                    .map(KeepJobs::Count)
                    .map_err(|_| de::Error::custom("keepJobs count out of range"))
            }

            fn visit_f64<E: de::Error>(self, value: f64) -> std::result::Result<KeepJobs, E> {
                if value.is_finite()
                    && value.fract() == 0.0
                    && value >= (i64::MIN as f64)
                    && value < (i64::MAX as f64)
                {
                    Ok(KeepJobs::Count(value as i64))
                } else {
                    Err(de::Error::custom("keepJobs count must be a safe integer"))
                }
            }

            fn visit_map<A: MapAccess<'de>>(
                self,
                mut map: A,
            ) -> std::result::Result<KeepJobs, A::Error> {
                let mut age: Option<f64> = None;
                let mut count: Option<i64> = None;
                let mut limit: Option<i64> = None;
                let mut seen_age = false;
                let mut seen_count = false;
                let mut seen_limit = false;

                while let Some(key) = map.next_key::<String>()? {
                    match key.as_str() {
                        "age" => {
                            if seen_age {
                                return Err(de::Error::duplicate_field("age"));
                            }
                            seen_age = true;
                            age = map.next_value()?;
                        }
                        "count" => {
                            if seen_count {
                                return Err(de::Error::duplicate_field("count"));
                            }
                            seen_count = true;
                            count = map.next_value()?;
                        }
                        "limit" => {
                            if seen_limit {
                                return Err(de::Error::duplicate_field("limit"));
                            }
                            seen_limit = true;
                            limit = map.next_value()?;
                        }
                        _ => {
                            let _ = map.next_value::<IgnoredAny>()?;
                        }
                    }
                }

                Ok(KeepJobs::Policy { age, count, limit })
            }
        }

        deserializer.deserialize_any(KeepJobsVisitor)
    }
}
