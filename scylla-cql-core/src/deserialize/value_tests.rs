use bytes::{BufMut, Bytes, BytesMut};
use std::assert_matches;
use uuid::Uuid;

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fmt::Debug;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};
use std::str::FromStr;
use std::sync::Arc;

use crate::deserialize::value::{TupleDeserializationErrorKind, TupleTypeCheckErrorKind};
use crate::deserialize::{DeserializationError, FrameSlice, TypeCheckError};
use crate::frame::response::result::NativeType::*;
use crate::frame::response::result::{CollectionType, ColumnType, NativeType, UserDefinedType};
use crate::serialize::CellWriter;
use crate::serialize::value::SerializeValue;
use crate::value::{
    Counter, CqlDate, CqlDecimal, CqlDecimalBorrowed, CqlDuration, CqlTime, CqlTimestamp,
    CqlTimeuuid, CqlValue, CqlVarint, CqlVarintBorrowed,
};

use super::{
    BuiltinDeserializationError, BuiltinDeserializationErrorKind, BuiltinTypeCheckError,
    BuiltinTypeCheckErrorKind, DeserializeValue, ListlikeIterator, MapDeserializationErrorKind,
    MapIterator, MapTypeCheckErrorKind, MaybeEmpty, SetOrListDeserializationErrorKind,
    SetOrListTypeCheckErrorKind, VectorDeserializationErrorKind, VectorIterator, collect_exact_vec,
    deser_error_replace_rust_name, mk_deser_err,
};

#[test]
fn test_deserialize_bytes() {
    const ORIGINAL_BYTES: &[u8] = &[1, 5, 2, 4, 3];

    let bytes = make_bytes(ORIGINAL_BYTES);

    let decoded_slice =
        deserialize::<&[u8]>(&ColumnType::Native(NativeType::Blob), &bytes).unwrap();
    let decoded_vec =
        deserialize::<Vec<u8>>(&ColumnType::Native(NativeType::Blob), &bytes).unwrap();
    let decoded_bytes =
        deserialize::<Bytes>(&ColumnType::Native(NativeType::Blob), &bytes).unwrap();

    assert_eq!(decoded_slice, ORIGINAL_BYTES);
    assert_eq!(decoded_vec, ORIGINAL_BYTES);
    assert_eq!(decoded_bytes, ORIGINAL_BYTES);

    // ser/de identity

    // Nonempty blob
    assert_ser_de_identity(
        &ColumnType::Native(NativeType::Blob),
        &ORIGINAL_BYTES,
        &mut Bytes::new(),
    );

    // Empty blob
    assert_ser_de_identity(
        &ColumnType::Native(NativeType::Blob),
        &(&[] as &[u8]),
        &mut Bytes::new(),
    );
}

#[test]
fn test_deserialize_vector() {
    // ser/de identity

    // native types

    assert_ser_de_identity(
        &ColumnType::Vector {
            typ: Box::new(ColumnType::Native(NativeType::Ascii)),
            dimensions: 3,
        },
        &vec!["ala", "ma", "kota"],
        &mut Bytes::new(),
    );
    assert_ser_de_identity(
        &ColumnType::Vector {
            typ: Box::new(ColumnType::Native(NativeType::Boolean)),
            dimensions: 2,
        },
        &vec![true, false],
        &mut Bytes::new(),
    );
    assert_ser_de_identity(
        &ColumnType::Vector {
            typ: Box::new(ColumnType::Native(NativeType::Blob)),
            dimensions: 2,
        },
        &vec![vec![1_u8, 2_u8], vec![3_u8, 4_u8]],
        &mut Bytes::new(),
    );
    // An element long enough for its length to take more than one byte.
    assert_ser_de_identity(
        &ColumnType::Vector {
            typ: Box::new(ColumnType::Native(NativeType::Blob)),
            dimensions: 2,
        },
        &vec![vec![7_u8; 300], vec![1_u8, 2_u8]],
        &mut Bytes::new(),
    );
    assert_ser_de_identity(
        &ColumnType::Vector {
            typ: Box::new(ColumnType::Native(NativeType::Counter)),
            dimensions: 2,
        },
        &vec![Counter(1234), Counter(5678)],
        &mut Bytes::new(),
    );
    assert_ser_de_identity(
        &ColumnType::Vector {
            typ: Box::new(ColumnType::Native(NativeType::Date)),
            dimensions: 2,
        },
        &vec![CqlDate(1234), CqlDate(5678)],
        &mut Bytes::new(),
    );
    assert_ser_de_identity(
        &ColumnType::Vector {
            typ: Box::new(ColumnType::Native(NativeType::Decimal)),
            dimensions: 2,
        },
        &vec![
            CqlDecimal::from_signed_be_bytes_slice_and_exponent(b"123", 42),
            CqlDecimal::from_signed_be_bytes_slice_and_exponent(b"123", 42),
        ],
        &mut Bytes::new(),
    );
    assert_ser_de_identity(
        &ColumnType::Vector {
            typ: Box::new(ColumnType::Native(NativeType::Double)),
            dimensions: 2,
        },
        &vec![0.1234, 0.5678],
        &mut Bytes::new(),
    );
    assert_ser_de_identity(
        &ColumnType::Vector {
            typ: Box::new(ColumnType::Native(NativeType::Duration)),
            dimensions: 2,
        },
        &vec![
            CqlDuration {
                months: 1,
                days: 2,
                nanoseconds: 3,
            },
            CqlDuration {
                months: 1,
                days: 2,
                nanoseconds: 3,
            },
        ],
        &mut Bytes::new(),
    );
    assert_ser_de_identity(
        &ColumnType::Vector {
            typ: Box::new(ColumnType::Native(NativeType::Float)),
            dimensions: 2,
        },
        &vec![0.1234_f32, 0.5678_f32],
        &mut Bytes::new(),
    );
    assert_ser_de_identity(
        &ColumnType::Vector {
            typ: Box::new(ColumnType::Native(NativeType::Int)),
            dimensions: 2,
        },
        &vec![1, 2],
        &mut Bytes::new(),
    );
    assert_ser_de_identity(
        &ColumnType::Vector {
            typ: Box::new(ColumnType::Native(NativeType::BigInt)),
            dimensions: 2,
        },
        &vec![1_i64, 2_i64],
        &mut Bytes::new(),
    );
    assert_ser_de_identity(
        &ColumnType::Vector {
            typ: Box::new(ColumnType::Native(NativeType::Text)),
            dimensions: 2,
        },
        &vec!["ala", "ma"],
        &mut Bytes::new(),
    );
    assert_ser_de_identity(
        &ColumnType::Vector {
            typ: Box::new(ColumnType::Native(NativeType::Timestamp)),
            dimensions: 2,
        },
        &vec![CqlTimestamp(1234), CqlTimestamp(5678)],
        &mut Bytes::new(),
    );
    assert_ser_de_identity(
        &ColumnType::Vector {
            typ: Box::new(ColumnType::Native(NativeType::Inet)),
            dimensions: 2,
        },
        &vec![
            IpAddr::V4(Ipv4Addr::BROADCAST),
            IpAddr::V6(Ipv6Addr::LOCALHOST),
        ],
        &mut Bytes::new(),
    );
    assert_ser_de_identity(
        &ColumnType::Vector {
            typ: Box::new(ColumnType::Native(NativeType::SmallInt)),
            dimensions: 2,
        },
        &vec![1_i16, 2_i16],
        &mut Bytes::new(),
    );
    assert_ser_de_identity(
        &ColumnType::Vector {
            typ: Box::new(ColumnType::Native(NativeType::TinyInt)),
            dimensions: 2,
        },
        &vec![1_i8, 2_i8],
        &mut Bytes::new(),
    );
    assert_ser_de_identity(
        &ColumnType::Vector {
            typ: Box::new(ColumnType::Native(NativeType::Time)),
            dimensions: 2,
        },
        &vec![CqlTime(1234), CqlTime(5678)],
        &mut Bytes::new(),
    );
    assert_ser_de_identity(
        &ColumnType::Vector {
            typ: Box::new(ColumnType::Native(NativeType::Timeuuid)),
            dimensions: 2,
        },
        &vec![CqlTimeuuid::from_u128(123), CqlTimeuuid::from_u128(456)],
        &mut Bytes::new(),
    );
    assert_ser_de_identity(
        &ColumnType::Vector {
            typ: Box::new(ColumnType::Native(NativeType::Uuid)),
            dimensions: 2,
        },
        &vec![Uuid::from_u128(123), Uuid::from_u128(456)],
        &mut Bytes::new(),
    );
    assert_ser_de_identity(
        &ColumnType::Vector {
            typ: Box::new(ColumnType::Native(NativeType::Varint)),
            dimensions: 2,
        },
        &vec![
            CqlVarint::from_signed_bytes_be(vec![1, 2]),
            CqlVarint::from_signed_bytes_be(vec![3, 4]),
        ],
        &mut Bytes::new(),
    );

    // collection types

    assert_ser_de_identity(
        &ColumnType::Vector {
            typ: Box::new(ColumnType::Collection {
                frozen: false,
                typ: CollectionType::List(Box::new(ColumnType::Native(NativeType::Int))),
            }),
            dimensions: 2,
        },
        &vec![vec![1, 2], vec![3, 4]],
        &mut Bytes::new(),
    );

    assert_ser_de_identity(
        &ColumnType::Vector {
            typ: Box::new(ColumnType::Collection {
                frozen: false,
                typ: CollectionType::Set(Box::new(ColumnType::Native(NativeType::Int))),
            }),
            dimensions: 2,
        },
        &vec![vec![1, 2], vec![3, 4]],
        &mut Bytes::new(),
    );
    assert_ser_de_identity(
        &ColumnType::Vector {
            typ: Box::new(ColumnType::Collection {
                frozen: false,
                typ: CollectionType::Map(
                    Box::new(ColumnType::Native(NativeType::Int)),
                    Box::new(ColumnType::Native(NativeType::Int)),
                ),
            }),
            dimensions: 2,
        },
        &vec![
            BTreeMap::from_iter(vec![(1, 2), (3, 4)]),
            BTreeMap::from_iter(vec![(5, 6), (7, 8)]),
        ],
        &mut Bytes::new(),
    );

    // tuple types

    assert_ser_de_identity(
        &ColumnType::Vector {
            typ: Box::new(ColumnType::Tuple(vec![
                ColumnType::Native(NativeType::Int),
                ColumnType::Native(NativeType::Int),
            ])),
            dimensions: 2,
        },
        &vec![(1, 2), (3, 4)],
        &mut Bytes::new(),
    );

    // nested vector

    assert_ser_de_identity(
        &ColumnType::Vector {
            typ: Box::new(ColumnType::Vector {
                typ: Box::new(ColumnType::Native(NativeType::Int)),
                dimensions: 2,
            }),
            dimensions: 2,
        },
        &vec![vec![1, 2], vec![3, 4]],
        &mut Bytes::new(),
    );

    assert_ser_de_identity(
        &ColumnType::Vector {
            typ: Box::new(ColumnType::Collection {
                frozen: false,
                typ: CollectionType::List(Box::new(ColumnType::Vector {
                    typ: Box::new(ColumnType::Native(NativeType::Int)),
                    dimensions: 2,
                })),
            }),
            dimensions: 2,
        },
        &vec![vec![vec![1, 2], vec![3, 4]], vec![vec![5, 6], vec![7, 8]]],
        &mut Bytes::new(),
    );

    //empty vector

    let vec: Vec<bool> = vec![];
    assert_ser_de_identity(
        &ColumnType::Vector {
            typ: Box::new(ColumnType::Native(NativeType::Boolean)),
            dimensions: 0,
        },
        &vec,
        &mut Bytes::new(),
    );

    // deserialize CqlValue

    let typ = ColumnType::Vector {
        typ: Box::new(ColumnType::Native(Int)),
        dimensions: 2,
    };
    let buf = make_bytes(&[0, 0, 0, 1, 0, 0, 0, 2]);
    let decoded_vec = deserialize::<CqlValue>(&typ, &buf).unwrap();
    assert_eq!(
        decoded_vec,
        CqlValue::Vector(vec![CqlValue::Int(1), CqlValue::Int(2)])
    );
}

// Currently asserts the WRONG behavior: empty trailing elements are read as null.
#[test]
fn test_deserialize_vector_empty_last_element() {
    let typ = ColumnType::Vector {
        typ: Box::new(ColumnType::Native(NativeType::Text)),
        dimensions: 2,
    };
    // vector<text, 2> = ["", ""]: each element is a zero vint length.
    let buf = make_bytes(&[0, 0]);
    // Should be [Some(""), Some("")].
    assert_eq!(
        deserialize::<Vec<Option<String>>>(&typ, &buf).unwrap(),
        vec![Some(String::new()), None]
    );
    // Should succeed.
    deserialize::<Vec<String>>(&typ, &buf).unwrap_err();

    // vector<int, 1> with no element bytes is truncated, not null.
    let typ = ColumnType::Vector {
        typ: Box::new(ColumnType::Native(Int)),
        dimensions: 1,
    };
    // Should fail.
    assert_eq!(
        deserialize::<Vec<Option<i32>>>(&typ, &make_bytes(&[])).unwrap(),
        vec![None]
    );
}

// Tests for VectorIterator::nth, covering both code paths:
//   - fast path: fixed-size element types (element_length = Some(n)), where nth skips
//     n * element_length bytes in one shot without deserializing skipped elements.
//   - slow path: variable-size element types (element_length = None), where nth falls back
//     to sequential iteration.
#[test]
#[expect(clippy::iter_nth_zero)]
fn test_vector_iterator_nth() {
    // --- Fast path: f32 elements (4 bytes each, element_length = Some(4)) ---
    {
        let typ = ColumnType::Vector {
            typ: Box::new(ColumnType::Native(NativeType::Float)),
            dimensions: 5,
        };
        // Serialize [1.0, 2.0, 3.0, 4.0, 5.0] so we can deserialize it with VectorIterator.
        let mut buf = Bytes::new();
        serialize_to_buf(&typ, &vec![1.0_f32, 2.0, 3.0, 4.0, 5.0], &mut buf);

        // nth(0) behaves like next(): returns the first element and advances by one.
        {
            let mut iter = deserialize::<VectorIterator<f32>>(&typ, &buf).unwrap();
            assert_eq!(iter.nth(0).transpose().unwrap(), Some(1.0_f32));
            assert_eq!(iter.len(), 4);
        }

        // nth(2) skips the first two elements (1.0, 2.0) and returns the third (3.0).
        {
            let mut iter = deserialize::<VectorIterator<f32>>(&typ, &buf).unwrap();
            assert_eq!(iter.nth(2).transpose().unwrap(), Some(3.0_f32));
            assert_eq!(iter.len(), 2);
        }

        // nth(4) returns the very last element and leaves the iterator empty.
        {
            let mut iter = deserialize::<VectorIterator<f32>>(&typ, &buf).unwrap();
            assert_eq!(iter.nth(4).transpose().unwrap(), Some(5.0_f32));
            assert_eq!(iter.len(), 0);
        }

        // nth(n) where n == remaining exhausts the iterator and returns None.
        {
            let mut iter = deserialize::<VectorIterator<f32>>(&typ, &buf).unwrap();
            assert_eq!(iter.nth(5).transpose().unwrap(), None);
            assert_eq!(iter.len(), 0);
        }

        // nth on an already-exhausted iterator returns None.
        {
            let mut iter = deserialize::<VectorIterator<f32>>(&typ, &buf).unwrap();
            let _ = iter.nth(5);
            assert_eq!(iter.nth(0).transpose().unwrap(), None);
        }

        // After nth(1) the remaining elements are accessible via next() in order.
        {
            let mut iter = deserialize::<VectorIterator<f32>>(&typ, &buf).unwrap();
            assert_eq!(iter.nth(1).transpose().unwrap(), Some(2.0_f32)); // skips 1.0, yields 2.0
            assert_eq!(iter.next().transpose().unwrap(), Some(3.0_f32));
            assert_eq!(iter.next().transpose().unwrap(), Some(4.0_f32));
            assert_eq!(iter.next().transpose().unwrap(), Some(5.0_f32));
            assert_eq!(iter.next().transpose().unwrap(), None);
        }

        // Two sequential nth calls advance through the vector correctly:
        // first nth(1) yields element at index 1 (2.0), then nth(1) on the remaining
        // [3.0, 4.0, 5.0] skips 3.0 and yields 4.0.
        {
            let mut iter = deserialize::<VectorIterator<f32>>(&typ, &buf).unwrap();
            assert_eq!(iter.nth(1).transpose().unwrap(), Some(2.0_f32));
            assert_eq!(iter.nth(1).transpose().unwrap(), Some(4.0_f32));
            assert_eq!(iter.len(), 1);
        }
    }

    // --- Slow path: &str elements (Text, variable length, element_length = None) ---
    {
        let typ = ColumnType::Vector {
            typ: Box::new(ColumnType::Native(NativeType::Text)),
            dimensions: 5,
        };
        let mut buf = Bytes::new();
        serialize_to_buf(
            &typ,
            &vec!["alice", "bob", "carol", "dave", "eve"],
            &mut buf,
        );

        // nth(0) returns the first element.
        {
            let mut iter = deserialize::<VectorIterator<&str>>(&typ, &buf).unwrap();
            assert_eq!(iter.nth(0).transpose().unwrap(), Some("alice"));
            assert_eq!(iter.len(), 4);
        }

        // nth(2) skips "alice" and "bob", returns "carol".
        {
            let mut iter = deserialize::<VectorIterator<&str>>(&typ, &buf).unwrap();
            assert_eq!(iter.nth(2).transpose().unwrap(), Some("carol"));
            assert_eq!(iter.len(), 2);
        }

        // nth(4) returns the last element and leaves the iterator empty.
        {
            let mut iter = deserialize::<VectorIterator<&str>>(&typ, &buf).unwrap();
            assert_eq!(iter.nth(4).transpose().unwrap(), Some("eve"));
            assert_eq!(iter.len(), 0);
        }

        // nth(n) where n == remaining returns None.
        {
            let mut iter = deserialize::<VectorIterator<&str>>(&typ, &buf).unwrap();
            assert_eq!(iter.nth(5).transpose().unwrap(), None);
            assert_eq!(iter.len(), 0);
        }

        // After nth(1) the remaining elements are accessible via next() in order.
        {
            let mut iter = deserialize::<VectorIterator<&str>>(&typ, &buf).unwrap();
            assert_eq!(iter.nth(1).transpose().unwrap(), Some("bob")); // skips "alice", yields "bob"
            assert_eq!(iter.next().transpose().unwrap(), Some("carol"));
            assert_eq!(iter.next().transpose().unwrap(), Some("dave"));
            assert_eq!(iter.next().transpose().unwrap(), Some("eve"));
            assert_eq!(iter.next().transpose().unwrap(), None);
        }

        // Two sequential nth calls: nth(1) yields "bob", then nth(1) on the remaining
        // ["carol", "dave", "eve"] skips "carol" and yields "dave".
        {
            let mut iter = deserialize::<VectorIterator<&str>>(&typ, &buf).unwrap();
            assert_eq!(iter.nth(1).transpose().unwrap(), Some("bob"));
            assert_eq!(iter.nth(1).transpose().unwrap(), Some("dave"));
            assert_eq!(iter.len(), 1);
        }
    }
}

#[test]
fn test_deserialize_ascii() {
    const ASCII_TEXT: &str = "The quick brown fox jumps over the lazy dog";

    let ascii = make_bytes(ASCII_TEXT.as_bytes());

    for typ in [
        ColumnType::Native(NativeType::Ascii),
        ColumnType::Native(NativeType::Text),
    ]
    .iter()
    {
        let decoded_str = deserialize::<&str>(typ, &ascii).unwrap();
        let decoded_string = deserialize::<String>(typ, &ascii).unwrap();

        assert_eq!(decoded_str, ASCII_TEXT);
        assert_eq!(decoded_string, ASCII_TEXT);

        // ser/de identity

        // Empty string
        assert_ser_de_identity(typ, &"", &mut Bytes::new());
        assert_ser_de_identity(typ, &"".to_owned(), &mut Bytes::new());

        // Nonempty string
        assert_ser_de_identity(typ, &ASCII_TEXT, &mut Bytes::new());
        assert_ser_de_identity(typ, &ASCII_TEXT.to_owned(), &mut Bytes::new());
    }
}

#[test]
fn test_deserialize_text() {
    const UNICODE_TEXT: &str = "Zażółć gęślą jaźń";

    let unicode = make_bytes(UNICODE_TEXT.as_bytes());

    // Should fail because it's not an ASCII string
    deserialize::<&str>(&ColumnType::Native(NativeType::Ascii), &unicode).unwrap_err();
    deserialize::<String>(&ColumnType::Native(NativeType::Ascii), &unicode).unwrap_err();

    let decoded_text_str =
        deserialize::<&str>(&ColumnType::Native(NativeType::Text), &unicode).unwrap();
    let decoded_text_string =
        deserialize::<String>(&ColumnType::Native(NativeType::Text), &unicode).unwrap();
    assert_eq!(decoded_text_str, UNICODE_TEXT);
    assert_eq!(decoded_text_string, UNICODE_TEXT);

    // ser/de identity

    assert_ser_de_identity(
        &ColumnType::Native(NativeType::Text),
        &UNICODE_TEXT,
        &mut Bytes::new(),
    );
    assert_ser_de_identity(
        &ColumnType::Native(NativeType::Text),
        &UNICODE_TEXT.to_owned(),
        &mut Bytes::new(),
    );
}

#[test]
fn test_integral() {
    let tinyint = make_bytes(&[0x01]);
    let decoded_tinyint =
        deserialize::<i8>(&ColumnType::Native(NativeType::TinyInt), &tinyint).unwrap();
    assert_eq!(decoded_tinyint, 0x01);

    let smallint = make_bytes(&[0x01, 0x02]);
    let decoded_smallint =
        deserialize::<i16>(&ColumnType::Native(NativeType::SmallInt), &smallint).unwrap();
    assert_eq!(decoded_smallint, 0x0102);

    let int = make_bytes(&[0x01, 0x02, 0x03, 0x04]);
    let decoded_int = deserialize::<i32>(&ColumnType::Native(NativeType::Int), &int).unwrap();
    assert_eq!(decoded_int, 0x01020304);

    let bigint = make_bytes(&[0x01, 0x02, 0x03, 0x04, 0x05, 0x06, 0x07, 0x08]);
    let decoded_bigint =
        deserialize::<i64>(&ColumnType::Native(NativeType::BigInt), &bigint).unwrap();
    assert_eq!(decoded_bigint, 0x0102030405060708);

    // ser/de identity
    assert_ser_de_identity(
        &ColumnType::Native(NativeType::TinyInt),
        &42_i8,
        &mut Bytes::new(),
    );
    assert_ser_de_identity(
        &ColumnType::Native(NativeType::SmallInt),
        &2137_i16,
        &mut Bytes::new(),
    );
    assert_ser_de_identity(
        &ColumnType::Native(NativeType::Int),
        &21372137_i32,
        &mut Bytes::new(),
    );
    assert_ser_de_identity(
        &ColumnType::Native(NativeType::BigInt),
        &0_i64,
        &mut Bytes::new(),
    );
}

#[test]
fn test_bool() {
    for boolean in [true, false] {
        let boolean_bytes = make_bytes(&[boolean as u8]);
        let decoded_bool =
            deserialize::<bool>(&ColumnType::Native(NativeType::Boolean), &boolean_bytes).unwrap();
        assert_eq!(decoded_bool, boolean);

        // ser/de identity
        assert_ser_de_identity(
            &ColumnType::Native(NativeType::Boolean),
            &boolean,
            &mut Bytes::new(),
        );
    }
}

#[test]
fn test_floating_point() {
    let float = make_bytes(&[63, 0, 0, 0]);
    let decoded_float = deserialize::<f32>(&ColumnType::Native(NativeType::Float), &float).unwrap();
    assert_eq!(decoded_float, 0.5);

    let double = make_bytes(&[64, 0, 0, 0, 0, 0, 0, 0]);
    let decoded_double =
        deserialize::<f64>(&ColumnType::Native(NativeType::Double), &double).unwrap();
    assert_eq!(decoded_double, 2.0);

    // ser/de identity
    assert_ser_de_identity(
        &ColumnType::Native(NativeType::Float),
        &21.37_f32,
        &mut Bytes::new(),
    );
    assert_ser_de_identity(
        &ColumnType::Native(NativeType::Double),
        &2137.2137_f64,
        &mut Bytes::new(),
    );
}

#[test]
fn test_varlen_numbers() {
    // varint
    assert_ser_de_identity(
        &ColumnType::Native(NativeType::Varint),
        &CqlVarint::from_signed_bytes_be_slice(b"Ala ma kota"),
        &mut Bytes::new(),
    );

    assert_ser_de_identity(
        &ColumnType::Native(NativeType::Varint),
        &CqlVarintBorrowed::from_signed_bytes_be_slice(b"Ala ma kota"),
        &mut Bytes::new(),
    );

    #[cfg(feature = "num-bigint-03")]
    assert_ser_de_identity(
        &ColumnType::Native(NativeType::Varint),
        &num_bigint_03::BigInt::from_signed_bytes_be(b"Kot ma Ale"),
        &mut Bytes::new(),
    );

    #[cfg(feature = "num-bigint-04")]
    assert_ser_de_identity(
        &ColumnType::Native(NativeType::Varint),
        &num_bigint_04::BigInt::from_signed_bytes_be(b"Kot ma Ale"),
        &mut Bytes::new(),
    );

    // decimal
    assert_ser_de_identity(
        &ColumnType::Native(NativeType::Decimal),
        &CqlDecimal::from_signed_be_bytes_slice_and_exponent(b"Ala ma kota", 42),
        &mut Bytes::new(),
    );

    assert_ser_de_identity(
        &ColumnType::Native(NativeType::Decimal),
        &CqlDecimalBorrowed::from_signed_be_bytes_slice_and_exponent(b"Ala ma kota", 42),
        &mut Bytes::new(),
    );

    #[cfg(feature = "bigdecimal-04")]
    assert_ser_de_identity(
        &ColumnType::Native(NativeType::Decimal),
        &bigdecimal_04::BigDecimal::new(
            bigdecimal_04::num_bigint::BigInt::from_signed_bytes_be(b"Ala ma kota"),
            42,
        ),
        &mut Bytes::new(),
    );
}

#[test]
fn test_date_time_types() {
    // duration
    assert_ser_de_identity(
        &ColumnType::Native(NativeType::Duration),
        &CqlDuration {
            months: 21,
            days: 37,
            nanoseconds: 42,
        },
        &mut Bytes::new(),
    );

    // date
    assert_ser_de_identity(
        &ColumnType::Native(NativeType::Date),
        &CqlDate(0xbeaf),
        &mut Bytes::new(),
    );

    #[cfg(feature = "chrono-04")]
    assert_ser_de_identity(
        &ColumnType::Native(NativeType::Date),
        &chrono_04::NaiveDate::from_yo_opt(1999, 99).unwrap(),
        &mut Bytes::new(),
    );

    #[cfg(feature = "time-03")]
    assert_ser_de_identity(
        &ColumnType::Native(NativeType::Date),
        &time_03::Date::from_ordinal_date(1999, 99).unwrap(),
        &mut Bytes::new(),
    );

    // time
    assert_ser_de_identity(
        &ColumnType::Native(NativeType::Time),
        &CqlTime(0xdeed),
        &mut Bytes::new(),
    );

    #[cfg(feature = "chrono-04")]
    assert_ser_de_identity(
        &ColumnType::Native(NativeType::Time),
        &chrono_04::NaiveTime::from_hms_micro_opt(21, 37, 21, 37).unwrap(),
        &mut Bytes::new(),
    );

    #[cfg(feature = "time-03")]
    assert_ser_de_identity(
        &ColumnType::Native(NativeType::Time),
        &time_03::Time::from_hms_micro(21, 37, 21, 37).unwrap(),
        &mut Bytes::new(),
    );

    // timestamp
    assert_ser_de_identity(
        &ColumnType::Native(NativeType::Timestamp),
        &CqlTimestamp(0xceed),
        &mut Bytes::new(),
    );

    #[cfg(feature = "chrono-04")]
    assert_ser_de_identity(
        &ColumnType::Native(NativeType::Timestamp),
        &chrono_04::DateTime::<chrono_04::Utc>::from_timestamp_millis(0xdead_cafe_deaf).unwrap(),
        &mut Bytes::new(),
    );

    #[cfg(feature = "time-03")]
    assert_ser_de_identity(
        &ColumnType::Native(NativeType::Timestamp),
        &time_03::OffsetDateTime::from_unix_timestamp(0xdead_cafe).unwrap(),
        &mut Bytes::new(),
    );
}

#[test]
fn test_inet() {
    assert_ser_de_identity(
        &ColumnType::Native(NativeType::Inet),
        &IpAddr::V4(Ipv4Addr::BROADCAST),
        &mut Bytes::new(),
    );

    assert_ser_de_identity(
        &ColumnType::Native(NativeType::Inet),
        &IpAddr::V6(Ipv6Addr::LOCALHOST),
        &mut Bytes::new(),
    );
}

#[test]
fn test_uuid() {
    assert_ser_de_identity(
        &ColumnType::Native(NativeType::Uuid),
        &Uuid::from_u128(0xdead_cafe_deaf_feed_beaf_bead),
        &mut Bytes::new(),
    );

    assert_ser_de_identity(
        &ColumnType::Native(NativeType::Timeuuid),
        &CqlTimeuuid::from_u128(0xdead_cafe_deaf_feed_beaf_bead),
        &mut Bytes::new(),
    );
}

#[test]
fn test_null_and_empty() {
    // non-nullable emptiable deserialization, non-empty value
    let int = make_bytes(&[21, 37, 0, 0]);
    let decoded_int =
        deserialize::<MaybeEmpty<i32>>(&ColumnType::Native(NativeType::Int), &int).unwrap();
    assert_eq!(decoded_int, MaybeEmpty::Value((21 << 24) + (37 << 16)));

    // non-nullable emptiable deserialization, empty value
    let int = make_bytes(&[]);
    let decoded_int =
        deserialize::<MaybeEmpty<i32>>(&ColumnType::Native(NativeType::Int), &int).unwrap();
    assert_eq!(decoded_int, MaybeEmpty::Empty);

    // nullable non-emptiable deserialization, non-null value
    let int = make_bytes(&[21, 37, 0, 0]);
    let decoded_int =
        deserialize::<Option<i32>>(&ColumnType::Native(NativeType::Int), &int).unwrap();
    assert_eq!(decoded_int, Some((21 << 24) + (37 << 16)));

    // nullable non-emptiable deserialization, null value
    let int = make_null();
    let decoded_int =
        deserialize::<Option<i32>>(&ColumnType::Native(NativeType::Int), &int).unwrap();
    assert_eq!(decoded_int, None);

    // nullable emptiable deserialization, non-null non-empty value
    let int = make_bytes(&[]);
    let decoded_int =
        deserialize::<Option<MaybeEmpty<i32>>>(&ColumnType::Native(NativeType::Int), &int).unwrap();
    assert_eq!(decoded_int, Some(MaybeEmpty::Empty));

    // ser/de identity
    assert_ser_de_identity(
        &ColumnType::Native(NativeType::Int),
        &Some(12321_i32),
        &mut Bytes::new(),
    );
    assert_ser_de_identity(
        &ColumnType::Native(NativeType::Double),
        &None::<f64>,
        &mut Bytes::new(),
    );
    assert_ser_de_identity(
        &ColumnType::Collection {
            frozen: true, // Regression test case for frozen=true (#1499).
            typ: CollectionType::Set(Box::new(ColumnType::Native(NativeType::Ascii))),
        },
        &None::<Vec<&str>>,
        &mut Bytes::new(),
    );
}

#[test]
fn test_maybe_empty() {
    let empty = make_bytes(&[]);
    let decoded_empty =
        deserialize::<MaybeEmpty<i8>>(&ColumnType::Native(NativeType::TinyInt), &empty).unwrap();
    assert_eq!(decoded_empty, MaybeEmpty::Empty);

    let non_empty = make_bytes(&[0x01]);
    let decoded_non_empty =
        deserialize::<MaybeEmpty<i8>>(&ColumnType::Native(NativeType::TinyInt), &non_empty)
            .unwrap();
    assert_eq!(decoded_non_empty, MaybeEmpty::Value(0x01));
}

#[test]
fn test_cql_value() {
    assert_ser_de_identity(
        &ColumnType::Native(NativeType::Counter),
        &CqlValue::Counter(Counter(765)),
        &mut Bytes::new(),
    );

    assert_ser_de_identity(
        &ColumnType::Native(NativeType::Timestamp),
        &CqlValue::Timestamp(CqlTimestamp(2136)),
        &mut Bytes::new(),
    );

    assert_ser_de_identity(
        &ColumnType::Native(NativeType::Boolean),
        &CqlValue::Empty,
        &mut Bytes::new(),
    );

    assert_ser_de_identity(
        &ColumnType::Native(NativeType::Text),
        &CqlValue::Text("kremówki".to_owned()),
        &mut Bytes::new(),
    );
    assert_ser_de_identity(
        &ColumnType::Native(NativeType::Ascii),
        &CqlValue::Ascii("kremowy".to_owned()),
        &mut Bytes::new(),
    );

    assert_ser_de_identity(
        &ColumnType::Collection {
            frozen: false,
            typ: CollectionType::Set(Box::new(ColumnType::Native(NativeType::Text))),
        },
        &CqlValue::Set(vec![CqlValue::Text("Ala ma kota".to_owned())]),
        &mut Bytes::new(),
    );
}

#[test]
fn test_list_and_set() {
    let mut collection_contents = BytesMut::new();
    collection_contents.put_i32(3);
    append_bytes(&mut collection_contents, "quick".as_bytes());
    append_bytes(&mut collection_contents, "brown".as_bytes());
    append_bytes(&mut collection_contents, "fox".as_bytes());

    let collection = make_bytes(&collection_contents);

    let list_typ = ColumnType::Collection {
        frozen: false,
        typ: CollectionType::List(Box::new(ColumnType::Native(NativeType::Ascii))),
    };
    let set_typ = ColumnType::Collection {
        frozen: false,
        typ: CollectionType::Set(Box::new(ColumnType::Native(NativeType::Ascii))),
    };

    // iterator
    let mut iter = deserialize::<ListlikeIterator<&str>>(&list_typ, &collection).unwrap();
    assert_eq!(iter.next().transpose().unwrap(), Some("quick"));
    assert_eq!(iter.next().transpose().unwrap(), Some("brown"));
    assert_eq!(iter.next().transpose().unwrap(), Some("fox"));
    assert_eq!(iter.next().transpose().unwrap(), None);

    let expected_vec_str = vec!["quick", "brown", "fox"];
    let expected_vec_string = vec!["quick".to_string(), "brown".to_string(), "fox".to_string()];

    // list
    let decoded_vec_str = deserialize::<Vec<&str>>(&list_typ, &collection).unwrap();
    let decoded_vec_string = deserialize::<Vec<String>>(&list_typ, &collection).unwrap();
    assert_eq!(decoded_vec_str, expected_vec_str);
    assert_eq!(decoded_vec_string, expected_vec_string);

    // hash set
    let decoded_hash_str = deserialize::<HashSet<&str>>(&set_typ, &collection).unwrap();
    let decoded_hash_string = deserialize::<HashSet<String>>(&set_typ, &collection).unwrap();
    assert_eq!(
        decoded_hash_str,
        expected_vec_str.clone().into_iter().collect(),
    );
    assert_eq!(
        decoded_hash_string,
        expected_vec_string.clone().into_iter().collect(),
    );

    // btree set
    let decoded_btree_str = deserialize::<BTreeSet<&str>>(&set_typ, &collection).unwrap();
    let decoded_btree_string = deserialize::<BTreeSet<String>>(&set_typ, &collection).unwrap();
    assert_eq!(
        decoded_btree_str,
        expected_vec_str.clone().into_iter().collect(),
    );
    assert_eq!(
        decoded_btree_string,
        expected_vec_string.into_iter().collect(),
    );

    // Null collections are interpreted as empty collections, to retain convenience:
    // when an empty collection is sent to the DB, the DB nullifies the column instead.
    {
        let list_typ = ColumnType::Collection {
            frozen: false,
            typ: CollectionType::List(Box::new(ColumnType::Native(NativeType::BigInt))),
        };
        let set_typ = ColumnType::Collection {
            frozen: false,
            typ: CollectionType::Set(Box::new(ColumnType::Native(NativeType::BigInt))),
        };
        type CollTyp = i64;

        fn check<'frame, 'metadata, Collection: DeserializeValue<'frame, 'metadata>>(
            typ: &'metadata ColumnType<'metadata>,
        ) {
            <Collection as DeserializeValue<'_, '_>>::type_check(typ).unwrap();
            <Collection as DeserializeValue<'_, '_>>::deserialize(typ, None).unwrap();
        }

        check::<Vec<CollTyp>>(&list_typ);
        check::<Vec<CollTyp>>(&set_typ);
        check::<HashSet<CollTyp>>(&set_typ);
        check::<BTreeSet<CollTyp>>(&set_typ);
    }

    // ser/de identity
    assert_ser_de_identity(&list_typ, &vec!["qwik"], &mut Bytes::new());
    assert_ser_de_identity(&set_typ, &vec!["qwik"], &mut Bytes::new());
    assert_ser_de_identity(
        &set_typ,
        &HashSet::<&str, std::collections::hash_map::RandomState>::from_iter(["qwik"]),
        &mut Bytes::new(),
    );
    assert_ser_de_identity(
        &set_typ,
        &BTreeSet::<&str>::from_iter(["qwik"]),
        &mut Bytes::new(),
    );
}

#[test]
fn test_map() {
    let mut collection_contents = BytesMut::new();
    collection_contents.put_i32(3);
    append_bytes(&mut collection_contents, &1i32.to_be_bytes());
    append_bytes(&mut collection_contents, "quick".as_bytes());
    append_bytes(&mut collection_contents, &2i32.to_be_bytes());
    append_bytes(&mut collection_contents, "brown".as_bytes());
    append_bytes(&mut collection_contents, &3i32.to_be_bytes());
    append_bytes(&mut collection_contents, "fox".as_bytes());

    let collection = make_bytes(&collection_contents);

    let typ = ColumnType::Collection {
        frozen: false,
        typ: CollectionType::Map(
            Box::new(ColumnType::Native(NativeType::Int)),
            Box::new(ColumnType::Native(NativeType::Ascii)),
        ),
    };

    // iterator
    let mut iter = deserialize::<MapIterator<i32, &str>>(&typ, &collection).unwrap();
    assert_eq!(iter.next().transpose().unwrap(), Some((1, "quick")));
    assert_eq!(iter.next().transpose().unwrap(), Some((2, "brown")));
    assert_eq!(iter.next().transpose().unwrap(), Some((3, "fox")));
    assert_eq!(iter.next().transpose().unwrap(), None);

    let expected_str = vec![(1, "quick"), (2, "brown"), (3, "fox")];
    let expected_string = vec![
        (1, "quick".to_string()),
        (2, "brown".to_string()),
        (3, "fox".to_string()),
    ];

    // hash set
    let decoded_hash_str = deserialize::<HashMap<i32, &str>>(&typ, &collection).unwrap();
    let decoded_hash_string = deserialize::<HashMap<i32, String>>(&typ, &collection).unwrap();
    assert_eq!(decoded_hash_str, expected_str.clone().into_iter().collect());
    assert_eq!(
        decoded_hash_string,
        expected_string.clone().into_iter().collect(),
    );

    // btree set
    let decoded_btree_str = deserialize::<BTreeMap<i32, &str>>(&typ, &collection).unwrap();
    let decoded_btree_string = deserialize::<BTreeMap<i32, String>>(&typ, &collection).unwrap();
    assert_eq!(
        decoded_btree_str,
        expected_str.clone().into_iter().collect(),
    );
    assert_eq!(decoded_btree_string, expected_string.into_iter().collect());

    // Null collections are interpreted as empty collections, to retain convenience:
    // when an empty collection is sent to the DB, the DB nullifies the column instead.
    {
        let map_typ = ColumnType::Collection {
            frozen: false,
            typ: CollectionType::Map(
                Box::new(ColumnType::Native(NativeType::BigInt)),
                Box::new(ColumnType::Native(NativeType::Ascii)),
            ),
        };
        type KeyTyp = i64;
        type ValueTyp<'s> = &'s str;

        fn check<'frame, 'metadata, Collection: DeserializeValue<'frame, 'metadata>>(
            typ: &'metadata ColumnType<'metadata>,
        ) {
            <Collection as DeserializeValue<'_, '_>>::type_check(typ).unwrap();
            <Collection as DeserializeValue<'_, '_>>::deserialize(typ, None).unwrap();
        }

        check::<HashMap<KeyTyp, ValueTyp>>(&map_typ);
        check::<BTreeMap<KeyTyp, ValueTyp>>(&map_typ);
    }

    // ser/de identity
    assert_ser_de_identity(
        &typ,
        &HashMap::<i32, &str, std::collections::hash_map::RandomState>::from_iter([(-42, "qwik")]),
        &mut Bytes::new(),
    );
    assert_ser_de_identity(
        &typ,
        &BTreeMap::<i32, &str>::from_iter([(-42, "qwik")]),
        &mut Bytes::new(),
    );
}

/// Decoding a vector's fixed-size elements in bulk must behave exactly like
/// decoding them one by one, including which error a truncated frame produces.
#[test]
fn test_vector_bulk_decoding_matches_element_by_element() {
    let typ = ColumnType::Vector {
        typ: Box::new(ColumnType::Native(NativeType::Int)),
        dimensions: 4,
    };
    let full: Vec<u8> = (0..4i32).flat_map(|i| i.to_be_bytes()).collect();

    // Every truncation, including ones that cut an element in half.
    for len in 0..=full.len() {
        let bytes = make_bytes(&full[..len]);
        let mut frame_slice = FrameSlice::new(&bytes);
        let cell = frame_slice.read_cql_bytes().unwrap();

        let bulk = <Vec<i32> as DeserializeValue>::deserialize(&typ, cell);
        let elementwise =
            collect_exact_vec(VectorIterator::<i32>::deserialize(&typ, cell).unwrap())
                .map_err(deser_error_replace_rust_name::<Vec<i32>>);

        match (bulk, elementwise) {
            (Ok(bulk), Ok(elementwise)) => assert_eq!(bulk, elementwise, "at length {len}"),
            (Err(bulk), Err(elementwise)) => assert_eq!(
                format!("{bulk:?}"),
                format!("{elementwise:?}"),
                "at length {len}"
            ),
            (bulk, elementwise) => {
                panic!("at length {len}: {bulk:?} does not match {elementwise:?}")
            }
        }
    }
}

#[test]
fn test_vector_elem_deser_errors() {
    // Blob and text elements share the wire format, so this is a vector<text>
    // whose element is not valid UTF-8.
    let ser_typ = ColumnType::Vector {
        typ: Box::new(ColumnType::Native(NativeType::Blob)),
        dimensions: 1,
    };
    let bytes = serialize(&ser_typ, &vec![vec![0xff_u8]]);
    let deser_typ = ColumnType::Vector {
        typ: Box::new(ColumnType::Native(NativeType::Text)),
        dimensions: 1,
    };

    fn verify_elem_deser_err<T>(err: &BuiltinDeserializationError, deser_typ: &ColumnType) {
        assert_eq!(err.rust_name, std::any::type_name::<T>());
        assert_eq!(err.cql_type, *deser_typ);
        let BuiltinDeserializationErrorKind::VectorError(
            VectorDeserializationErrorKind::ElementDeserializationFailed(err),
        ) = &err.kind
        else {
            panic!("unexpected error kind: {}", err.kind)
        };
        let err = get_deser_err_inner(err);
        assert_eq!(err.rust_name, std::any::type_name::<&str>());
        assert_eq!(err.cql_type, ColumnType::Native(NativeType::Text));
        assert_matches!(err.kind, BuiltinDeserializationErrorKind::InvalidUtf8(_));
    }

    let err = deserialize::<Vec<&str>>(&deser_typ, &bytes).unwrap_err();
    verify_elem_deser_err::<Vec<&str>>(get_deser_err(&err), &deser_typ);

    let mut iterator = deserialize::<VectorIterator<&str>>(&deser_typ, &bytes).unwrap();
    let err = iterator.next().unwrap().unwrap_err();
    verify_elem_deser_err::<VectorIterator<&str>>(get_deser_err_inner(&err), &deser_typ);
}

/// Collections must be allocated once, with the exact capacity, rather than
/// grown from empty - which is what `collect::<Result<_, _>>()` does.
#[test]
fn test_collections_are_allocated_once() {
    const LEN: usize = 100;
    let values: Vec<i32> = (0..LEN as i32).collect();

    let list_typ = ColumnType::Collection {
        frozen: false,
        typ: CollectionType::List(Box::new(ColumnType::Native(NativeType::Int))),
    };
    let list = serialize(&list_typ, &values);
    let deserialized = deserialize::<Vec<i32>>(&list_typ, &list).unwrap();
    assert_eq!(deserialized.len(), LEN);
    assert_eq!(deserialized.capacity(), LEN);

    let vector_typ = ColumnType::Vector {
        typ: Box::new(ColumnType::Native(NativeType::Int)),
        dimensions: LEN as u16,
    };
    let vector = serialize(&vector_typ, &values);
    let deserialized = deserialize::<Vec<i32>>(&vector_typ, &vector).unwrap();
    assert_eq!(deserialized.len(), LEN);
    assert_eq!(deserialized.capacity(), LEN);

    // `CqlValue` builds its collections itself, rather than through the impls
    // exercised above.
    let map_typ = ColumnType::Collection {
        frozen: false,
        typ: CollectionType::Map(
            Box::new(ColumnType::Native(NativeType::Int)),
            Box::new(ColumnType::Native(NativeType::BigInt)),
        ),
    };
    let map_values: BTreeMap<i32, i64> = (0..LEN as i32).map(|i| (i, i64::from(i))).collect();
    let map = serialize(&map_typ, &map_values);

    let CqlValue::Vector(deserialized) = deserialize::<CqlValue>(&vector_typ, &vector).unwrap()
    else {
        panic!("expected a vector");
    };
    assert_eq!(deserialized.len(), LEN);
    assert_eq!(deserialized.capacity(), LEN);

    let CqlValue::Map(deserialized) = deserialize::<CqlValue>(&map_typ, &map).unwrap() else {
        panic!("expected a map");
    };
    assert_eq!(deserialized.len(), LEN);
    assert_eq!(deserialized.capacity(), LEN);
}

#[test]
fn test_tuples() {
    let mut tuple_contents = BytesMut::new();
    append_bytes(&mut tuple_contents, &42i32.to_be_bytes());
    append_bytes(&mut tuple_contents, "foo".as_bytes());
    append_null(&mut tuple_contents);

    let tuple = make_bytes(&tuple_contents);

    let typ = ColumnType::Tuple(vec![
        ColumnType::Native(NativeType::Int),
        ColumnType::Native(NativeType::Ascii),
        ColumnType::Native(NativeType::Uuid),
    ]);

    let tup = deserialize::<(i32, &str, Option<Uuid>)>(&typ, &tuple).unwrap();
    assert_eq!(tup, (42, "foo", None));

    // ser/de identity

    // () does not implement SerializeValue, yet it does implement DeserializeValue.
    // assert_ser_de_identity(&ColumnType::Tuple(vec![]), &(), &mut Bytes::new());

    // nonempty, varied tuple
    assert_ser_de_identity(
        &ColumnType::Tuple(vec![
            ColumnType::Collection {
                frozen: false,
                typ: CollectionType::List(Box::new(ColumnType::Native(NativeType::Boolean))),
            },
            ColumnType::Native(NativeType::BigInt),
            ColumnType::Native(NativeType::Uuid),
            ColumnType::Native(NativeType::Inet),
        ]),
        &(
            vec![true, false, true],
            42_i64,
            Uuid::from_u128(0xdead_cafe_deaf_feed_beaf_bead),
            IpAddr::V6(Ipv6Addr::new(0xa, 0xb, 0xc, 0xd, 0xe, 0xf, 0x10, 0x11)),
        ),
        &mut Bytes::new(),
    );

    // nested tuples
    assert_ser_de_identity(
        &ColumnType::Tuple(vec![ColumnType::Tuple(vec![ColumnType::Tuple(vec![
            ColumnType::Native(NativeType::Text),
        ])])]),
        &((("",),),),
        &mut Bytes::new(),
    );
}

#[test]
fn test_box() {
    {
        let int = make_bytes(&[0x01, 0x02, 0x03, 0x04]);
        let decoded_int: Box<i32> =
            deserialize::<Box<i32>>(&ColumnType::Native(NativeType::Int), &int).unwrap();
        assert_eq!(*decoded_int, 0x01020304);
    }

    {
        let text_bytes = make_bytes(b"abcd");
        let decoded_int: Box<str> =
            deserialize::<Box<str>>(&ColumnType::Native(NativeType::Text), &text_bytes).unwrap();
        assert_eq!(&*decoded_int, "abcd");
    }
}

#[test]
fn test_arc() {
    {
        let int = make_bytes(&[0x01, 0x02, 0x03, 0x04]);
        let decoded_int: Arc<i32> =
            deserialize::<Arc<i32>>(&ColumnType::Native(NativeType::Int), &int).unwrap();
        assert_eq!(*decoded_int, 0x01020304);
    }

    {
        let text_bytes = make_bytes(b"abcd");
        let decoded_int: Arc<str> =
            deserialize::<Arc<str>>(&ColumnType::Native(NativeType::Text), &text_bytes).unwrap();
        assert_eq!(&*decoded_int, "abcd");
    }
}

#[test]
fn test_cow() {
    {
        let text_bytes = make_bytes(b"abcd");
        let decoded_str: Cow<str> =
            deserialize::<Cow<str>>(&ColumnType::Native(NativeType::Text), &text_bytes).unwrap();
        assert_eq!(&*decoded_str, "abcd");
    }
}

#[test]
fn test_custom_type_parser() {
    #[derive(Default, Debug, PartialEq, Eq)]
    struct SwappedPair<A, B>(B, A);
    impl<'frame, 'metadata, A, B> DeserializeValue<'frame, 'metadata> for SwappedPair<A, B>
    where
        A: DeserializeValue<'frame, 'metadata>,
        B: DeserializeValue<'frame, 'metadata>,
    {
        fn type_check(typ: &ColumnType) -> Result<(), TypeCheckError> {
            <(B, A) as DeserializeValue<'frame, 'metadata>>::type_check(typ)
        }

        fn deserialize(
            typ: &'metadata ColumnType<'metadata>,
            v: Option<FrameSlice<'frame>>,
        ) -> Result<Self, DeserializationError> {
            <(B, A) as DeserializeValue<'frame, 'metadata>>::deserialize(typ, v)
                .map(|(b, a)| Self(b, a))
        }
    }

    let mut tuple_contents = BytesMut::new();
    append_bytes(&mut tuple_contents, "foo".as_bytes());
    append_bytes(&mut tuple_contents, &42i32.to_be_bytes());
    let tuple = make_bytes(&tuple_contents);

    let typ = ColumnType::Tuple(vec![
        ColumnType::Native(NativeType::Ascii),
        ColumnType::Native(NativeType::Int),
    ]);

    let tup = deserialize::<SwappedPair<i32, &str>>(&typ, &tuple).unwrap();
    assert_eq!(tup, SwappedPair("foo", 42));
}

/// Test-only error type that keeps TypeCheckError and DeserializationError
/// as separate variants, avoiding the need to wrap TypeCheckError into
/// DeserializationError.
#[derive(Debug)]
enum TestDeserializeError {
    TypeCheck(TypeCheckError),
    Deserialization(DeserializationError),
}

fn deserialize<'frame, 'metadata, T>(
    typ: &'metadata ColumnType<'metadata>,
    bytes: &'frame Bytes,
) -> Result<T, TestDeserializeError>
where
    T: DeserializeValue<'frame, 'metadata>,
{
    <T as DeserializeValue<'frame, 'metadata>>::type_check(typ)
        .map_err(TestDeserializeError::TypeCheck)?;
    let mut frame_slice = FrameSlice::new(bytes);
    let value = frame_slice.read_cql_bytes().map_err(|err| {
        TestDeserializeError::Deserialization(mk_deser_err::<T>(
            typ,
            BuiltinDeserializationErrorKind::RawCqlBytesReadError(err),
        ))
    })?;
    <T as DeserializeValue<'frame, 'metadata>>::deserialize(typ, value)
        .map_err(TestDeserializeError::Deserialization)
}

fn make_bytes(cell: &[u8]) -> Bytes {
    let mut b = BytesMut::new();
    append_bytes(&mut b, cell);
    b.freeze()
}

/// Asserts that two deserialization paths (direct and via CQL intermediate type)
/// both produce the same expected result.
#[cfg(any(feature = "chrono-04", feature = "time-03"))]
fn assert_conversion<T: PartialEq + std::fmt::Debug>(
    raw_bytes: &[u8],
    direct: impl Fn(&Bytes) -> Option<T>,
    via_cql: impl Fn(&Bytes) -> Option<T>,
    expected: Option<T>,
) {
    let bytes = make_bytes(raw_bytes);
    assert_eq!(
        direct(&bytes),
        expected,
        "direct deserialization mismatch for raw bytes: {:?}",
        raw_bytes
    );
    assert_eq!(
        via_cql(&bytes),
        expected,
        "deserialization via CQL type mismatch for raw bytes: {:?}",
        raw_bytes
    );
}

fn serialize(typ: &ColumnType, value: &dyn SerializeValue) -> Bytes {
    let mut bytes = Bytes::new();
    serialize_to_buf(typ, value, &mut bytes);
    bytes
}

fn serialize_to_buf(typ: &ColumnType, value: &dyn SerializeValue, buf: &mut Bytes) {
    let mut v = Vec::new();
    let writer = CellWriter::new(&mut v);
    value.serialize(typ, writer).unwrap();
    *buf = v.into();
}

fn append_bytes(b: &mut impl BufMut, cell: &[u8]) {
    b.put_i32(cell.len() as i32);
    b.put_slice(cell);
}

fn make_null() -> Bytes {
    let mut b = BytesMut::new();
    append_null(&mut b);
    b.freeze()
}

fn append_null(b: &mut impl BufMut) {
    b.put_i32(-1);
}

fn assert_ser_de_identity<'f, T: SerializeValue + DeserializeValue<'f, 'f> + PartialEq + Debug>(
    typ: &'f ColumnType,
    v: &'f T,
    buf: &'f mut Bytes, // `buf` must be passed as a reference from outside, because otherwise
                        // we cannot specify the lifetime for DeserializeValue.
) {
    serialize_to_buf(typ, v, buf);
    let deserialized = deserialize::<T>(typ, buf).unwrap();
    assert_eq!(&deserialized, v);
}

/* Errors checks */

#[track_caller]
pub(crate) fn get_typeck_err_inner(err: &TypeCheckError) -> &BuiltinTypeCheckError {
    match err.downcast_ref() {
        Some(err) => err,
        None => panic!("not a BuiltinTypeCheckError: {err:?}"),
    }
}

#[track_caller]
fn get_typeck_err(err: &TestDeserializeError) -> &BuiltinTypeCheckError {
    match err {
        TestDeserializeError::TypeCheck(err) => get_typeck_err_inner(err),
        other => panic!("expected TypeCheck error, got: {other:?}"),
    }
}

#[track_caller]
pub(crate) fn get_deser_err_inner(err: &DeserializationError) -> &BuiltinDeserializationError {
    match err.downcast_ref() {
        Some(err) => err,
        None => panic!("not a BuiltinDeserializationError: {err:?}"),
    }
}

#[track_caller]
fn get_deser_err(err: &TestDeserializeError) -> &BuiltinDeserializationError {
    match err {
        TestDeserializeError::Deserialization(err) => get_deser_err_inner(err),
        other => panic!("expected Deserialization error, got: {other:?}"),
    }
}

macro_rules! assert_given_error {
    ($get_err:expr, $bytes:expr, $DestT:ty, $cql_typ:expr, $kind:pat) => {
        let cql_typ = $cql_typ.clone();
        let err = deserialize::<$DestT>(&cql_typ, $bytes).unwrap_err();
        let err = $get_err(&err);
        assert_eq!(err.rust_name, std::any::type_name::<$DestT>());
        assert_eq!(err.cql_type, cql_typ);
        std::assert_matches!(err.kind, $kind);
    };
}

macro_rules! assert_type_check_error {
    ($bytes:expr, $DestT:ty, $cql_typ:expr, $kind:pat) => {
        assert_given_error!(get_typeck_err, $bytes, $DestT, $cql_typ, $kind);
    };
}

macro_rules! assert_deser_error {
    ($bytes:expr, $DestT:ty, $cql_typ:expr, $kind:pat) => {
        assert_given_error!(get_deser_err, $bytes, $DestT, $cql_typ, $kind);
    };
}

#[test]
fn test_native_errors() {
    // Simple type mismatch
    {
        let v = 123_i32;
        let bytes = serialize(&ColumnType::Native(NativeType::Int), &v);

        // Incompatible types render type check error.
        assert_type_check_error!(
            &bytes,
            f64,
            ColumnType::Native(NativeType::Int),
            super::BuiltinTypeCheckErrorKind::MismatchedType {
                expected: &[ColumnType::Native(NativeType::Double)],
            }
        );

        // ColumnType is said to be Double (8 bytes expected), but in reality the serialized form has 4 bytes only.
        assert_deser_error!(
            &bytes,
            f64,
            ColumnType::Native(NativeType::Double),
            BuiltinDeserializationErrorKind::ByteLengthMismatch {
                expected: 8,
                got: 4,
            }
        );

        // ColumnType is said to be Float, but in reality Int was serialized.
        // As these types have the same size, though, and every binary number in [0, 2^32] is a valid
        // value for both of them, this always succeeds.
        {
            deserialize::<f32>(&ColumnType::Native(NativeType::Float), &bytes).unwrap();
        }
    }

    // str (and also Uuid) are interesting because they accept two types.
    {
        let v = "Ala ma kota";
        let bytes = serialize(&ColumnType::Native(NativeType::Ascii), &v);

        assert_type_check_error!(
            &bytes,
            &str,
            ColumnType::Native(NativeType::Double),
            BuiltinTypeCheckErrorKind::MismatchedType {
                expected: &[
                    ColumnType::Native(NativeType::Ascii),
                    ColumnType::Native(NativeType::Text)
                ],
            }
        );

        // ColumnType is said to be BigInt (8 bytes expected), but in reality the serialized form
        // (the string) has 11 bytes.
        assert_deser_error!(
            &bytes,
            i64,
            ColumnType::Native(NativeType::BigInt),
            BuiltinDeserializationErrorKind::ByteLengthMismatch {
                expected: 8,
                got: 11, // str len
            }
        );
    }
    {
        // -126 is not a valid ASCII nor UTF-8 byte.
        let v = -126_i8;
        let bytes = serialize(&ColumnType::Native(NativeType::TinyInt), &v);

        assert_deser_error!(
            &bytes,
            &str,
            ColumnType::Native(NativeType::Ascii),
            BuiltinDeserializationErrorKind::ExpectedAscii
        );

        assert_deser_error!(
            &bytes,
            &str,
            ColumnType::Native(NativeType::Text),
            BuiltinDeserializationErrorKind::InvalidUtf8(_)
        );
    }
}

#[test]
fn test_option_errors() {
    // Type check correctly renames Rust type
    assert_type_check_error!(
        &Bytes::new(),
        Option<i32>,
        ColumnType::Native(NativeType::Text),
        BuiltinTypeCheckErrorKind::MismatchedType {
            expected: &[ColumnType::Native(NativeType::Int)]
        }
    );

    // Deserialize correctly renames Rust type
    let v = 123_i32;
    let bytes = serialize(&ColumnType::Native(NativeType::Int), &v);
    assert_deser_error!(
        &bytes,
        Option<f64>,
        ColumnType::Native(NativeType::Double),
        BuiltinDeserializationErrorKind::ByteLengthMismatch {
            expected: 8,
            got: 4,
        }
    );
}

#[test]
fn test_maybe_empty_errors() {
    // Type check correctly renames Rust type
    assert_type_check_error!(
        &Bytes::new(),
        MaybeEmpty<i32>,
        ColumnType::Native(NativeType::Text),
        BuiltinTypeCheckErrorKind::MismatchedType {
            expected: &[ColumnType::Native(NativeType::Int)]
        }
    );

    // Deserialize correctly renames Rust type
    let v = 123_i32;
    let bytes = serialize(&ColumnType::Native(NativeType::Int), &v);
    assert_deser_error!(
        &bytes,
        MaybeEmpty<f64>,
        ColumnType::Native(NativeType::Double),
        BuiltinDeserializationErrorKind::ByteLengthMismatch {
            expected: 8,
            got: 4,
        }
    );
}

#[cfg(feature = "secrecy-08")]
#[test]
fn test_secrecy_08_errors() {
    use secrecy_08::Secret;

    use crate::frame::frame_errors::LowLevelDeserializationError;
    // Type check correctly renames Rust type
    assert_type_check_error!(
        &Bytes::new(),
        Secret<String>,
        ColumnType::Native(NativeType::Int),
        BuiltinTypeCheckErrorKind::MismatchedType {
            expected: &[
                ColumnType::Native(NativeType::Ascii),
                ColumnType::Native(NativeType::Text)
            ]
        }
    );

    // Deserialize correctly renames Rust type
    let v = 123_i32;
    let bytes = serialize(&ColumnType::Native(NativeType::Int), &v);
    assert_deser_error!(
        &bytes,
        Secret<Vec<String>>,
        ColumnType::Collection {
            frozen: false,
            typ: CollectionType::List(Box::new(ColumnType::Native(NativeType::Text)))
        },
        BuiltinDeserializationErrorKind::RawCqlBytesReadError(
            LowLevelDeserializationError::IoError(_)
        )
    );
}

#[cfg(feature = "secrecy-10")]
#[test]
fn test_secrecy_10_errors() {
    use secrecy_10::SecretBox;

    use crate::frame::frame_errors::LowLevelDeserializationError;
    // Type check correctly renames Rust type
    assert_type_check_error!(
        &Bytes::new(),
        SecretBox<String>,
        ColumnType::Native(NativeType::Int),
        BuiltinTypeCheckErrorKind::MismatchedType {
            expected: &[
                ColumnType::Native(NativeType::Ascii),
                ColumnType::Native(NativeType::Text)
            ]
        }
    );

    // Deserialize correctly renames Rust type
    let v = 123_i32;
    let bytes = serialize(&ColumnType::Native(NativeType::Int), &v);
    assert_deser_error!(
        &bytes,
        SecretBox<Vec<String>>,
        ColumnType::Collection {
            frozen: false,
            typ: CollectionType::List(Box::new(ColumnType::Native(NativeType::Text)))
        },
        BuiltinDeserializationErrorKind::RawCqlBytesReadError(
            LowLevelDeserializationError::IoError(_)
        )
    );
}

#[test]
fn test_set_or_list_general_type_errors() {
    // Types that are not even collections
    {
        assert_type_check_error!(
            &Bytes::new(),
            Vec<i64>,
            ColumnType::Native(NativeType::Float),
            BuiltinTypeCheckErrorKind::NotDeserializableToVec
        );

        assert_type_check_error!(
            &Bytes::new(),
            BTreeSet<i64>,
            ColumnType::Native(NativeType::Float),
            BuiltinTypeCheckErrorKind::SetOrListError(SetOrListTypeCheckErrorKind::NotSet)
        );

        assert_type_check_error!(
            &Bytes::new(),
            HashSet<i64>,
            ColumnType::Native(NativeType::Float),
            BuiltinTypeCheckErrorKind::SetOrListError(SetOrListTypeCheckErrorKind::NotSet)
        );

        assert_type_check_error!(
            &Bytes::new(),
            ListlikeIterator<i64>,
            ColumnType::Native(NativeType::Float),
            BuiltinTypeCheckErrorKind::SetOrListError(SetOrListTypeCheckErrorKind::NotSetOrList)
        );
    }

    // Type check of Rust set against CQL list must fail, because it would be lossy.
    assert_type_check_error!(
        &Bytes::new(),
        BTreeSet<i32>,
        ColumnType::Collection {
            frozen: false,
            typ: CollectionType::List(Box::new(ColumnType::Native(NativeType::Int))),
        },
        BuiltinTypeCheckErrorKind::SetOrListError(SetOrListTypeCheckErrorKind::NotSet)
    );

    assert_type_check_error!(
        &Bytes::new(),
        HashSet<i32>,
        ColumnType::Collection {
            frozen: false,
            typ: CollectionType::List(Box::new(ColumnType::Native(NativeType::Int))),
        },
        BuiltinTypeCheckErrorKind::SetOrListError(SetOrListTypeCheckErrorKind::NotSet)
    );
}

#[test]
fn test_set_or_list_elem_type_errors() {
    let cql_type = ColumnType::Collection {
        frozen: false,
        typ: CollectionType::Set(Box::new(ColumnType::Native(NativeType::Varint))),
    };
    // Explicitly passing frame and meta from outside is the only way I know to satisfy
    // the borrow checker. The issue otherwise is that the lifetime (specified by the caller)
    // could be bigger than lifetime of local arguments (frame, column type), and so they can't
    // be borrowed for so long.
    fn verify_elem_typck_err<'meta, 'frame, T: DeserializeValue<'frame, 'meta> + Debug>(
        frame: &'frame Bytes,
        meta: &'meta ColumnType<'meta>,
    ) {
        let err = deserialize::<T>(meta, frame).unwrap_err();
        let err = get_typeck_err(&err);
        assert_eq!(err.rust_name, std::any::type_name::<T>());
        assert_eq!(err.cql_type, *meta);
        let BuiltinTypeCheckErrorKind::SetOrListError(
            SetOrListTypeCheckErrorKind::ElementTypeCheckFailed(ref err),
        ) = err.kind
        else {
            panic!("unexpected error kind: {}", err.kind)
        };
        let err = get_typeck_err_inner(err);
        assert_eq!(err.rust_name, std::any::type_name::<i64>());
        assert_eq!(err.cql_type, ColumnType::Native(NativeType::Varint));
        assert_matches!(
            err.kind,
            BuiltinTypeCheckErrorKind::MismatchedType {
                expected: &[ColumnType::Native(NativeType::BigInt)]
            }
        );
    }
    verify_elem_typck_err::<Vec<i64>>(&Bytes::new(), &cql_type);
    verify_elem_typck_err::<BTreeSet<i64>>(&Bytes::new(), &cql_type);
    verify_elem_typck_err::<HashSet<i64>>(&Bytes::new(), &cql_type);
    verify_elem_typck_err::<ListlikeIterator<i64>>(&Bytes::new(), &cql_type);
}

#[test]
fn test_set_or_list_elem_deser_errors() {
    let ser_typ = ColumnType::Collection {
        frozen: false,
        typ: CollectionType::List(Box::new(ColumnType::Native(NativeType::Int))),
    };
    let v = vec![123_i32];
    let bytes = serialize(&ser_typ, &v);
    let deser_type = ColumnType::Collection {
        frozen: false,
        typ: CollectionType::Set(Box::new(ColumnType::Native(NativeType::BigInt))),
    };

    // In contrary to the test above, here we could require owned deserialization, since
    // ListLikeIterator can't be tested with that function anyway. For consistency and future ease of
    // editing, I used the same approach as in the previous test anyway.
    fn verify_elem_deser_err<'meta, 'frame, T: DeserializeValue<'frame, 'meta> + Debug>(
        frame: &'frame Bytes,
        meta: &'meta ColumnType<'meta>,
    ) {
        let err = deserialize::<T>(meta, frame).unwrap_err();
        let err = get_deser_err(&err);
        assert_eq!(err.rust_name, std::any::type_name::<T>());
        assert_eq!(err.cql_type, *meta);
        let BuiltinDeserializationErrorKind::SetOrListError(
            SetOrListDeserializationErrorKind::ElementDeserializationFailed(err),
        ) = &err.kind
        else {
            panic!("unexpected error kind: {}", err.kind)
        };
        let err = get_deser_err_inner(err);
        assert_eq!(err.rust_name, std::any::type_name::<i64>());
        assert_eq!(err.cql_type, ColumnType::Native(NativeType::BigInt));
        assert_matches!(
            err.kind,
            BuiltinDeserializationErrorKind::ByteLengthMismatch {
                expected: 8,
                got: 4
            }
        );
    }

    verify_elem_deser_err::<Vec<i64>>(&bytes, &deser_type);
    verify_elem_deser_err::<BTreeSet<i64>>(&bytes, &deser_type);
    verify_elem_deser_err::<HashSet<i64>>(&bytes, &deser_type);

    // ListlikeIterator has to be tested separately.
    {
        let mut iterator = deserialize::<ListlikeIterator<i64>>(&deser_type, &bytes).unwrap();
        let err = iterator.next().unwrap().unwrap_err();
        let err = get_deser_err_inner(&err);
        assert_eq!(
            err.rust_name,
            std::any::type_name::<ListlikeIterator<i64>>()
        );
        assert_eq!(err.cql_type, deser_type);
        let BuiltinDeserializationErrorKind::SetOrListError(
            SetOrListDeserializationErrorKind::ElementDeserializationFailed(err),
        ) = &err.kind
        else {
            panic!("unexpected error kind: {}", err.kind)
        };
        let err = get_deser_err_inner(err);
        assert_eq!(err.rust_name, std::any::type_name::<i64>());
        assert_eq!(err.cql_type, ColumnType::Native(NativeType::BigInt));
        assert_matches!(
            err.kind,
            BuiltinDeserializationErrorKind::ByteLengthMismatch {
                expected: 8,
                got: 4
            }
        );
    }
}

#[test]
fn test_map_errors() {
    // Not a map
    {
        let ser_typ = ColumnType::Native(NativeType::Float);
        let v = 2.12_f32;
        let bytes = serialize(&ser_typ, &v);

        assert_type_check_error!(
            &bytes,
            HashMap<i64, &str>,
            ser_typ,
            BuiltinTypeCheckErrorKind::MapError(
                MapTypeCheckErrorKind::NotMap,
            )
        );
    }

    // Key type mismatch
    {
        let err = deserialize::<HashMap<i64, bool>>(
            &ColumnType::Collection {
                frozen: false,
                typ: CollectionType::Map(
                    Box::new(ColumnType::Native(NativeType::Varint)),
                    Box::new(ColumnType::Native(NativeType::Boolean)),
                ),
            },
            &Bytes::new(),
        )
        .unwrap_err();
        let err = get_typeck_err(&err);
        assert_eq!(err.rust_name, std::any::type_name::<HashMap<i64, bool>>());
        assert_eq!(
            err.cql_type,
            ColumnType::Collection {
                frozen: false,
                typ: CollectionType::Map(
                    Box::new(ColumnType::Native(NativeType::Varint)),
                    Box::new(ColumnType::Native(NativeType::Boolean))
                ),
            }
        );
        let BuiltinTypeCheckErrorKind::MapError(MapTypeCheckErrorKind::KeyTypeCheckFailed(ref err)) =
            err.kind
        else {
            panic!("unexpected error kind: {}", err.kind)
        };
        let err = get_typeck_err_inner(err);
        assert_eq!(err.rust_name, std::any::type_name::<i64>());
        assert_eq!(err.cql_type, ColumnType::Native(NativeType::Varint));
        assert_matches!(
            err.kind,
            BuiltinTypeCheckErrorKind::MismatchedType {
                expected: &[ColumnType::Native(NativeType::BigInt)]
            }
        );
    }

    // Value type mismatch
    {
        let err = deserialize::<BTreeMap<i64, &str>>(
            &ColumnType::Collection {
                frozen: false,
                typ: CollectionType::Map(
                    Box::new(ColumnType::Native(NativeType::BigInt)),
                    Box::new(ColumnType::Native(NativeType::Boolean)),
                ),
            },
            &Bytes::new(),
        )
        .unwrap_err();
        let err = get_typeck_err(&err);
        assert_eq!(err.rust_name, std::any::type_name::<BTreeMap<i64, &str>>());
        assert_eq!(
            err.cql_type,
            ColumnType::Collection {
                frozen: false,
                typ: CollectionType::Map(
                    Box::new(ColumnType::Native(NativeType::BigInt)),
                    Box::new(ColumnType::Native(NativeType::Boolean))
                ),
            }
        );
        let BuiltinTypeCheckErrorKind::MapError(MapTypeCheckErrorKind::ValueTypeCheckFailed(
            ref err,
        )) = err.kind
        else {
            panic!("unexpected error kind: {}", err.kind)
        };
        let err = get_typeck_err_inner(err);
        assert_eq!(err.rust_name, std::any::type_name::<&str>());
        assert_eq!(err.cql_type, ColumnType::Native(NativeType::Boolean));
        assert_matches!(
            err.kind,
            BuiltinTypeCheckErrorKind::MismatchedType {
                expected: &[
                    ColumnType::Native(NativeType::Ascii),
                    ColumnType::Native(NativeType::Text)
                ]
            }
        );
    }

    // Key length mismatch
    {
        let ser_typ = ColumnType::Collection {
            frozen: false,
            typ: CollectionType::Map(
                Box::new(ColumnType::Native(NativeType::Int)),
                Box::new(ColumnType::Native(NativeType::Boolean)),
            ),
        };
        let v = HashMap::from([(42, false), (2137, true)]);
        let bytes = serialize(&ser_typ, &v as &dyn SerializeValue);

        let err = deserialize::<HashMap<i64, bool>>(
            &ColumnType::Collection {
                frozen: false,
                typ: CollectionType::Map(
                    Box::new(ColumnType::Native(NativeType::BigInt)),
                    Box::new(ColumnType::Native(NativeType::Boolean)),
                ),
            },
            &bytes,
        )
        .unwrap_err();
        let err = get_deser_err(&err);
        assert_eq!(err.rust_name, std::any::type_name::<HashMap<i64, bool>>());
        assert_eq!(
            err.cql_type,
            ColumnType::Collection {
                frozen: false,
                typ: CollectionType::Map(
                    Box::new(ColumnType::Native(NativeType::BigInt)),
                    Box::new(ColumnType::Native(NativeType::Boolean))
                ),
            }
        );
        let BuiltinDeserializationErrorKind::MapError(
            MapDeserializationErrorKind::KeyDeserializationFailed(err),
        ) = &err.kind
        else {
            panic!("unexpected error kind: {}", err.kind)
        };
        let err = get_deser_err_inner(err);
        assert_eq!(err.rust_name, std::any::type_name::<i64>());
        assert_eq!(err.cql_type, ColumnType::Native(NativeType::BigInt));
        assert_matches!(
            err.kind,
            BuiltinDeserializationErrorKind::ByteLengthMismatch {
                expected: 8,
                got: 4
            }
        );
    }

    // Value length mismatch
    {
        let ser_typ = ColumnType::Collection {
            frozen: false,
            typ: CollectionType::Map(
                Box::new(ColumnType::Native(NativeType::Int)),
                Box::new(ColumnType::Native(NativeType::Boolean)),
            ),
        };
        let v = HashMap::from([(42, false), (2137, true)]);
        let bytes = serialize(&ser_typ, &v as &dyn SerializeValue);

        let err = deserialize::<HashMap<i32, i16>>(
            &ColumnType::Collection {
                frozen: false,
                typ: CollectionType::Map(
                    Box::new(ColumnType::Native(NativeType::Int)),
                    Box::new(ColumnType::Native(NativeType::SmallInt)),
                ),
            },
            &bytes,
        )
        .unwrap_err();
        let err = get_deser_err(&err);
        assert_eq!(err.rust_name, std::any::type_name::<HashMap<i32, i16>>());
        assert_eq!(
            err.cql_type,
            ColumnType::Collection {
                frozen: false,
                typ: CollectionType::Map(
                    Box::new(ColumnType::Native(NativeType::Int)),
                    Box::new(ColumnType::Native(NativeType::SmallInt))
                ),
            }
        );
        let BuiltinDeserializationErrorKind::MapError(
            MapDeserializationErrorKind::ValueDeserializationFailed(err),
        ) = &err.kind
        else {
            panic!("unexpected error kind: {}", err.kind)
        };
        let err = get_deser_err_inner(err);
        assert_eq!(err.rust_name, std::any::type_name::<i16>());
        assert_eq!(err.cql_type, ColumnType::Native(NativeType::SmallInt));
        assert_matches!(
            err.kind,
            BuiltinDeserializationErrorKind::ByteLengthMismatch {
                expected: 2,
                got: 1
            }
        );
    }
}

#[test]
fn test_tuple_errors() {
    // Not a tuple
    {
        assert_type_check_error!(
            &Bytes::new(),
            (i64,),
            ColumnType::Native(NativeType::BigInt),
            BuiltinTypeCheckErrorKind::TupleError(TupleTypeCheckErrorKind::NotTuple)
        );
    }
    // Wrong element count
    {
        assert_type_check_error!(
            &Bytes::new(),
            (i64,),
            ColumnType::Tuple(vec![]),
            BuiltinTypeCheckErrorKind::TupleError(TupleTypeCheckErrorKind::WrongElementCount {
                rust_type_el_count: 1,
                cql_type_el_count: 0,
            })
        );

        assert_type_check_error!(
            &Bytes::new(),
            (f32,),
            ColumnType::Tuple(vec![
                ColumnType::Native(NativeType::Float),
                ColumnType::Native(NativeType::Float)
            ]),
            BuiltinTypeCheckErrorKind::TupleError(TupleTypeCheckErrorKind::WrongElementCount {
                rust_type_el_count: 1,
                cql_type_el_count: 2,
            })
        );
    }

    // Bad field type
    {
        {
            let err = deserialize::<(i64,)>(
                &ColumnType::Tuple(vec![ColumnType::Native(NativeType::SmallInt)]),
                &Bytes::new(),
            )
            .unwrap_err();
            let err = get_typeck_err(&err);
            assert_eq!(err.rust_name, std::any::type_name::<(i64,)>());
            assert_eq!(
                err.cql_type,
                ColumnType::Tuple(vec![ColumnType::Native(NativeType::SmallInt)])
            );
            let BuiltinTypeCheckErrorKind::TupleError(
                TupleTypeCheckErrorKind::FieldTypeCheckFailed { ref err, position },
            ) = err.kind
            else {
                panic!("unexpected error kind: {}", err.kind)
            };
            assert_eq!(position, 0);
            let err = get_typeck_err_inner(err);
            assert_eq!(err.rust_name, std::any::type_name::<i64>());
            assert_eq!(err.cql_type, ColumnType::Native(NativeType::SmallInt));
            assert_matches!(
                err.kind,
                BuiltinTypeCheckErrorKind::MismatchedType {
                    expected: &[ColumnType::Native(NativeType::BigInt)]
                }
            );
        }
    }

    {
        let ser_typ = ColumnType::Tuple(vec![
            ColumnType::Native(NativeType::Int),
            ColumnType::Native(NativeType::Float),
        ]);
        let v = (123_i32, 123.123_f32);
        let bytes = serialize(&ser_typ, &v);

        {
            let err = deserialize::<(i32, f64)>(
                &ColumnType::Tuple(vec![
                    ColumnType::Native(NativeType::Int),
                    ColumnType::Native(NativeType::Double),
                ]),
                &bytes,
            )
            .unwrap_err();
            let err = get_deser_err(&err);
            assert_eq!(err.rust_name, std::any::type_name::<(i32, f64)>());
            assert_eq!(
                err.cql_type,
                ColumnType::Tuple(vec![
                    ColumnType::Native(NativeType::Int),
                    ColumnType::Native(NativeType::Double)
                ])
            );
            let BuiltinDeserializationErrorKind::TupleError(
                TupleDeserializationErrorKind::FieldDeserializationFailed {
                    ref err,
                    position: index,
                },
            ) = err.kind
            else {
                panic!("unexpected error kind: {}", err.kind)
            };
            assert_eq!(index, 1);
            let err = get_deser_err_inner(err);
            assert_eq!(err.rust_name, std::any::type_name::<f64>());
            assert_eq!(err.cql_type, ColumnType::Native(NativeType::Double));
            assert_matches!(
                err.kind,
                BuiltinDeserializationErrorKind::ByteLengthMismatch {
                    expected: 8,
                    got: 4
                }
            );
        }
    }
}

#[test]
fn test_null_errors() {
    let ser_typ = ColumnType::Collection {
        frozen: false,
        typ: CollectionType::Map(
            Box::new(ColumnType::Native(NativeType::Int)),
            Box::new(ColumnType::Native(NativeType::Boolean)),
        ),
    };
    let v = HashMap::from([(42, false), (2137, true)]);
    let bytes = serialize(&ser_typ, &v as &dyn SerializeValue);

    deserialize::<MaybeEmpty<i32>>(&ser_typ, &bytes).unwrap_err();
}

#[test]
fn test_box_errors() {
    let v = 123_i32;
    let bytes = serialize(&ColumnType::Native(NativeType::Int), &v);

    // Incompatible types render type check error.
    assert_type_check_error!(
        &bytes,
        Box<f64>,
        ColumnType::Native(NativeType::Int),
        BuiltinTypeCheckErrorKind::MismatchedType {
            expected: &[ColumnType::Native(NativeType::Double)],
        }
    );

    // ColumnType is said to be Double (8 bytes expected), but in reality the serialized form has 4 bytes only.
    assert_deser_error!(
        &bytes,
        Box<f64>,
        ColumnType::Native(NativeType::Double),
        BuiltinDeserializationErrorKind::ByteLengthMismatch {
            expected: 8,
            got: 4,
        }
    );

    // Arc<str> is a special case, let's test it separately
    assert_type_check_error!(
        &bytes,
        Box<str>,
        ColumnType::Native(NativeType::Int),
        BuiltinTypeCheckErrorKind::MismatchedType {
            expected: &[
                ColumnType::Native(NativeType::Ascii),
                ColumnType::Native(NativeType::Text)
            ],
        }
    );

    // -126 is not a valid ASCII nor UTF-8 byte.
    let v = -126_i8;
    let bytes = serialize(&ColumnType::Native(NativeType::TinyInt), &v);

    assert_deser_error!(
        &bytes,
        Box<str>,
        ColumnType::Native(NativeType::Text),
        BuiltinDeserializationErrorKind::InvalidUtf8(_)
    );
}

#[test]
fn test_arc_errors() {
    let v = 123_i32;
    let bytes = serialize(&ColumnType::Native(NativeType::Int), &v);

    // Incompatible types render type check error.
    assert_type_check_error!(
        &bytes,
        Arc<f64>,
        ColumnType::Native(NativeType::Int),
        BuiltinTypeCheckErrorKind::MismatchedType {
            expected: &[ColumnType::Native(NativeType::Double)],
        }
    );

    // ColumnType is said to be Double (8 bytes expected), but in reality the serialized form has 4 bytes only.
    assert_deser_error!(
        &bytes,
        Arc<f64>,
        ColumnType::Native(NativeType::Double),
        BuiltinDeserializationErrorKind::ByteLengthMismatch {
            expected: 8,
            got: 4,
        }
    );

    // Arc<str> is a special case, let's test it separately
    assert_type_check_error!(
        &bytes,
        Arc<str>,
        ColumnType::Native(NativeType::Int),
        BuiltinTypeCheckErrorKind::MismatchedType {
            expected: &[
                ColumnType::Native(NativeType::Ascii),
                ColumnType::Native(NativeType::Text)
            ],
        }
    );

    // -126 is not a valid ASCII nor UTF-8 byte.
    let v = -126_i8;
    let bytes = serialize(&ColumnType::Native(NativeType::TinyInt), &v);

    assert_deser_error!(
        &bytes,
        Arc<str>,
        ColumnType::Native(NativeType::Text),
        BuiltinDeserializationErrorKind::InvalidUtf8(_)
    );
}

#[test]
fn test_cow_errors() {
    let v = 123_i32;
    let bytes = serialize(&ColumnType::Native(NativeType::Int), &v);

    // Incompatible types render type check error.
    assert_type_check_error!(
        &bytes,
        Cow<str>,
        ColumnType::Native(NativeType::Int),
        BuiltinTypeCheckErrorKind::MismatchedType {
            expected: &[
                ColumnType::Native(NativeType::Ascii),
                ColumnType::Native(NativeType::Text)
            ],
        }
    );
}

#[test]
fn metadata_does_not_bound_deserialized_values() {
    /* It's important to understand what is a _deserialized value_. It's not just
     * an implementor of DeserializeValue; there are some implementors of DeserializeValue
     * who are not yet final values, but partially deserialized types that support further
     * deserialization - _value deserializers_, such as `ListlikeIterator` or `UdtIterator`.
     * _Value deserializers_, because they still need to deserialize some value, are naturally
     * bound by 'metadata lifetime. However, _values_ are completely deserialized, so they
     * should not be bound by 'metadata - only by 'frame. This test asserts that.
     */

    // We don't care about the actual deserialized data - all `Err`s is OK.
    // This test's goal is only to compile, asserting that lifetimes are correct.
    let bytes = Bytes::new();

    // By this binding, we require that the deserialized values live longer than metadata.
    let _decoded_results = {
        // Metadata's lifetime is limited to this scope.

        // blob
        let blob_typ = ColumnType::Native(NativeType::Blob);
        let decoded_blob_res = deserialize::<&[u8]>(&blob_typ, &bytes);

        // str
        let str_typ = ColumnType::Native(NativeType::Ascii);
        let decoded_str_res = deserialize::<&str>(&str_typ, &bytes);

        // list
        let list_typ = ColumnType::Collection {
            frozen: false,
            typ: CollectionType::List(Box::new(ColumnType::Native(NativeType::Ascii))),
        };
        let decoded_vec_str_res = deserialize::<Vec<&str>>(&list_typ, &bytes);
        let decoded_vec_string_res = deserialize::<Vec<String>>(&list_typ, &bytes);

        // set
        let set_typ = ColumnType::Collection {
            frozen: false,
            typ: CollectionType::Set(Box::new(ColumnType::Native(NativeType::Ascii))),
        };
        let decoded_set_str_res = deserialize::<HashSet<&str>>(&set_typ, &bytes);
        let decoded_set_string_res = deserialize::<HashSet<String>>(&set_typ, &bytes);

        // map
        let map_typ = ColumnType::Collection {
            frozen: false,
            typ: CollectionType::Map(
                Box::new(ColumnType::Native(NativeType::Ascii)),
                Box::new(ColumnType::Native(NativeType::Int)),
            ),
        };
        let decoded_map_str_int_res = deserialize::<HashMap<&str, i32>>(&map_typ, &bytes);

        (
            decoded_blob_res,
            decoded_str_res,
            decoded_vec_str_res,
            decoded_vec_string_res,
            decoded_set_str_res,
            decoded_set_string_res,
            decoded_map_str_int_res,
        )
    };
}

// Tests migrated from old frame/value_tests.rs file

#[test]
fn test_deserialize_text_types() {
    let buf: Vec<u8> = vec![0x41];
    let bytes = make_bytes(&buf);
    let ascii_serialized = deserialize::<CqlValue>(&ColumnType::Native(Ascii), &bytes).unwrap();
    let text_serialized = deserialize::<CqlValue>(&ColumnType::Native(Text), &bytes).unwrap();
    assert_eq!(ascii_serialized, CqlValue::Ascii("A".to_string()));
    assert_eq!(text_serialized, CqlValue::Text("A".to_string()));
}

#[test]
fn test_deserialize_uuid_inet_types() {
    let my_uuid = Uuid::parse_str("00000000000000000000000000000001").unwrap();

    let uuid_bytes = make_bytes(&[0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1]);
    let uuid_serialize = deserialize::<CqlValue>(&ColumnType::Native(Uuid), &uuid_bytes).unwrap();
    assert_eq!(uuid_serialize, CqlValue::Uuid(my_uuid));

    let my_timeuuid = CqlTimeuuid::from_str("00000000000000000000000000000001").unwrap();
    let time_uuid_serialize =
        deserialize::<CqlValue>(&ColumnType::Native(Timeuuid), &uuid_bytes).unwrap();
    assert_eq!(time_uuid_serialize, CqlValue::Timeuuid(my_timeuuid));

    let my_ip = "::1".parse().unwrap();
    let ip_bytes = make_bytes(&[0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1]);
    let ip_serialize = deserialize::<CqlValue>(&ColumnType::Native(Inet), &ip_bytes).unwrap();
    assert_eq!(ip_serialize, CqlValue::Inet(my_ip));

    let max_ip = "ffff:ffff:ffff:ffff:ffff:ffff:ffff:ffff".parse().unwrap();
    let max_ip_bytes = make_bytes(&[
        255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255, 255,
    ]);
    let max_ip_serialize =
        deserialize::<CqlValue>(&ColumnType::Native(Inet), &max_ip_bytes).unwrap();
    assert_eq!(max_ip_serialize, CqlValue::Inet(max_ip));
}

#[test]
fn test_floating_points() {
    let float: f32 = 0.5;
    let double: f64 = 2.0;

    let float_bytes = make_bytes(&[63, 0, 0, 0]);
    let float_serialize =
        deserialize::<CqlValue>(&ColumnType::Native(Float), &float_bytes).unwrap();
    assert_eq!(float_serialize, CqlValue::Float(float));

    let double_bytes = make_bytes(&[64, 0, 0, 0, 0, 0, 0, 0]);
    let double_serialize =
        deserialize::<CqlValue>(&ColumnType::Native(Double), &double_bytes).unwrap();
    assert_eq!(double_serialize, CqlValue::Double(double));
}

#[test]
fn test_varint_rejects_empty() {
    let empty = make_bytes(&[]);
    let typ = ColumnType::Native(Varint);

    assert_deser_error!(
        &empty,
        CqlVarint,
        typ,
        BuiltinDeserializationErrorKind::ExpectedNonEmpty
    );
    assert_deser_error!(
        &empty,
        CqlVarintBorrowed,
        typ,
        BuiltinDeserializationErrorKind::ExpectedNonEmpty
    );
    assert_eq!(
        deserialize::<MaybeEmpty<CqlVarint>>(&typ, &empty).unwrap(),
        MaybeEmpty::Empty
    );
}

#[cfg(any(feature = "num-bigint-03", feature = "num-bigint-04"))]
struct VarintTestCase {
    value: i32,
    encoding: Vec<u8>,
}

#[cfg(any(feature = "num-bigint-03", feature = "num-bigint-04"))]
fn varint_test_cases_from_spec() -> Vec<VarintTestCase> {
    /*
        Table taken from CQL Binary Protocol v4 spec

        Value | Encoding
        ------|---------
            0 |     0x00
            1 |     0x01
          127 |     0x7F
          128 |   0x0080
          129 |   0x0081
           -1 |     0xFF
         -128 |     0x80
         -129 |   0xFF7F
    */
    vec![
        VarintTestCase {
            value: 0,
            encoding: vec![0x00],
        },
        VarintTestCase {
            value: 1,
            encoding: vec![0x01],
        },
        VarintTestCase {
            value: 127,
            encoding: vec![0x7F],
        },
        VarintTestCase {
            value: 128,
            encoding: vec![0x00, 0x80],
        },
        VarintTestCase {
            value: 129,
            encoding: vec![0x00, 0x81],
        },
        VarintTestCase {
            value: -1,
            encoding: vec![0xFF],
        },
        VarintTestCase {
            value: -128,
            encoding: vec![0x80],
        },
        VarintTestCase {
            value: -129,
            encoding: vec![0xFF, 0x7F],
        },
    ]
}

#[cfg(feature = "num-bigint-03")]
#[test]
fn test_bigint03() {
    use num_bigint_03::ToBigInt;

    let tests = varint_test_cases_from_spec();

    for t in tests.iter() {
        let bytes = make_bytes(&t.encoding);
        let value = deserialize::<CqlValue>(&ColumnType::Native(Varint), &bytes).unwrap();
        assert_eq!(CqlValue::Varint(t.value.to_bigint().unwrap().into()), value);
        let direct =
            deserialize::<num_bigint_03::BigInt>(&ColumnType::Native(Varint), &bytes).unwrap();
        assert_eq!(direct, num_bigint_03::BigInt::from(t.value));
    }
}

#[cfg(feature = "num-bigint-03")]
#[test]
fn test_bigint03_rejects_empty_varint() {
    let empty = make_bytes(&[]);
    let typ = ColumnType::Native(Varint);

    assert_deser_error!(
        &empty,
        num_bigint_03::BigInt,
        typ,
        BuiltinDeserializationErrorKind::ExpectedNonEmpty
    );
    assert_eq!(
        deserialize::<MaybeEmpty<num_bigint_03::BigInt>>(&typ, &empty).unwrap(),
        MaybeEmpty::Empty
    );

    let null = make_null();
    assert_deser_error!(
        &null,
        num_bigint_03::BigInt,
        typ,
        BuiltinDeserializationErrorKind::ExpectedNonNull
    );
}

#[cfg(feature = "num-bigint-04")]
#[test]
fn test_bigint04() {
    use num_bigint_04::ToBigInt;

    let tests = varint_test_cases_from_spec();

    for t in tests.iter() {
        let bytes = make_bytes(&t.encoding);
        let value = deserialize::<CqlValue>(&ColumnType::Native(Varint), &bytes).unwrap();
        assert_eq!(CqlValue::Varint(t.value.to_bigint().unwrap().into()), value);
        let direct =
            deserialize::<num_bigint_04::BigInt>(&ColumnType::Native(Varint), &bytes).unwrap();
        assert_eq!(direct, num_bigint_04::BigInt::from(t.value));
    }
}

#[cfg(feature = "num-bigint-04")]
#[test]
fn test_bigint04_rejects_empty_varint() {
    let empty = make_bytes(&[]);
    let typ = ColumnType::Native(Varint);

    assert_deser_error!(
        &empty,
        num_bigint_04::BigInt,
        typ,
        BuiltinDeserializationErrorKind::ExpectedNonEmpty
    );
    assert_eq!(
        deserialize::<MaybeEmpty<num_bigint_04::BigInt>>(&typ, &empty).unwrap(),
        MaybeEmpty::Empty
    );

    let null = make_null();
    assert_deser_error!(
        &null,
        num_bigint_04::BigInt,
        typ,
        BuiltinDeserializationErrorKind::ExpectedNonNull
    );
}

#[test]
fn test_decimal_rejects_empty() {
    let empty = make_bytes(&[]);
    // Scale only, no unscaled value.
    let scale_only = make_bytes(&[0, 0, 0, 2]);
    let typ = ColumnType::Native(Decimal);

    assert_deser_error!(
        &empty,
        CqlDecimal,
        typ,
        BuiltinDeserializationErrorKind::ExpectedNonEmpty
    );
    assert_deser_error!(
        &empty,
        CqlDecimalBorrowed,
        typ,
        BuiltinDeserializationErrorKind::ExpectedNonEmpty
    );
    assert_deser_error!(
        &scale_only,
        CqlDecimal,
        typ,
        BuiltinDeserializationErrorKind::EmptyDecimalUnscaledValue
    );
    assert_deser_error!(
        &scale_only,
        CqlDecimalBorrowed,
        typ,
        BuiltinDeserializationErrorKind::EmptyDecimalUnscaledValue
    );
}

#[cfg(feature = "bigdecimal-04")]
#[test]
fn test_bigdecimal04_rejects_empty() {
    assert_deser_error!(
        &make_bytes(&[]),
        bigdecimal_04::BigDecimal,
        ColumnType::Native(Decimal),
        BuiltinDeserializationErrorKind::ExpectedNonEmpty
    );
    // Scale only, no unscaled value.
    assert_deser_error!(
        &make_bytes(&[0, 0, 0, 2]),
        bigdecimal_04::BigDecimal,
        ColumnType::Native(Decimal),
        BuiltinDeserializationErrorKind::EmptyDecimalUnscaledValue
    );
}

#[cfg(feature = "bigdecimal-04")]
#[test]
fn test_decimal() {
    use bigdecimal_04::BigDecimal;
    struct Test<'a> {
        value: BigDecimal,
        encoding: &'a [u8],
    }

    let tests = [
        Test {
            value: BigDecimal::from_str("-1.28").unwrap(),
            encoding: &[0x0, 0x0, 0x0, 0x2, 0x80],
        },
        Test {
            value: BigDecimal::from_str("1.29").unwrap(),
            encoding: &[0x0, 0x0, 0x0, 0x2, 0x0, 0x81],
        },
        Test {
            value: BigDecimal::from_str("0").unwrap(),
            encoding: &[0x0, 0x0, 0x0, 0x0, 0x0],
        },
        Test {
            value: BigDecimal::from_str("123").unwrap(),
            encoding: &[0x0, 0x0, 0x0, 0x0, 0x7b],
        },
    ];

    for t in tests.iter() {
        let bytes = make_bytes(t.encoding);
        let value = deserialize::<CqlValue>(&ColumnType::Native(Decimal), &bytes).unwrap();
        assert_eq!(
            CqlValue::Decimal(t.value.clone().try_into().unwrap()),
            value
        );
    }
}

#[test]
fn test_deserialize_counter() {
    let counter_bytes = make_bytes(&[0, 0, 0, 0, 0, 0, 1, 0]);
    let counter_serialize =
        deserialize::<CqlValue>(&ColumnType::Native(NativeType::Counter), &counter_bytes).unwrap();
    assert_eq!(counter_serialize, CqlValue::Counter(Counter(256)));
}

#[test]
fn test_deserialize_blob() {
    let blob: Vec<u8> = vec![0, 1, 2, 3];
    let blob_bytes = make_bytes(&blob);
    let blob_serialize = deserialize::<CqlValue>(&ColumnType::Native(Blob), &blob_bytes).unwrap();
    assert_eq!(blob_serialize, CqlValue::Blob(blob));
}

#[test]
fn test_deserialize_bool() {
    let bool_bytes = make_bytes(&[0x00]);
    let bool_serialize =
        deserialize::<CqlValue>(&ColumnType::Native(Boolean), &bool_bytes).unwrap();
    assert_eq!(bool_serialize, CqlValue::Boolean(false));

    let bool_bytes = make_bytes(&[0x01]);
    let bool_serialize =
        deserialize::<CqlValue>(&ColumnType::Native(Boolean), &bool_bytes).unwrap();
    assert_eq!(bool_serialize, CqlValue::Boolean(true));
}

#[test]
fn test_deserialize_int_types() {
    let int_bytes = make_bytes(&[0, 0, 0, 4]);
    let int_serialized = deserialize::<CqlValue>(&ColumnType::Native(Int), &int_bytes).unwrap();
    assert_eq!(int_serialized, CqlValue::Int(4));

    let smallint_bytes = make_bytes(&[0, 4]);
    let smallint_serialized =
        deserialize::<CqlValue>(&ColumnType::Native(SmallInt), &smallint_bytes).unwrap();
    assert_eq!(smallint_serialized, CqlValue::SmallInt(4));

    let tinyint_bytes = make_bytes(&[4]);
    let tinyint_serialized =
        deserialize::<CqlValue>(&ColumnType::Native(TinyInt), &tinyint_bytes).unwrap();
    assert_eq!(tinyint_serialized, CqlValue::TinyInt(4));

    let bigint_bytes = make_bytes(&[0, 0, 0, 0, 0, 0, 0, 4]);
    let bigint_serialized =
        deserialize::<CqlValue>(&ColumnType::Native(BigInt), &bigint_bytes).unwrap();
    assert_eq!(bigint_serialized, CqlValue::BigInt(4));
}

#[test]
fn test_list_from_cql() {
    let my_vec: Vec<CqlValue> = vec![CqlValue::Int(20), CqlValue::Int(2), CqlValue::Int(13)];

    let cql: CqlValue = CqlValue::List(my_vec);
    let decoded = cql.into_vec().unwrap();

    assert_eq!(decoded[0], CqlValue::Int(20));
    assert_eq!(decoded[1], CqlValue::Int(2));
    assert_eq!(decoded[2], CqlValue::Int(13));
}

#[test]
fn test_set_from_cql() {
    let my_vec: Vec<CqlValue> = vec![CqlValue::Int(20), CqlValue::Int(2), CqlValue::Int(13)];

    let cql: CqlValue = CqlValue::Set(my_vec);
    let decoded = cql.as_set().unwrap();

    assert_eq!(decoded[0], CqlValue::Int(20));
    assert_eq!(decoded[1], CqlValue::Int(2));
    assert_eq!(decoded[2], CqlValue::Int(13));
}

#[test]
fn test_vector_from_cql() {
    let my_vec: Vec<CqlValue> = vec![CqlValue::Int(20), CqlValue::Int(2), CqlValue::Int(13)];

    let cql: CqlValue = CqlValue::Vector(my_vec);

    // Test borrowing via as_vector.
    let decoded = cql.as_vector().unwrap();
    assert_eq!(decoded[0], CqlValue::Int(20));
    assert_eq!(decoded[1], CqlValue::Int(2));
    assert_eq!(decoded[2], CqlValue::Int(13));

    // Test taking ownership via into_vec.
    let decoded = cql.into_vec().unwrap();
    assert_eq!(decoded[0], CqlValue::Int(20));
    assert_eq!(decoded[1], CqlValue::Int(2));
    assert_eq!(decoded[2], CqlValue::Int(13));
}

#[test]
fn test_map_from_cql() {
    let my_vec: Vec<(CqlValue, CqlValue)> = vec![
        (CqlValue::Int(20), CqlValue::Int(21)),
        (CqlValue::Int(2), CqlValue::Int(3)),
    ];

    let cql: CqlValue = CqlValue::Map(my_vec);

    // Test borrowing.
    let decoded = cql.as_map().unwrap();

    assert_eq!(CqlValue::Int(20), decoded[0].0);
    assert_eq!(CqlValue::Int(21), decoded[0].1);

    assert_eq!(CqlValue::Int(2), decoded[1].0);
    assert_eq!(CqlValue::Int(3), decoded[1].1);

    // Test taking the ownership.
    let decoded = cql.into_pair_vec().unwrap();

    assert_eq!(CqlValue::Int(20), decoded[0].0);
    assert_eq!(CqlValue::Int(21), decoded[0].1);

    assert_eq!(CqlValue::Int(2), decoded[1].0);
    assert_eq!(CqlValue::Int(3), decoded[1].1);
}

#[test]
fn test_udt_from_cql() {
    let my_fields: Vec<(String, Option<CqlValue>)> = vec![
        ("fst".to_string(), Some(CqlValue::Int(10))),
        ("snd".to_string(), Some(CqlValue::Boolean(true))),
    ];

    let cql: CqlValue = CqlValue::UserDefinedType {
        keyspace: "".to_string(),
        name: "".to_string(),
        fields: my_fields,
    };

    // Test borrowing.
    let decoded = cql.as_udt().unwrap();

    assert_eq!("fst".to_string(), decoded[0].0);
    assert_eq!(Some(CqlValue::Int(10)), decoded[0].1);

    assert_eq!("snd".to_string(), decoded[1].0);
    assert_eq!(Some(CqlValue::Boolean(true)), decoded[1].1);

    let decoded = cql.into_udt_pair_vec().unwrap();

    assert_eq!("fst".to_string(), decoded[0].0);
    assert_eq!(Some(CqlValue::Int(10)), decoded[0].1);

    assert_eq!("snd".to_string(), decoded[1].0);
    assert_eq!(Some(CqlValue::Boolean(true)), decoded[1].1);
}

#[test]
fn test_deserialize_date() {
    // Date is correctly parsed from a 4 byte array
    let four_bytes: [u8; 4] = [12, 23, 34, 45];
    let date: CqlValue =
        deserialize::<CqlValue>(&ColumnType::Native(Date), &make_bytes(&four_bytes)).unwrap();
    assert_eq!(
        date,
        CqlValue::Date(CqlDate(u32::from_be_bytes(four_bytes)))
    );

    // Date is parsed as u32 not i32, u32::MAX is u32::MAX
    let date: CqlValue = deserialize::<CqlValue>(
        &ColumnType::Native(Date),
        &make_bytes(&u32::MAX.to_be_bytes()),
    )
    .unwrap();
    assert_eq!(date, CqlValue::Date(CqlDate(u32::MAX)));

    // Trying to parse a 0, 3 or 5 byte array fails
    deserialize::<CqlValue>(&ColumnType::Native(Date), &make_bytes(&[])).unwrap();
    deserialize::<CqlValue>(&ColumnType::Native(Date), &make_bytes(&[1, 2, 3])).unwrap_err();
    deserialize::<CqlValue>(&ColumnType::Native(Date), &make_bytes(&[1, 2, 3, 4, 5])).unwrap_err();

    // Deserialize unix epoch
    let unix_epoch_bytes = 2_u32.pow(31).to_be_bytes();

    let date =
        deserialize::<CqlValue>(&ColumnType::Native(Date), &make_bytes(&unix_epoch_bytes)).unwrap();
    assert_eq!(date.as_cql_date(), Some(CqlDate(1 << 31)));

    // 2^31 - 30 when converted to NaiveDate is 1969-12-02
    let before_epoch = CqlDate((1 << 31) - 30);
    let date: CqlValue = deserialize::<CqlValue>(
        &ColumnType::Native(Date),
        &make_bytes(&((1_u32 << 31) - 30).to_be_bytes()),
    )
    .unwrap();

    assert_eq!(date.as_cql_date(), Some(before_epoch));

    // 2^31 + 30 when converted to NaiveDate is 1970-01-31
    let after_epoch = CqlDate((1 << 31) + 30);
    let date = deserialize::<CqlValue>(
        &ColumnType::Native(Date),
        &make_bytes(&((1_u32 << 31) + 30).to_be_bytes()),
    )
    .unwrap();

    assert_eq!(date.as_cql_date(), Some(after_epoch));

    // Min date
    let min_date = CqlDate(u32::MIN);
    let date = deserialize::<CqlValue>(
        &ColumnType::Native(Date),
        &make_bytes(&u32::MIN.to_be_bytes()),
    )
    .unwrap();
    assert_eq!(date.as_cql_date(), Some(min_date));

    // Max date
    let max_date = CqlDate(u32::MAX);
    let date = deserialize::<CqlValue>(
        &ColumnType::Native(Date),
        &make_bytes(&u32::MAX.to_be_bytes()),
    )
    .unwrap();
    assert_eq!(date.as_cql_date(), Some(max_date));
}

#[cfg(feature = "chrono-04")]
#[test]
fn test_naive_date_04() {
    use chrono_04::NaiveDate;

    let col_type = ColumnType::Native(Date);
    let direct =
        |bytes: &Bytes| -> Option<NaiveDate> { deserialize::<NaiveDate>(&col_type, bytes).ok() };
    let via_cql = |bytes: &Bytes| -> Option<NaiveDate> {
        deserialize::<CqlDate>(&col_type, bytes)
            .ok()
            .and_then(|d| d.try_into().ok())
    };

    // 2^31 when converted to NaiveDate is 1970-01-01
    let unix_epoch = NaiveDate::from_ymd_opt(1970, 1, 1).unwrap();
    assert_conversion(
        &(1u32 << 31).to_be_bytes(),
        direct,
        via_cql,
        Some(unix_epoch),
    );

    // 2^31 - 30 when converted to NaiveDate is 1969-12-02
    let before_epoch = NaiveDate::from_ymd_opt(1969, 12, 2).unwrap();
    assert_conversion(
        &((1u32 << 31) - 30).to_be_bytes(),
        direct,
        via_cql,
        Some(before_epoch),
    );

    // 2^31 + 30 when converted to NaiveDate is 1970-01-31
    let after_epoch = NaiveDate::from_ymd_opt(1970, 1, 31).unwrap();
    assert_conversion(
        &((1u32 << 31) + 30).to_be_bytes(),
        direct,
        via_cql,
        Some(after_epoch),
    );

    // 0 and u32::MAX are out of NaiveDate range, fails with an error, not panics
    assert_conversion(&0_u32.to_be_bytes(), direct, via_cql, None);
    assert_conversion(&u32::MAX.to_be_bytes(), direct, via_cql, None);
}

#[cfg(feature = "time-03")]
#[test]
fn test_date_03() {
    use time_03::Date;
    use time_03::Month::*;

    let col_type = ColumnType::Native(Date);
    let direct = |bytes: &Bytes| -> Option<time_03::Date> {
        deserialize::<time_03::Date>(&col_type, bytes).ok()
    };
    let via_cql = |bytes: &Bytes| -> Option<time_03::Date> {
        deserialize::<CqlDate>(&col_type, bytes)
            .ok()
            .and_then(|d| d.try_into().ok())
    };

    // 2^31 when converted to time_03::Date is 1970-01-01
    let unix_epoch = Date::from_calendar_date(1970, January, 1).unwrap();
    assert_conversion(
        &(1u32 << 31).to_be_bytes(),
        direct,
        via_cql,
        Some(unix_epoch),
    );

    // 2^31 - 30 when converted to time_03::Date is 1969-12-02
    let before_epoch = Date::from_calendar_date(1969, December, 2).unwrap();
    assert_conversion(
        &((1u32 << 31) - 30).to_be_bytes(),
        direct,
        via_cql,
        Some(before_epoch),
    );

    // 2^31 + 30 when converted to time_03::Date is 1970-01-31
    let after_epoch = Date::from_calendar_date(1970, January, 31).unwrap();
    assert_conversion(
        &((1u32 << 31) + 30).to_be_bytes(),
        direct,
        via_cql,
        Some(after_epoch),
    );

    // 0 and u32::MAX are out of time_03::Date range, fails with an error, not panics
    assert_conversion(&0_u32.to_be_bytes(), direct, via_cql, None);
    assert_conversion(&u32::MAX.to_be_bytes(), direct, via_cql, None);
}

#[test]
fn test_deserialize_time() {
    // Time is an i64 - nanoseconds since midnight
    // in range 0..=86399999999999

    let max_time: i64 = 24 * 60 * 60 * 1_000_000_000 - 1;
    assert_eq!(max_time, 86399999999999);

    // Check that basic values are deserialized correctly
    for test_val in [0, 1, 18463, max_time].iter() {
        let bytes = make_bytes(&test_val.to_be_bytes());
        let cql_value: CqlValue =
            deserialize::<CqlValue>(&ColumnType::Native(Time), &bytes).unwrap();
        assert_eq!(cql_value, CqlValue::Time(CqlTime(*test_val)));
    }

    // Negative values cause an error
    // Values bigger than 86399999999999 cause an error
    for test_val in [-1, i64::MIN, max_time + 1, i64::MAX].iter() {
        let bytes = make_bytes(&test_val.to_be_bytes());
        deserialize::<CqlValue>(&ColumnType::Native(Time), &bytes).unwrap_err();
    }
}

#[cfg(feature = "chrono-04")]
#[test]
fn test_naive_time_04() {
    use chrono_04::NaiveTime;

    let col_type = ColumnType::Native(Time);
    let direct =
        |bytes: &Bytes| -> Option<NaiveTime> { deserialize::<NaiveTime>(&col_type, bytes).ok() };
    let via_cql = |bytes: &Bytes| -> Option<NaiveTime> {
        deserialize::<CqlTime>(&col_type, bytes)
            .ok()
            .and_then(|t| t.try_into().ok())
    };

    // 0 when converted to NaiveTime is 0:0:0.0
    let midnight = NaiveTime::from_hms_nano_opt(0, 0, 0, 0).unwrap();
    assert_conversion(&0i64.to_be_bytes(), direct, via_cql, Some(midnight));

    // 10:10:30.500,000,001
    let (h, m, s, n) = (10, 10, 30, 500_000_001);
    let mid_day = NaiveTime::from_hms_nano_opt(h, m, s, n).unwrap();
    let nanos = (h as i64 * 3600 + m as i64 * 60 + s as i64) * 1_000_000_000 + n as i64;
    assert_conversion(&nanos.to_be_bytes(), direct, via_cql, Some(mid_day));

    // 23:59:59.999,999,999
    let (h, m, s, n) = (23, 59, 59, 999_999_999);
    let max_time = NaiveTime::from_hms_nano_opt(h, m, s, n).unwrap();
    let nanos = (h as i64 * 3600 + m as i64 * 60 + s as i64) * 1_000_000_000 + n as i64;
    assert_conversion(&nanos.to_be_bytes(), direct, via_cql, Some(max_time));
}

#[cfg(feature = "time-03")]
#[test]
fn test_primitive_time_03() {
    use time_03::Time;

    let col_type = ColumnType::Native(Time);
    let direct = |bytes: &Bytes| -> Option<time_03::Time> {
        deserialize::<time_03::Time>(&col_type, bytes).ok()
    };
    let via_cql = |bytes: &Bytes| -> Option<time_03::Time> {
        deserialize::<CqlTime>(&col_type, bytes)
            .ok()
            .and_then(|t| t.try_into().ok())
    };

    // 0 when converted to time_03::Time is 0:0:0.0
    let midnight = Time::from_hms_nano(0, 0, 0, 0).unwrap();
    assert_conversion(&0i64.to_be_bytes(), direct, via_cql, Some(midnight));

    // 10:10:30.500,000,001
    let (h, m, s, n) = (10, 10, 30, 500_000_001);
    let mid_day = Time::from_hms_nano(h, m, s, n).unwrap();
    let nanos = (h as i64 * 3600 + m as i64 * 60 + s as i64) * 1_000_000_000 + n as i64;
    assert_conversion(&nanos.to_be_bytes(), direct, via_cql, Some(mid_day));

    // 23:59:59.999,999,999
    let (h, m, s, n) = (23, 59, 59, 999_999_999);
    let max_time = Time::from_hms_nano(h, m, s, n).unwrap();
    let nanos = (h as i64 * 3600 + m as i64 * 60 + s as i64) * 1_000_000_000 + n as i64;
    assert_conversion(&nanos.to_be_bytes(), direct, via_cql, Some(max_time));
}

#[test]
fn test_timestamp_deserialize() {
    // Timestamp is an i64 - milliseconds since unix epoch

    // Check that test values are deserialized correctly
    for test_val in &[0, -1, 1, 74568745, -4584658, i64::MIN, i64::MAX] {
        let bytes = make_bytes(&test_val.to_be_bytes());
        let cql_value: CqlValue =
            deserialize::<CqlValue>(&ColumnType::Native(Timestamp), &bytes).unwrap();
        assert_eq!(cql_value, CqlValue::Timestamp(CqlTimestamp(*test_val)));
    }
}

#[cfg(feature = "chrono-04")]
#[test]
fn test_datetime_04() {
    use chrono_04::{DateTime, NaiveDate, NaiveDateTime, NaiveTime, Utc};

    let col_type = ColumnType::Native(Timestamp);
    let direct = |bytes: &Bytes| -> Option<DateTime<Utc>> {
        deserialize::<DateTime<Utc>>(&col_type, bytes).ok()
    };
    let via_cql = |bytes: &Bytes| -> Option<DateTime<Utc>> {
        deserialize::<CqlTimestamp>(&col_type, bytes)
            .ok()
            .and_then(|ts| ts.try_into().ok())
    };

    // 0 when converted to DateTime is 1970-01-01 0:00:00.00
    let unix_epoch = DateTime::from_timestamp(0, 0).unwrap();
    assert_conversion(&0i64.to_be_bytes(), direct, via_cql, Some(unix_epoch));

    // When converted to NaiveDateTime, this is 1969-12-01 11:29:29.5
    let timestamp: i64 = -((((30 * 24 + 12) * 60 + 30) * 60 + 30) * 1000 + 500);
    let before_epoch = NaiveDateTime::new(
        NaiveDate::from_ymd_opt(1969, 12, 1).unwrap(),
        NaiveTime::from_hms_milli_opt(11, 29, 29, 500).unwrap(),
    )
    .and_utc();
    assert_conversion(
        &timestamp.to_be_bytes(),
        direct,
        via_cql,
        Some(before_epoch),
    );

    // When converted to NaiveDateTime, this is 1970-01-31 12:30:30.5
    let timestamp: i64 = (((30 * 24 + 12) * 60 + 30) * 60 + 30) * 1000 + 500;
    let after_epoch = NaiveDateTime::new(
        NaiveDate::from_ymd_opt(1970, 1, 31).unwrap(),
        NaiveTime::from_hms_milli_opt(12, 30, 30, 500).unwrap(),
    )
    .and_utc();
    assert_conversion(&timestamp.to_be_bytes(), direct, via_cql, Some(after_epoch));

    // i64::MIN and i64::MAX are out of DateTime range, fails with an error, not panics
    assert_conversion(&i64::MIN.to_be_bytes(), direct, via_cql, None);
    assert_conversion(&i64::MAX.to_be_bytes(), direct, via_cql, None);
}

#[cfg(feature = "time-03")]
#[test]
fn test_offset_datetime_03() {
    use time_03::{Date, Month::*, OffsetDateTime, PrimitiveDateTime, Time};

    let col_type = ColumnType::Native(Timestamp);
    let direct = |bytes: &Bytes| -> Option<OffsetDateTime> {
        deserialize::<OffsetDateTime>(&col_type, bytes).ok()
    };
    let via_cql = |bytes: &Bytes| -> Option<OffsetDateTime> {
        deserialize::<CqlTimestamp>(&col_type, bytes)
            .ok()
            .and_then(|ts| ts.try_into().ok())
    };

    // 0 when converted to OffsetDateTime is 1970-01-01 0:00:00.00
    let unix_epoch = OffsetDateTime::from_unix_timestamp(0).unwrap();
    assert_conversion(&0i64.to_be_bytes(), direct, via_cql, Some(unix_epoch));

    // When converted to OffsetDateTime, this is 1969-12-01 11:29:29.5
    let timestamp: i64 = -((((30 * 24 + 12) * 60 + 30) * 60 + 30) * 1000 + 500);
    let before_epoch = PrimitiveDateTime::new(
        Date::from_calendar_date(1969, December, 1).unwrap(),
        Time::from_hms_milli(11, 29, 29, 500).unwrap(),
    )
    .assume_utc();
    assert_conversion(
        &timestamp.to_be_bytes(),
        direct,
        via_cql,
        Some(before_epoch),
    );

    // When converted to OffsetDateTime, this is 1970-01-31 12:30:30.5
    let timestamp: i64 = (((30 * 24 + 12) * 60 + 30) * 60 + 30) * 1000 + 500;
    let after_epoch = PrimitiveDateTime::new(
        Date::from_calendar_date(1970, January, 31).unwrap(),
        Time::from_hms_milli(12, 30, 30, 500).unwrap(),
    )
    .assume_utc();
    assert_conversion(&timestamp.to_be_bytes(), direct, via_cql, Some(after_epoch));

    // i64::MIN and i64::MAX are out of OffsetDateTime range, fails with an error, not panics
    assert_conversion(&i64::MIN.to_be_bytes(), direct, via_cql, None);
    assert_conversion(&i64::MAX.to_be_bytes(), direct, via_cql, None);
}

#[test]
fn test_serialize_empty() {
    use crate::serialize::value::SerializeValue;
    let empty = CqlValue::Empty;
    let mut v = Vec::new();
    SerializeValue::serialize(
        &empty,
        &ColumnType::Native(NativeType::Ascii),
        CellWriter::new(&mut v),
    )
    .unwrap();

    assert_eq!(v, vec![0, 0, 0, 0]);
}

#[test]
fn test_duration_deserialize() {
    let bytes = make_bytes(&[0xc, 0x12, 0xe2, 0x8c, 0x39, 0xd2]);
    let cql_value: CqlValue =
        deserialize::<CqlValue>(&ColumnType::Native(Duration), &bytes).unwrap();
    assert_eq!(
        cql_value,
        CqlValue::Duration(CqlDuration {
            months: 6,
            days: 9,
            nanoseconds: 21372137
        })
    );
}

#[test]
fn test_deserialize_empty_payload() {
    for (test_type, res_cql) in [
        (ColumnType::Native(Ascii), CqlValue::Ascii("".to_owned())),
        (ColumnType::Native(Boolean), CqlValue::Empty),
        (ColumnType::Native(Blob), CqlValue::Blob(vec![])),
        (ColumnType::Native(NativeType::Counter), CqlValue::Empty),
        (ColumnType::Native(Date), CqlValue::Empty),
        (ColumnType::Native(Decimal), CqlValue::Empty),
        (ColumnType::Native(Double), CqlValue::Empty),
        (ColumnType::Native(Float), CqlValue::Empty),
        (ColumnType::Native(Int), CqlValue::Empty),
        (ColumnType::Native(BigInt), CqlValue::Empty),
        (ColumnType::Native(Text), CqlValue::Text("".to_owned())),
        (ColumnType::Native(Timestamp), CqlValue::Empty),
        (ColumnType::Native(Inet), CqlValue::Empty),
        (
            ColumnType::Collection {
                frozen: false,
                typ: CollectionType::List(Box::new(ColumnType::Native(Int))),
            },
            CqlValue::Empty,
        ),
        (
            ColumnType::Collection {
                frozen: false,
                typ: CollectionType::Map(
                    Box::new(ColumnType::Native(Int)),
                    Box::new(ColumnType::Native(Int)),
                ),
            },
            CqlValue::Empty,
        ),
        (
            ColumnType::Collection {
                frozen: false,
                typ: CollectionType::Set(Box::new(ColumnType::Native(Int))),
            },
            CqlValue::Empty,
        ),
        (
            ColumnType::UserDefinedType {
                frozen: false,
                definition: Arc::new(UserDefinedType {
                    name: "".into(),
                    keyspace: "".into(),
                    field_types: vec![],
                }),
            },
            CqlValue::Empty,
        ),
        (ColumnType::Native(SmallInt), CqlValue::Empty),
        (ColumnType::Native(TinyInt), CqlValue::Empty),
        (ColumnType::Native(Time), CqlValue::Empty),
        (ColumnType::Native(Timeuuid), CqlValue::Empty),
        (ColumnType::Tuple(vec![]), CqlValue::Empty),
        (ColumnType::Native(Uuid), CqlValue::Empty),
        (ColumnType::Native(Varint), CqlValue::Empty),
    ] {
        let cql_value: CqlValue = deserialize::<CqlValue>(&test_type, &make_bytes(&[])).unwrap();

        assert_eq!(cql_value, res_cql);
    }
}

#[test]
fn test_timeuuid_deserialize() {
    // A few random timeuuids generated manually
    let tests = [
        (
            "8e14e760-7fa8-11eb-bc66-000000000001",
            [
                0x8e, 0x14, 0xe7, 0x60, 0x7f, 0xa8, 0x11, 0xeb, 0xbc, 0x66, 0, 0, 0, 0, 0, 0x01,
            ],
        ),
        (
            "9b349580-7fa8-11eb-bc66-000000000001",
            [
                0x9b, 0x34, 0x95, 0x80, 0x7f, 0xa8, 0x11, 0xeb, 0xbc, 0x66, 0, 0, 0, 0, 0, 0x01,
            ],
        ),
        (
            "5d74bae0-7fa3-11eb-bc66-000000000001",
            [
                0x5d, 0x74, 0xba, 0xe0, 0x7f, 0xa3, 0x11, 0xeb, 0xbc, 0x66, 0, 0, 0, 0, 0, 0x01,
            ],
        ),
    ];

    for (uuid_str, uuid_bytes) in &tests {
        let cql_val: CqlValue =
            deserialize::<CqlValue>(&ColumnType::Native(Timeuuid), &make_bytes(uuid_bytes))
                .unwrap();

        match cql_val {
            CqlValue::Timeuuid(uuid) => {
                assert_eq!(uuid.as_bytes(), uuid_bytes);
                assert_eq!(CqlTimeuuid::from_str(uuid_str).unwrap(), uuid);
            }
            _ => panic!("Timeuuid parsed as wrong CqlValue"),
        }
    }
}

#[cfg(feature = "secrecy-10")]
#[test]
fn test_secret_010_box_deserialization() {
    use secrecy_10::{ExposeSecret, SecretBox};

    let num: i32 = 42;
    let serialized = serialize(&ColumnType::Native(Int), &num);
    let secret: SecretBox<i32> = deserialize(&ColumnType::Native(Int), &serialized).unwrap();

    assert_eq!(*secret.expose_secret(), num);
}

#[cfg(feature = "secrecy-10")]
#[test]
fn test_secret_010_string_deserialization() {
    use secrecy_10::{ExposeSecret, SecretString};

    let text = "hello secret";
    let serialized = serialize(&ColumnType::Native(Text), &text);
    let secret: SecretString = deserialize(&ColumnType::Native(Text), &serialized).unwrap();

    assert_eq!(secret.expose_secret(), text);
}

#[cfg(feature = "secrecy-10")]
#[test]
fn test_secret_010_slice_deserialization() {
    use secrecy_10::{ExposeSecret, SecretSlice};

    let vec = vec![1i32, 2, 3];
    let typ = ColumnType::Collection {
        frozen: false,
        typ: CollectionType::List(Box::new(ColumnType::Native(Int))),
    };
    let serialized = serialize(&typ, &vec);
    let secret: SecretSlice<i32> = deserialize(&typ, &serialized).unwrap();

    assert_eq!(secret.expose_secret(), &[1i32, 2, 3]);
}
