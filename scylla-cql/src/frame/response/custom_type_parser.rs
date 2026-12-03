//! Implementation of a parser for custom types in the CQL protocol.

use super::result::CollectionType;
use super::result::NativeType;
use super::result::{ColumnType, UserDefinedType};
use crate::frame::frame_errors::CustomTypeParseError;
use crate::utils::parse::ParseResult;
use crate::utils::parse::ParserState;
use itertools::Either;
use std::borrow::Cow;
use std::char;
use std::sync::Arc;

// Here the first parameter is a String, as it is converted from a hex byte array,
// so it will always be owned.
// The second parameter is read by the parser, it will always be borrowed.
// The first two parameters are trivially convertible to Cow, which is the type used in the UDT struct,
// however, a vector of strings would not be trivially convertible, so we put the Cow type here.
struct UDTParameters<'result> {
    type_name: String,
    keyspace: &'result str,
    field_types: Vec<(Cow<'result, str>, ColumnType<'result>)>,
}

// This parser is used to parse the type names in the CQL protocol.
// The logic is based on the ScyllaDB implementation.
// https://github.com/scylladb/scylladb/blob/f5125ffa18871ae74c08a4337c599009d5dd48a9/db/marshal/type_parser.cc

pub(crate) struct CustomTypeParser<'result> {
    parser: ParserState<'result>,
    /// This field is used to track whether we are currently parsing a frozen type.
    /// Being frozen flows down to all nested types, so we need to track it in the parser state.
    /// When we encounter a `FrozenType(...)`, this field is set to true for the duration
    /// of parsing the inner type, and then set back to false.
    frozen_context: bool,
}

impl<'result> CustomTypeParser<'result> {
    fn new(input: &'result str) -> CustomTypeParser<'result> {
        Self {
            parser: ParserState::new(input),
            frozen_context: false,
        }
    }

    fn get_first_char(&self) -> char {
        self.parser.s.chars().next().unwrap_or('\0')
    }

    fn accept_in_place(&mut self, s: &'static str) -> ParseResult<()> {
        self.parser = self.parser.accept(s)?;
        Ok(())
    }

    pub(crate) fn parse(input: &'result str) -> Result<ColumnType<'result>, CustomTypeParseError> {
        let mut parser = CustomTypeParser::new(input);
        let typ = parser.do_parse()?;
        if parser.parser.is_at_eof() {
            Ok(typ)
        } else {
            Err(CustomTypeParseError::UnexpectedTrailingCharacters(
                parser.parser.s.to_owned(),
            ))
        }
    }

    fn is_identifier_char(c: char) -> bool {
        c.is_alphanumeric() || c == '+' || c == '-' || c == '_' || c == '.' || c == '&'
    }

    fn read_next_identifier(&mut self) -> &'result str {
        let (res, parser) = self.parser.take_while(CustomTypeParser::is_identifier_char);
        self.parser = parser;
        res
    }

    fn skip_blank(&mut self) {
        self.parser = self.parser.skip_white()
    }

    // This functions skips blank spaces and, optionally, one comma.
    // This behavior is consistent with the ScyllaDB implementation.
    // See: https://github.com/scylladb/scylladb/blob/f5125ffa18871ae74c08a4337c599009d5dd48a9/db/marshal/type_parser.cc#L290
    fn skip_blank_and_comma(&mut self) {
        self.skip_blank();

        if let Ok(parser) = self.parser.accept(",") {
            self.parser = parser;
            self.skip_blank();
        }
    }

    fn get_simple_abstract_type(
        mut name: &'result str,
    ) -> Result<ColumnType<'result>, CustomTypeParseError> {
        name = name
            .strip_prefix("org.apache.cassandra.db.marshal.")
            .unwrap_or(name);

        let native = match name {
            "AsciiType" => NativeType::Ascii,
            "BooleanType" => NativeType::Boolean,
            "BytesType" => NativeType::Blob,
            "CounterColumnType" => NativeType::Counter,
            // Deprecated legacy timestamp type (8-byte millis). Not CQL `date`,
            // which is `SimpleDateType`. Servers report it as plain `timestamp`
            // at top level, so it can only appear nested in a custom type.
            "DateType" => NativeType::Timestamp,
            "DecimalType" => NativeType::Decimal,
            "DoubleType" => NativeType::Double,
            "DurationType" => NativeType::Duration,
            "FloatType" => NativeType::Float,
            "InetAddressType" => NativeType::Inet,
            "Int32Type" => NativeType::Int,
            "IntegerType" => NativeType::Varint,
            "LongType" => NativeType::BigInt,
            "SimpleDateType" => NativeType::Date,
            "ShortType" => NativeType::SmallInt,
            "UTF8Type" => NativeType::Text,
            "ByteType" => NativeType::TinyInt,
            "UUIDType" => NativeType::Uuid,
            "TimeUUIDType" => NativeType::Timeuuid,
            // Cassandra 5 reports it as the result type of e.g. `blobastimeuuid()`.
            // Its CQL type is `timeuuid` and it is serialized as a UUID.
            "LegacyTimeUUIDType" => NativeType::Timeuuid,
            "SmallIntType" => NativeType::SmallInt,
            "TinyIntType" => NativeType::TinyInt,
            "TimeType" => NativeType::Time,
            "TimestampType" => NativeType::Timestamp,
            _ => {
                return Err(CustomTypeParseError::UnknownSimpleCustomTypeName(
                    name.into(),
                ));
            }
        };
        Ok(ColumnType::Native(native))
    }

    fn get_type_parameters(
        &mut self,
    ) -> Result<
        impl Iterator<Item = Result<ColumnType<'result>, CustomTypeParseError>> + use<'result, '_>,
        CustomTypeParseError,
    > {
        if self.parser.is_at_eof() {
            return Ok(Either::Left(std::iter::empty()));
        }
        self.accept_in_place("(")
            .map_err(|_| CustomTypeParseError::UnexpectedCharacter(self.get_first_char(), '('))?;

        // Stop after the first error: the parser state doesn't advance on failure,
        // so continuing would yield the same error forever.
        let mut failed = false;
        Ok(Either::Right(std::iter::from_fn(move || {
            if failed {
                return None;
            }
            self.skip_blank_and_comma();
            if self.parser.is_at_eof() {
                failed = true;
                return Some(Err(CustomTypeParseError::UnexpectedEndOfInput));
            }
            let result = self.parser.accept(")");
            match result {
                Ok(parser) => {
                    self.parser = parser;
                    None
                }
                Err(_) => {
                    let parsed = self.do_parse();
                    failed = parsed.is_err();
                    Some(parsed)
                }
            }
        })))
    }

    fn get_vector_parameters(
        &mut self,
    ) -> Result<(ColumnType<'result>, u16), CustomTypeParseError> {
        self.accept_in_place("(")
            .map_err(|_| CustomTypeParseError::UnexpectedCharacter(self.get_first_char(), '('))?;

        self.skip_blank_and_comma();
        // This happens when no parameters are provided.
        // See: https://github.com/scylladb/scylladb/blob/f5125ffa18871ae74c08a4337c599009d5dd48a9/db/marshal/type_parser.cc#L290
        if self.parser.accept(")").is_ok() {
            return Err(CustomTypeParseError::InvalidParameterCount {
                actual: 0,
                expected: 2,
            });
        }

        let typ = self.do_parse()?;
        self.skip_blank_and_comma();
        let (len, parser) = self
            .parser
            .parse_u16()
            .map_err(|err| CustomTypeParseError::IntegerParseError(err.get_cause()))?;
        self.parser = parser;
        self.accept_in_place(")")
            .map_err(|_| CustomTypeParseError::UnexpectedCharacter(self.get_first_char(), ')'))?;
        Ok((typ, len))
    }

    /// Parse a string of hexadecimal representation of bytes into a byte vector.
    fn from_hex(s: &'result str) -> Result<Vec<u8>, CustomTypeParseError> {
        for c in s.chars() {
            if !c.is_ascii_hexdigit() {
                return Err(CustomTypeParseError::BadHexString(s.to_owned()));
            }
        }
        let (chunks, remainder) = s.as_bytes().as_chunks::<2>();
        if !remainder.is_empty() {
            return Err(CustomTypeParseError::BadHexString(s.to_owned()));
        }
        let bytes: Vec<_> = chunks
            .iter()
            .map(|chunk| {
                // Safety: All characters were checked to be valid ASCII hexdigits,
                // so two-byte chunks are valid ASCII strings, too.
                u8::from_str_radix(std::str::from_utf8(chunk).unwrap(), 16)
            })
            .collect::<Result<_, _>>()
            .map_err(|_| CustomTypeParseError::BadHexString(s.to_owned()))?;
        Ok(bytes)
    }

    fn get_udt_parameters(&mut self) -> Result<UDTParameters<'result>, CustomTypeParseError> {
        self.accept_in_place("(")
            .map_err(|_| CustomTypeParseError::UnexpectedCharacter(self.get_first_char(), '('))?;

        self.skip_blank_and_comma();
        let keyspace = self.read_next_identifier();
        self.skip_blank_and_comma();
        let hex_name = CustomTypeParser::from_hex(self.read_next_identifier())?;
        let name = String::from_utf8(hex_name)
            .map_err(|err| CustomTypeParseError::InvalidUtf8(err.into_bytes()))?;
        let mut fields = Vec::new();
        loop {
            self.skip_blank_and_comma();
            if self.parser.is_at_eof() {
                return Err(CustomTypeParseError::UnexpectedEndOfInput);
            }
            let result = self.parser.accept(")");
            match result {
                Ok(parser) => {
                    self.parser = parser;
                    return Ok(UDTParameters {
                        keyspace,
                        type_name: name,
                        field_types: fields,
                    });
                }
                Err(_) => {
                    let field_hex = CustomTypeParser::from_hex(self.read_next_identifier())?;
                    let field_name = String::from_utf8(field_hex)
                        .map_err(|err| CustomTypeParseError::InvalidUtf8(err.into_bytes()))?;
                    self.accept_in_place(":").map_err(|_| {
                        CustomTypeParseError::UnexpectedCharacter(self.get_first_char(), ':')
                    })?;
                    let field_type = self.do_parse()?;
                    fields.push((Cow::Owned(field_name), field_type));
                }
            }
        }
    }

    /// Parses N type parameters and return an array with them.
    /// This function tries to parse ALL type parameters, however many there are.
    /// If any fails to parse, this error is returned.
    /// `InvalidParameterCount` is returned if all parameters parsed successfully,
    /// but there is a wrong number of them.
    fn get_n_type_parameters<const N: usize>(
        &mut self,
    ) -> Result<[ColumnType<'result>; N], CustomTypeParseError> {
        let mut backup = Self {
            parser: self.parser,
            frozen_context: self.frozen_context,
        };

        // First parse error is returned by process_results; otherwise the closure
        // sees only the Ok values.
        let collected = itertools::process_results(self.get_type_parameters()?, |params| {
            itertools::Itertools::collect_array::<N>(params)
        })?;

        collected.ok_or_else(|| {
            // Wrong count. Re-parse to count (error path only).
            // unwrap(): get_type_parameters() already worked above, so it will work here as well.
            let actual_result =
                itertools::process_results(backup.get_type_parameters().unwrap(), |p| p.count());
            match actual_result {
                Err(e) => e,
                Ok(actual) => CustomTypeParseError::InvalidParameterCount {
                    actual,
                    expected: N,
                },
            }
        })
    }

    fn get_complex_abstract_type(
        &mut self,
        mut name: &'result str,
    ) -> Result<ColumnType<'result>, CustomTypeParseError> {
        name = name
            .strip_prefix("org.apache.cassandra.db.marshal.")
            .unwrap_or(name);

        match name {
            "ListType" => {
                let [element_type] = self.get_n_type_parameters::<1>()?;
                Ok(ColumnType::Collection {
                    frozen: self.frozen_context,
                    typ: CollectionType::List(Box::new(element_type)),
                })
            }
            "SetType" => {
                let [element_type] = self.get_n_type_parameters::<1>()?;
                Ok(ColumnType::Collection {
                    frozen: self.frozen_context,
                    typ: CollectionType::Set(Box::new(element_type)),
                })
            }
            "MapType" => {
                let [key_type, value_type] = self.get_n_type_parameters::<2>()?;
                Ok(ColumnType::Collection {
                    frozen: self.frozen_context,
                    typ: CollectionType::Map(Box::new(key_type), Box::new(value_type)),
                })
            }
            "TupleType" => {
                let params = self
                    .get_type_parameters()?
                    .collect::<Result<Vec<_>, CustomTypeParseError>>()?;
                if params.is_empty() {
                    return Err(CustomTypeParseError::InvalidParameterCount {
                        actual: 0,
                        expected: 1,
                    });
                }
                Ok(ColumnType::Tuple(params))
            }
            "VectorType" => {
                let (typ, len) = self.get_vector_parameters()?;
                Ok(ColumnType::Vector {
                    typ: Box::new(typ),
                    dimensions: len,
                })
            }
            "UserType" => {
                let params = self.get_udt_parameters()?;
                Ok(ColumnType::UserDefinedType {
                    frozen: self.frozen_context,
                    definition: Arc::new(UserDefinedType {
                        name: params.type_name.into(),
                        keyspace: params.keyspace.into(),
                        field_types: params.field_types,
                    }),
                })
            }
            "FrozenType" => {
                // Frozeness flows down to all nested types.
                //
                // In my tests, ScyllaDB always wraps the inner collection types in FrozenType anyway.
                // Given CQL definition:
                // > vector<frozen<list<set<int>>>, 3>
                // The type string received is (omitting the `org.apache.cassandra.db.marshal.` prefix for brevity):
                // > VectorType(FrozenType(ListType(FrozenType(SetType(Int32Type)))))
                //
                // But it logically could omit the inner FrozenType wrappers, so we need to handle that case as well
                // (by pushing `frozen` flag as `true` down the parsing process).

                let previous_frozen_context = self.frozen_context;
                self.frozen_context = true;

                let result = self.get_n_type_parameters::<1>();

                self.frozen_context = previous_frozen_context;
                let [inner] = result?;
                Ok(inner)
            }
            name => Err(CustomTypeParseError::UnknownComplexCustomTypeName(
                name.into(),
            )),
        }
    }

    fn do_parse(&mut self) -> Result<ColumnType<'result>, CustomTypeParseError> {
        self.skip_blank();

        let mut name = self.read_next_identifier();

        // Not sure why do we return blob, however this code is ripped from ScyllaDB codebase and they do it this way.
        // See: https://github.com/scylladb/scylladb/commit/f9b83e299e0c8f6bb5b8084afd6eb6c84e5a9b24
        if name.is_empty() {
            if !self.parser.is_at_eof() {
                return Err(CustomTypeParseError::UnknownComplexCustomTypeName(
                    self.parser.s.into(),
                ));
            }
            return Ok(ColumnType::Native(NativeType::Blob));
        }

        // Type can be prefixed by a hex number, which is ignored.
        // See the reasoning here: https://github.com/scylladb/scylladb/commit/85be9f55e8d7692ef4d17458d21049e565ba3680
        let result = self.parser.accept(":");
        if let Ok(parser) = result {
            self.parser = parser;
            usize::from_str_radix(name, 16)
                .map_err(|_| CustomTypeParseError::BadHexString(name.to_owned()))?;
            name = self.read_next_identifier();
        }

        // If we go the simple-type route, we want to treat any trailing characters as errors,
        // so we need to restore the parser to the state pre-blank-skip.
        let parser_before_params = self.parser;
        // Skipping blank here doesn't seem to serve much purpose, but Scylla does that
        // in their parser: https://github.com/scylladb/scylladb/blob/7a9546f46fd2d95c5abb08a33f44683ef7dc2c1c/db/marshal/type_parser.cc#L83
        // We just do the same - there should be no harm done by this.
        self.skip_blank();
        let result = self.parser.accept("(");
        match result {
            // Here we do not change the parser state, because we want to keep the state as it was before the accept.
            Ok(_) => self.get_complex_abstract_type(name),
            Err(_) => {
                self.parser = parser_before_params;
                CustomTypeParser::get_simple_abstract_type(name)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use crate::frame::frame_errors::CustomTypeParseError;
    use crate::frame::response::custom_type_parser::CustomTypeParser;
    use crate::frame::response::result::{CollectionType, ColumnType, NativeType, UserDefinedType};
    use crate::utils::parse::ParseErrorCause;

    #[test]
    fn test_custom_cassandra_type_parser() {
        let tests = vec![
            (
                "org.apache.cassandra.db.marshal.VectorType(org.apache.cassandra.db.marshal.Int32Type, 5)",
                ColumnType::Vector {
                    typ: Box::new(ColumnType::Native(NativeType::Int)),
                    dimensions: 5,
                },
            ),
            (
                "636f6c756d6e:org.apache.cassandra.db.marshal.ListType(org.apache.cassandra.db.marshal.Int32Type)",
                ColumnType::Collection {
                    frozen: false,
                    typ: CollectionType::List(Box::new(ColumnType::Native(NativeType::Int))),
                },
            ),
            (
                "org.apache.cassandra.db.marshal.SetType(org.apache.cassandra.db.marshal.Int32Type)",
                ColumnType::Collection {
                    frozen: false,
                    typ: CollectionType::Set(Box::new(ColumnType::Native(NativeType::Int))),
                },
            ),
            (
                "org.apache.cassandra.db.marshal.MapType(org.apache.cassandra.db.marshal.Int32Type,org.apache.cassandra.db.marshal.Int32Type)",
                ColumnType::Collection {
                    frozen: false,
                    typ: CollectionType::Map(
                        Box::new(ColumnType::Native(NativeType::Int)),
                        Box::new(ColumnType::Native(NativeType::Int)),
                    ),
                },
            ),
            (
                "org.apache.cassandra.db.marshal.DurationType",
                ColumnType::Native(NativeType::Duration),
            ),
            (
                "org.apache.cassandra.db.marshal.TimeUUIDType",
                ColumnType::Native(NativeType::Timeuuid),
            ),
            // Cassandra 5 uses it as the result type of `blobastimeuuid()`.
            (
                "org.apache.cassandra.db.marshal.LegacyTimeUUIDType",
                ColumnType::Native(NativeType::Timeuuid),
            ),
            (
                "org.apache.cassandra.db.marshal.TupleType(org.apache.cassandra.db.marshal.Int32Type,org.apache.cassandra.db.marshal.Int32Type)",
                ColumnType::Tuple(vec![
                    ColumnType::Native(NativeType::Int),
                    ColumnType::Native(NativeType::Int),
                ]),
            ),
            (
                "org.apache.cassandra.db.marshal.UserType(keyspace1,61646472657373,737472656574:org.apache.cassandra.db.marshal.UTF8Type,63697479:org.apache.cassandra.db.marshal.UTF8Type,7a6970:org.apache.cassandra.db.marshal.Int32Type)",
                ColumnType::UserDefinedType {
                    frozen: false,
                    definition: Arc::new(UserDefinedType {
                        name: "address".into(),
                        keyspace: "keyspace1".into(),
                        field_types: vec![
                            ("street".into(), ColumnType::Native(NativeType::Text)),
                            ("city".into(), ColumnType::Native(NativeType::Text)),
                            ("zip".into(), ColumnType::Native(NativeType::Int)),
                        ],
                    }),
                },
            ),
            (
                "org.apache.cassandra.db.marshal.MapType(org.apache.cassandra.db.marshal.Int32Type, org.apache.cassandra.db.marshal.TupleType(org.apache.cassandra.db.marshal.Int32Type,org.apache.cassandra.db.marshal.Int32Type))",
                ColumnType::Collection {
                    frozen: false,
                    typ: CollectionType::Map(
                        Box::new(ColumnType::Native(NativeType::Int)),
                        Box::new(ColumnType::Tuple(vec![
                            ColumnType::Native(NativeType::Int),
                            ColumnType::Native(NativeType::Int),
                        ])),
                    ),
                },
            ),
            // Frozen collection inside vector.
            (
                "org.apache.cassandra.db.marshal.VectorType(org.apache.cassandra.db.marshal.FrozenType(org.apache.cassandra.db.marshal.SetType(org.apache.cassandra.db.marshal.Int32Type)), 3)",
                ColumnType::Vector {
                    typ: Box::new(ColumnType::Collection {
                        frozen: true,
                        typ: CollectionType::Set(Box::new(ColumnType::Native(NativeType::Int))),
                    }),
                    dimensions: 3,
                },
            ),
            // Frozen collection inside another frozen collection, inside vector.
            (
                "org.apache.cassandra.db.marshal.VectorType(org.apache.cassandra.db.marshal.FrozenType(org.apache.cassandra.db.marshal.SetType(org.apache.cassandra.db.marshal.FrozenType(org.apache.cassandra.db.marshal.SetType(org.apache.cassandra.db.marshal.Int32Type)))), 3)",
                ColumnType::Vector {
                    typ: Box::new(ColumnType::Collection {
                        frozen: true,
                        typ: CollectionType::Set(Box::new(ColumnType::Collection {
                            frozen: true,
                            typ: CollectionType::Set(Box::new(ColumnType::Native(NativeType::Int))),
                        })),
                    }),
                    dimensions: 3,
                },
            ),
            // Tuple: non-frozen collection, frozen collection, non-frozen collection, frozen collection.
            // Tests that frozen context is correctly set and unset.
            (
                "org.apache.cassandra.db.marshal.TupleType(\
                   org.apache.cassandra.db.marshal.SetType(org.apache.cassandra.db.marshal.Int32Type),\
                   org.apache.cassandra.db.marshal.FrozenType(org.apache.cassandra.db.marshal.SetType(org.apache.cassandra.db.marshal.Int32Type)),\
                   org.apache.cassandra.db.marshal.SetType(org.apache.cassandra.db.marshal.Int32Type),\
                   org.apache.cassandra.db.marshal.FrozenType(org.apache.cassandra.db.marshal.SetType(org.apache.cassandra.db.marshal.Int32Type)),\
                )",
                ColumnType::Tuple(vec![
                    ColumnType::Collection {
                        frozen: false,
                        typ: CollectionType::Set(Box::new(ColumnType::Native(NativeType::Int))),
                    },
                    ColumnType::Collection {
                        frozen: true,
                        typ: CollectionType::Set(Box::new(ColumnType::Native(NativeType::Int))),
                    },
                    ColumnType::Collection {
                        frozen: false,
                        typ: CollectionType::Set(Box::new(ColumnType::Native(NativeType::Int))),
                    },
                    ColumnType::Collection {
                        frozen: true,
                        typ: CollectionType::Set(Box::new(ColumnType::Native(NativeType::Int))),
                    },
                ]),
            ),
        ];

        for (input, expected) in tests {
            assert_eq!(CustomTypeParser::parse(input), Ok(expected));
        }
    }

    #[test]
    fn test_date_type_and_simple_date_type() {
        // Legacy `DateType` is a timestamp; CQL date is `SimpleDateType`.
        let tests = vec![
            (
                "org.apache.cassandra.db.marshal.DateType",
                ColumnType::Native(NativeType::Timestamp),
            ),
            (
                "org.apache.cassandra.db.marshal.VectorType(org.apache.cassandra.db.marshal.DateType, 2)",
                ColumnType::Vector {
                    typ: Box::new(ColumnType::Native(NativeType::Timestamp)),
                    dimensions: 2,
                },
            ),
            (
                "org.apache.cassandra.db.marshal.SimpleDateType",
                ColumnType::Native(NativeType::Date),
            ),
        ];

        for (input, expected) in tests {
            assert_eq!(CustomTypeParser::parse(input), Ok(expected));
        }
    }

    #[test]
    fn test_custom_cassandra_type_parser_errors() {
        assert_eq!(
            CustomTypeParser::parse("org.apache.cassandra.db.marshal.RandomType"),
            Err(CustomTypeParseError::UnknownSimpleCustomTypeName(
                "RandomType".to_string()
            ))
        );

        assert_eq!(
            CustomTypeParser::parse("org.apache.cassandra.db.marshal.RandomType()"),
            Err(CustomTypeParseError::UnknownComplexCustomTypeName(
                "RandomType".to_string()
            ))
        );

        assert_eq!(
            CustomTypeParser::parse(
                "org.apache.cassandra.db.marshal.MapType(org.apache.cassandra.db.marshal.Int32Type)"
            ),
            Err(CustomTypeParseError::InvalidParameterCount {
                actual: 1,
                expected: 2
            })
        );

        assert_eq!(
            CustomTypeParser::parse(
                "org.apache.cassandra.db.marshal.UserType(keyspace1,gg,org.apache.cassandra.db.marshal.UTF8Type,org.apache.cassandra.db.marshal.UTF8Type,org.apache.cassandra.db.marshal.Int32Type)"
            ),
            Err(CustomTypeParseError::BadHexString("gg".to_string()))
        );

        assert_eq!(
            CustomTypeParser::parse(
                "org.apache.cassandra.db.marshal.UserType(keyspace1,ff,org.apache.cassandra.db.marshal.UTF8Type,org.apache.cassandra.db.marshal.UTF8Type,org.apache.cassandra.db.marshal.Int32Type)"
            ),
            Err(CustomTypeParseError::InvalidUtf8(vec![0xff]))
        );

        assert_eq!(
            CustomTypeParser::parse(
                "org.apache.cassandra.db.marshal.TupleType(org.apache.cassandra.db.marshal.Int32Type"
            ),
            Err(CustomTypeParseError::UnexpectedEndOfInput)
        );

        assert_eq!(
            CustomTypeParser::parse(
                "org.apache.cassandra.db.marshal.UserType(keyspace1,61646472657373,737472656574#org.apache.cassandra.db.marshal.UTF8Type)"
            ),
            Err(CustomTypeParseError::UnexpectedCharacter('#', ':'))
        );

        assert_eq!(
            CustomTypeParser::parse(
                "org.apache.cassandra.db.marshal.VectorType(org.apache.cassandra.db.marshal.Int32Type, asdf)"
            ),
            Err(CustomTypeParseError::IntegerParseError(
                ParseErrorCause::Other("Expected 16-bit unsigned integer")
            ))
        );

        // Malformed hex prefix before `:` should return an error, not be silently ignored.
        assert_eq!(
            CustomTypeParser::parse("zz:org.apache.cassandra.db.marshal.Int32Type"),
            Err(CustomTypeParseError::BadHexString("zz".to_string()))
        );

        assert_eq!(
            CustomTypeParser::parse("org.apache.cassandra.db.marshal.Int32Type garbage"),
            Err(CustomTypeParseError::UnexpectedTrailingCharacters(
                " garbage".to_string()
            ))
        );

        assert_eq!(
            CustomTypeParser::parse(
                "org.apache.cassandra.db.marshal.ListType(org.apache.cassandra.db.marshal.Int32Type)garbage"
            ),
            Err(CustomTypeParseError::UnexpectedTrailingCharacters(
                "garbage".to_string()
            ))
        );
    }

    #[test]
    fn custom_cassandra_type_parser_rejects_trailing_whitespace() {
        assert_eq!(
            CustomTypeParser::parse("org.apache.cassandra.db.marshal.Int32Type \t\n"),
            Err(CustomTypeParseError::UnexpectedTrailingCharacters(
                " \t\n".to_string()
            ))
        );

        assert_eq!(
            CustomTypeParser::parse(
                "org.apache.cassandra.db.marshal.ListType(org.apache.cassandra.db.marshal.Int32Type) \t\n",
            ),
            Err(CustomTypeParseError::UnexpectedTrailingCharacters(
                " \t\n".to_string()
            ))
        );
    }

    // Vefifies that whitespace between type name and opening comma of type params
    // is accepted for complex type, in line with Scylla own parser.
    #[test]
    fn custom_cassandra_type_parser_accepts_middle_whitespace_for_complex() {
        assert_eq!(
            CustomTypeParser::parse(
                "org.apache.cassandra.db.marshal.ListType  (org.apache.cassandra.db.marshal.Int32Type) \t\n",
            ),
            Err(CustomTypeParseError::UnexpectedTrailingCharacters(
                " \t\n".to_string()
            ))
        );
    }

    // Regression test: these inputs used to make the parser loop forever.
    #[test]
    fn test_malformed_collection_types_return_errors() {
        for name in ["ListType", "SetType", "MapType", "FrozenType"] {
            let prefix = format!("org.apache.cassandra.db.marshal.{name}");
            let int = "org.apache.cassandra.db.marshal.Int32Type";

            // Missing closing paren.
            assert_eq!(
                CustomTypeParser::parse(&format!("{prefix}({int}")),
                Err(CustomTypeParseError::UnexpectedEndOfInput),
                "{name}: missing paren",
            );
            // Nothing after the opening paren.
            assert_eq!(
                CustomTypeParser::parse(&format!("{prefix}(")),
                Err(CustomTypeParseError::UnexpectedEndOfInput),
                "{name}: only opening paren",
            );
            // Parameter that is not a valid identifier.
            assert_eq!(
                CustomTypeParser::parse(&format!("{prefix}(#)")),
                Err(CustomTypeParseError::UnknownComplexCustomTypeName(
                    "#)".into()
                )),
                "{name}: bad character",
            );
        }
    }
}
