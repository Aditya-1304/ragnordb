//! Deterministic storage encoding for SQL rows and values
//!
//! protobuf remains the durable abd cross node message format
//! this module defines the canonical byte representation stored as
//! row payloads by the storage layer
//!
//! row format v1:
//! ```text
//! [version: u8]
//! [value_count: u32 big-endian]
//! [encoded_value...]
//! ```
//!
//! value formats:
//!
//! ```text
//! NULL  = [tag]
//! INT   = [tag][i64 big-endian]
//! TEXT  = [tag][length: u32 big-endian][UTF-8 bytes]
//! BOOL  = [tag][0 or 1]
//! ```
//!
//! Decoders reject trailing, truncated and non canonical input so corrupted
//! storage bytes cannot silently produce a different logical row
//! Encoding errors represent invalid caller input. Decoding errors represent
//! corrupt internal bytes and therefore return `Error::CorruptData`.

use crate::codec::{Row, Value};
use crate::decimal::Decimal;
use crate::{Error, Result};

const ROW_FORMAT_VERSION: u8 = 1;

const VALUE_TAG_NULL: u8 = 0x00;
const VALUE_TAG_INT: u8 = 0x01;
const VALUE_TAG_TEXT: u8 = 0x02;
const VALUE_TAG_BOOL: u8 = 0x03;
const VALUE_TAG_DECIMAL: u8 = 0x04;

/// Encode one SQL value into its deterministic storage representation
pub fn encode_value(value: &Value) -> Result<Vec<u8>> {
    let mut output = Vec::new();
    encode_value_into(value, &mut output)?;

    Ok(output)
}

/// this decodes one complete SQL value
///
/// trailing byte sare rejected cause accepting them would make multiple
/// byte sequences represent the same logical value
pub fn decode_value(bytes: &[u8]) -> Result<Value> {
    let mut decoder = Decoder::new(bytes, "value");
    let value = decode_value_from(&mut decoder)?;

    decoder.finish()?;
    Ok(value)
}

/// this encodes a complete SQL row
///
/// Values are encoded in their existing row-layout. the encoder does not
/// reorder cells or applu schema dependent transformation
pub fn encode_row(row: &Row) -> Result<Vec<u8>> {
    let value_count = u32::try_from(row.values.len())
        .map_err(|_| Error::InvalidArgument("row contsins too may values to encode".to_string()))?;
    let mut output = Vec::new();
    output.push(ROW_FORMAT_VERSION);
    output.extend_from_slice(&value_count.to_be_bytes());

    for value in &row.values {
        encode_value_into(value, &mut output)?;
    }

    Ok(output)
}

/// this decodes one complete row from its canonical storage representation
pub fn decode_row(bytes: &[u8]) -> Result<Row> {
    let mut decoder = Decoder::new(bytes, "row");

    let version = decoder.read_u8()?;

    if version != ROW_FORMAT_VERSION {
        return Err(corrupt_encoding(
            "row",
            format!("unsupported format version {version}"),
        ));
    }
    let value_count = decoder.read_u32()? as usize;

    // Every encoded value requires at least one tag byte. Validate the count
    // before reserving memory so corrupt input cannot request an allocation
    // larger than the encoded payload could possibly contain.
    if value_count > decoder.remaining() {
        return Err(corrupt_encoding(
            "row",
            format!(
                "value count {value_count} exceeds remaining encoded bytes {}",
                decoder.remaining()
            ),
        ));
    }

    let mut values = Vec::with_capacity(value_count);

    for _ in 0..value_count {
        values.push(decode_value_from(&mut decoder)?);
    }

    decoder.finish()?;

    Ok(Row { values })
}

/// Append one value to an existing row or value buffer.
fn encode_value_into(value: &Value, output: &mut Vec<u8>) -> Result<()> {
    match value {
        Value::Null => {
            output.push(VALUE_TAG_NULL);
        }
        Value::Int(value) => {
            output.push(VALUE_TAG_INT);
            output.extend_from_slice(&value.to_be_bytes());
        }
        Value::Text(value) => {
            let length = u32::try_from(value.len()).map_err(|_| {
                Error::InvalidArgument("TEXT value is too large to encode".to_string())
            })?;

            output.push(VALUE_TAG_TEXT);
            output.extend_from_slice(&length.to_be_bytes());
            output.extend_from_slice(value.as_bytes());
        }
        Value::Bool(value) => {
            output.push(VALUE_TAG_BOOL);
            output.push(u8::from(*value));
        }
        Value::Decimal(value) => {
            output.push(VALUE_TAG_DECIMAL);
            output.extend_from_slice(&value.raw().to_be_bytes());
        }
    }

    Ok(())
}

/// Decode one value from the decoder's current position.
fn decode_value_from(decoder: &mut Decoder<'_>) -> Result<Value> {
    match decoder.read_u8()? {
        VALUE_TAG_NULL => Ok(Value::Null),

        VALUE_TAG_INT => {
            let bytes = decoder.read_exact(8)?;
            let mut encoded = [0_u8; 8];

            encoded.copy_from_slice(bytes);

            Ok(Value::Int(i64::from_be_bytes(encoded)))
        }

        VALUE_TAG_TEXT => {
            let length = decoder.read_u32()? as usize;
            let bytes = decoder.read_exact(length)?;

            let text = std::str::from_utf8(bytes).map_err(|error| {
                corrupt_encoding(
                    decoder.context,
                    format!("TEXT value is not valid UTF-8: {error}"),
                )
            })?;

            Ok(Value::Text(text.to_string()))
        }

        VALUE_TAG_BOOL => {
            let encoded = decoder.read_u8()?;

            match encoded {
                0 => Ok(Value::Bool(false)),
                1 => Ok(Value::Bool(true)),
                other => Err(corrupt_encoding(
                    decoder.context,
                    format!("invalid BOOL payload {other}"),
                )),
            }
        }

        VALUE_TAG_DECIMAL => {
            let mut encoded = [0_u8; 16];
            encoded.copy_from_slice(decoder.read_exact(16)?);
            Ok(Value::Decimal(Decimal::from_raw(i128::from_be_bytes(
                encoded,
            ))))
        }

        tag => Err(corrupt_encoding(
            decoder.context,
            format!("unknown value tag 0x{tag:02x}"),
        )),
    }
}

/// Bounds-checked cursor used by the storage decoders.
struct Decoder<'a> {
    bytes: &'a [u8],
    position: usize,
    context: &'static str,
}

impl<'a> Decoder<'a> {
    fn new(bytes: &'a [u8], context: &'static str) -> Self {
        Self {
            bytes,
            position: 0,
            context,
        }
    }

    /// Return the number of unread bytes.
    fn remaining(&self) -> usize {
        self.bytes.len() - self.position
    }

    fn read_u8(&mut self) -> Result<u8> {
        Ok(self.read_exact(1)?[0])
    }

    fn read_u32(&mut self) -> Result<u32> {
        let bytes = self.read_exact(4)?;
        let mut encoded = [0_u8; 4];

        encoded.copy_from_slice(bytes);

        Ok(u32::from_be_bytes(encoded))
    }

    fn read_exact(&mut self, length: usize) -> Result<&'a [u8]> {
        let end = self
            .position
            .checked_add(length)
            .ok_or_else(|| corrupt_encoding(self.context, "encoded length overflow"))?;

        if end > self.bytes.len() {
            return Err(corrupt_encoding(
                self.context,
                format!(
                    "truncated input at byte {}, needed {} more bytes",
                    self.position,
                    end - self.bytes.len()
                ),
            ));
        }

        let result = &self.bytes[self.position..end];
        self.position = end;

        Ok(result)
    }

    fn finish(&self) -> Result<()> {
        if self.position != self.bytes.len() {
            return Err(corrupt_encoding(
                self.context,
                format!(
                    "{} trailing bytes after encoded value",
                    self.bytes.len() - self.position
                ),
            ));
        }

        Ok(())
    }
}

fn corrupt_encoding(context: &str, message: impl std::fmt::Display) -> Error {
    Error::CorruptData(format!("invalid {context} encoding: {message}"))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_values() -> Vec<Value> {
        vec![
            Value::Null,
            Value::Int(i64::MIN),
            Value::Int(-1),
            Value::Int(0),
            Value::Int(i64::MAX),
            Value::Text(String::new()),
            Value::Text("Ada Lovelace".to_string()),
            Value::Text("RagnorDB 🦀".to_string()),
            Value::Bool(false),
            Value::Bool(true),
        ]
    }

    #[test]
    fn every_value_type_roundtrips() {
        for value in sample_values() {
            let encoded = encode_value(&value).unwrap();
            let decoded = decode_value(&encoded).unwrap();

            assert_eq!(decoded, value);
        }
    }

    #[test]
    fn integer_value_has_stable_bytes() {
        assert_eq!(
            encode_value(&Value::Int(1)).unwrap(),
            vec![
                VALUE_TAG_INT,
                0x00,
                0x00,
                0x00,
                0x00,
                0x00,
                0x00,
                0x00,
                0x01,
            ]
        );
    }

    #[test]
    fn text_value_has_stable_bytes() {
        assert_eq!(
            encode_value(&Value::Text("Ada".to_string())).unwrap(),
            vec![VALUE_TAG_TEXT, 0x00, 0x00, 0x00, 0x03, b'A', b'd', b'a',]
        );
    }

    #[test]
    fn mixed_row_has_stable_bytes() {
        let row = Row {
            values: vec![
                Value::Int(-42),
                Value::Text("Ada".to_string()),
                Value::Bool(true),
                Value::Null,
            ],
        };

        assert_eq!(
            encode_row(&row).unwrap(),
            vec![
                ROW_FORMAT_VERSION,
                0x00,
                0x00,
                0x00,
                0x04,
                VALUE_TAG_INT,
                0xff,
                0xff,
                0xff,
                0xff,
                0xff,
                0xff,
                0xff,
                0xd6,
                VALUE_TAG_TEXT,
                0x00,
                0x00,
                0x00,
                0x03,
                b'A',
                b'd',
                b'a',
                VALUE_TAG_BOOL,
                0x01,
                VALUE_TAG_NULL,
            ]
        );
    }

    #[test]
    fn mixed_row_roundtrips() {
        let row = Row {
            values: vec![
                Value::Int(-42),
                Value::Text("Ada".to_string()),
                Value::Bool(true),
                Value::Null,
            ],
        };

        let encoded = encode_row(&row).unwrap();
        let decoded = decode_row(&encoded).unwrap();

        assert_eq!(decoded, row);
    }

    #[test]
    fn empty_row_roundtrips() {
        let row = Row { values: vec![] };

        let encoded = encode_row(&row).unwrap();
        let decoded = decode_row(&encoded).unwrap();

        assert_eq!(decoded, row);
    }

    #[test]
    fn different_row_orders_produce_different_bytes() {
        let first = Row {
            values: vec![Value::Int(1), Value::Int(2)],
        };

        let second = Row {
            values: vec![Value::Int(2), Value::Int(1)],
        };

        assert_ne!(encode_row(&first).unwrap(), encode_row(&second).unwrap());
    }

    #[test]
    fn rejects_impossible_row_value_count() {
        let bytes = [ROW_FORMAT_VERSION, 0xff, 0xff, 0xff, 0xff];

        let error = decode_row(&bytes).unwrap_err();

        assert!(matches!(error, Error::CorruptData(_)));
        assert!(error.to_string().contains("value count"));
    }

    #[test]
    fn rejects_unknown_row_version_as_corruption() {
        let bytes = [99, 0, 0, 0, 0];

        let error = decode_row(&bytes).unwrap_err();

        assert!(matches!(error, Error::CorruptData(_)));
        assert!(error.to_string().contains("unsupported format version 99"));
    }

    #[test]
    fn rejects_unknown_value_tag_as_corruption() {
        let error = decode_value(&[0xff]).unwrap_err();

        assert!(matches!(error, Error::CorruptData(_)));
        assert!(error.to_string().contains("unknown value tag"));
    }

    #[test]
    fn rejects_noncanonical_bool_as_corruption() {
        let error = decode_value(&[VALUE_TAG_BOOL, 2]).unwrap_err();

        assert!(matches!(error, Error::CorruptData(_)));
        assert!(error.to_string().contains("invalid BOOL payload"));
    }

    #[test]
    fn rejects_truncated_integer_as_corruption() {
        let error = decode_value(&[VALUE_TAG_INT, 0, 0]).unwrap_err();

        assert!(matches!(error, Error::CorruptData(_)));
        assert!(error.to_string().contains("truncated input"));
    }

    #[test]
    fn rejects_invalid_utf8_as_corruption() {
        let bytes = [VALUE_TAG_TEXT, 0, 0, 0, 1, 0xff];

        let error = decode_value(&bytes).unwrap_err();

        assert!(matches!(error, Error::CorruptData(_)));
        assert!(error.to_string().contains("not valid UTF-8"));
    }

    #[test]
    fn rejects_value_trailing_bytes_as_corruption() {
        let mut bytes = encode_value(&Value::Int(1)).unwrap();
        bytes.push(0xff);

        let error = decode_value(&bytes).unwrap_err();

        assert!(matches!(error, Error::CorruptData(_)));
        assert!(error.to_string().contains("trailing bytes"));
    }

    #[test]
    fn rejects_row_trailing_bytes_as_corruption() {
        let mut bytes = encode_row(&Row { values: vec![] }).unwrap();
        bytes.push(0xff);

        let error = decode_row(&bytes).unwrap_err();

        assert!(matches!(error, Error::CorruptData(_)));
        assert!(error.to_string().contains("trailing bytes"));
    }
}
