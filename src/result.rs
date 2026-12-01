//! OrientDB's JSON results as SpelaionDB's (ADR-056, point 3): one row per record.
//!
//! The HTTP API answers a statement with `{"result": [ … ]}`, each element an object: a record
//! (`@rid`, `@class`, `@version`, its fields, and `@fieldTypes` naming the types JSON cannot
//! carry) or a projection's row. The whole result arrives in one answer, so the columns are
//! read from every row, not from the first ones:
//!
//! - The columns are `@rid`, `@class` and `@version` when the result has them, then every
//!   field in the order it is first seen, at most [`MAX_FIELDS`] of them; the fields past that
//!   go, per row, into a last column `…` as a JSON object. `@type` (always a document) and
//!   `@fieldTypes` are not columns.
//! - A column whose values are all integers is an integer (`LONG`, `SHORT`, `BYTE` as
//!   `@fieldTypes` says, otherwise `INTEGER`); a `DECIMAL` is exact text; a float or a double
//!   is a float; a boolean a boolean; a string text, with its type as the native type
//!   (`DATETIME` and `DATE` as the server writes them, in its own time zone; a `LINK` as its
//!   `#cluster:position`). Lists, sets, maps, embedded records and link bags are JSON cells. A
//!   column whose values mix types is JSON too (`mixed`), so a column never changes type.
//! - Numbers keep the text the server wrote (`serde_json`'s `arbitrary_precision`): nothing is
//!   rounded through a float on its way to a cell.

use std::sync::Arc;

use arrow::array::{
    ArrayRef, BooleanBuilder, Float64Builder, Int64Builder, RecordBatch, StringBuilder,
};
use serde_json::{Map, Value};
use spelaion_driver_api::{ColumnMeta, DriverError, LogicalType, Result, ResultSchema};

/// How many fields become columns of their own; the rest go into the `…` column.
pub const MAX_FIELDS: usize = 256;

/// The column that holds, per row, the fields past [`MAX_FIELDS`].
pub const REST: &str = "…";

/// The record attributes that are columns, in this order, when the result has them.
const ATTRIBUTES: &[&str] = &["@rid", "@class", "@version"];

/// The records of an answer: its `result`, each element an object (anything else is given a
/// column `value`).
pub fn records(body: &[u8]) -> Result<Vec<Map<String, Value>>> {
    let value: Value = serde_json::from_slice(body)
        .map_err(|e| DriverError::Other(format!("the server's answer is not JSON: {e}")))?;
    let Value::Array(items) = value
        .get("result")
        .cloned()
        .ok_or_else(|| DriverError::Other("the server's answer has no result".into()))?
    else {
        return Err(DriverError::Other(
            "the server's answer has a result that is not a list".into(),
        ));
    };
    Ok(items
        .into_iter()
        .map(|item| match item {
            Value::Object(map) => map,
            other => Map::from_iter([("value".to_string(), other)]),
        })
        .collect())
}

/// The types `@fieldTypes` gives a record's fields: `born=t,score=f,big=l`.
fn field_types(record: &Map<String, Value>) -> Vec<(&str, char)> {
    record
        .get("@fieldTypes")
        .and_then(Value::as_str)
        .map(|text| {
            text.split(',')
                .filter_map(|pair| {
                    let (name, code) = pair.split_once('=')?;
                    Some((name, code.chars().next()?))
                })
                .collect()
        })
        .unwrap_or_default()
}

/// How a column is read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Reader {
    Int,
    Float,
    Decimal,
    Text,
    Bool,
    Json,
}

impl Reader {
    fn logical(self) -> LogicalType {
        match self {
            Reader::Int => LogicalType::Int,
            Reader::Float => LogicalType::Float,
            Reader::Decimal => LogicalType::Decimal,
            Reader::Text => LogicalType::Text,
            Reader::Bool => LogicalType::Bool,
            Reader::Json => LogicalType::Json,
        }
    }
}

/// One value's reader and OrientDB type, from the value and its `@fieldTypes` code.
fn kind(name: &str, value: &Value, code: Option<char>) -> (Reader, &'static str) {
    match value {
        Value::Null => (Reader::Text, "ANY"),
        Value::Bool(_) => (Reader::Bool, "BOOLEAN"),
        Value::Number(n) => match code {
            Some('c') => (Reader::Decimal, "DECIMAL"),
            Some('f') => (Reader::Float, "FLOAT"),
            Some('d') => (Reader::Float, "DOUBLE"),
            _ if n.as_i64().is_some() => match code {
                Some('l') => (Reader::Int, "LONG"),
                Some('s') => (Reader::Int, "SHORT"),
                Some('b') => (Reader::Int, "BYTE"),
                _ => (Reader::Int, "INTEGER"),
            },
            // An integer past 64 bits, which only a DECIMAL holds: exact text.
            _ if !n.to_string().contains(['.', 'e', 'E']) => (Reader::Decimal, "DECIMAL"),
            _ => (Reader::Float, "DOUBLE"),
        },
        Value::String(_) => match code {
            Some('t') => (Reader::Text, "DATETIME"),
            Some('a') => (Reader::Text, "DATE"),
            Some('x') => (Reader::Text, "LINK"),
            Some('u') => (Reader::Text, "CUSTOM"),
            _ if name == "@rid" => (Reader::Text, "LINK"),
            _ => (Reader::Text, "STRING"),
        },
        Value::Array(_) => match code {
            Some('z') => (Reader::Json, "LINKLIST"),
            Some('n') => (Reader::Json, "LINKSET"),
            Some('g') => (Reader::Json, "LINKBAG"),
            Some('e') => (Reader::Json, "EMBEDDEDSET"),
            _ => (Reader::Json, "EMBEDDEDLIST"),
        },
        Value::Object(_) => match code {
            Some('m') => (Reader::Json, "LINKMAP"),
            Some('g') => (Reader::Json, "LINKBAG"),
            _ => (Reader::Json, "EMBEDDED"),
        },
    }
}

/// A result's columns: their names, with how each is read and its native type.
struct Column {
    name: String,
    reader: Reader,
    native: String,
}

/// The names of the columns, in order, and whether some fields went past [`MAX_FIELDS`].
fn names(records: &[Map<String, Value>]) -> (Vec<String>, bool) {
    let mut attributes = [false; 3];
    let mut fields: Vec<String> = Vec::new();
    let mut seen = std::collections::HashSet::new();
    let mut more = false;
    for record in records {
        for key in record.keys() {
            if let Some(i) = ATTRIBUTES.iter().position(|a| a == key) {
                attributes[i] = true;
            } else if key == "@type" || key == "@fieldTypes" || seen.contains(key.as_str()) {
            } else if fields.len() < MAX_FIELDS {
                seen.insert(key.clone());
                fields.push(key.clone());
            } else {
                more = true;
            }
        }
    }
    let mut out: Vec<String> = ATTRIBUTES
        .iter()
        .zip(attributes)
        .filter(|(_, has)| *has)
        .map(|(a, _)| a.to_string())
        .collect();
    out.extend(fields);
    (out, more)
}

fn columns(records: &[Map<String, Value>], names: &[String]) -> Vec<Column> {
    let types: Vec<Vec<(&str, char)>> = records.iter().map(field_types).collect();
    names
        .iter()
        .map(|name| {
            let mut seen: Option<Kind> = None;
            for (record, types) in records.iter().zip(&types) {
                let Some(value) = record.get(name).filter(|v| !v.is_null()) else {
                    continue;
                };
                let code = types.iter().find(|(n, _)| n == name).map(|(_, c)| *c);
                let this = kind(name, value, code);
                seen = Some(seen.map_or(this, |s| merged(s, this)));
            }
            let (reader, native) = seen.unwrap_or((Reader::Text, "ANY"));
            Column {
                name: name.clone(),
                reader,
                native: native.to_string(),
            }
        })
        .collect()
}

/// A value's reader and OrientDB type.
type Kind = (Reader, &'static str);

/// The kind of a column that holds values of both kinds: integers of any size are integers,
/// numbers with a float are floats, numbers with a decimal are exact text, strings of
/// different types are text; anything else is JSON, `mixed`.
fn merged(a: Kind, b: Kind) -> Kind {
    if a == b {
        return a;
    }
    match (a.0, b.0) {
        (Reader::Int, Reader::Int) => (Reader::Int, "LONG"),
        (Reader::Int | Reader::Float, Reader::Int | Reader::Float) => (Reader::Float, "DOUBLE"),
        (Reader::Decimal, Reader::Int | Reader::Float | Reader::Decimal)
        | (Reader::Int | Reader::Float, Reader::Decimal) => (Reader::Decimal, "DECIMAL"),
        (Reader::Text, Reader::Text) => (Reader::Text, "STRING"),
        _ => (Reader::Json, "mixed"),
    }
}

/// A result's schema, with its rows in batches.
pub type Batches = (Arc<ResultSchema>, Vec<RecordBatch>);

/// The result's schema and its rows as batches of `batch_size`; `None` when it has no rows.
pub fn batches(records: &[Map<String, Value>], batch_size: usize) -> Result<Option<Batches>> {
    if records.is_empty() {
        return Ok(None);
    }
    let (names, more) = names(records);
    let mut columns = columns(records, &names);
    if more {
        columns.push(Column {
            name: REST.to_string(),
            reader: Reader::Json,
            native: "EMBEDDED".to_string(),
        });
    }
    let schema = Arc::new(ResultSchema::new(
        columns
            .iter()
            .map(|c| ColumnMeta {
                name: c.name.clone(),
                logical: c.reader.logical(),
                native_type: c.native.clone(),
                native_id: None,
                origin: None,
            })
            .collect(),
    ));
    let mut out = Vec::new();
    for chunk in records.chunks(batch_size.max(1)) {
        let arrays: Vec<ArrayRef> = columns
            .iter()
            .map(|column| {
                if more && column.name == REST && column.reader == Reader::Json {
                    rest(chunk, &names)
                } else {
                    array(column, chunk)
                }
            })
            .collect::<Result<_>>()?;
        out.push(
            RecordBatch::try_new(schema.arrow.clone(), arrays)
                .map_err(|e| DriverError::Other(format!("building a batch: {e}")))?,
        );
    }
    Ok(Some((schema, out)))
}

/// The `…` column: per row, the fields that have no column of their own, as one object.
fn rest(records: &[Map<String, Value>], names: &[String]) -> Result<ArrayRef> {
    let mut b = StringBuilder::new();
    for record in records {
        let left: Map<String, Value> = record
            .iter()
            .filter(|(k, _)| {
                !names.contains(k) && k.as_str() != "@type" && k.as_str() != "@fieldTypes"
            })
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect();
        if left.is_empty() {
            b.append_null();
        } else {
            b.append_value(Value::Object(left).to_string());
        }
    }
    Ok(Arc::new(b.finish()))
}

/// The cell of `record` in `column`, `None` for a null or a field it does not have.
fn cell<'a>(record: &'a Map<String, Value>, column: &Column) -> Option<&'a Value> {
    record.get(&column.name).filter(|v| !v.is_null())
}

fn array(column: &Column, records: &[Map<String, Value>]) -> Result<ArrayRef> {
    let cell = |record| cell(record, column);
    Ok(match column.reader {
        Reader::Int => {
            let mut b = Int64Builder::new();
            for record in records {
                b.append_option(cell(record).and_then(Value::as_i64));
            }
            Arc::new(b.finish())
        }
        Reader::Float => {
            let mut b = Float64Builder::new();
            for record in records {
                b.append_option(cell(record).and_then(Value::as_f64));
            }
            Arc::new(b.finish())
        }
        Reader::Bool => {
            let mut b = BooleanBuilder::new();
            for record in records {
                b.append_option(cell(record).and_then(Value::as_bool));
            }
            Arc::new(b.finish())
        }
        Reader::Decimal | Reader::Text => {
            let mut b = StringBuilder::new();
            for record in records {
                match cell(record) {
                    None => b.append_null(),
                    Some(Value::String(s)) => b.append_value(s),
                    // A number as the server wrote it.
                    Some(other) => b.append_value(other.to_string()),
                }
            }
            Arc::new(b.finish())
        }
        Reader::Json => {
            let mut b = StringBuilder::new();
            for record in records {
                match cell(record) {
                    None => b.append_null(),
                    Some(value) => b.append_value(value.to_string()),
                }
            }
            Arc::new(b.finish())
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{Array, Float64Array, Int64Array, StringArray};

    fn parse(json: &str) -> Vec<Map<String, Value>> {
        records(format!("{{\"result\": {json}}}").as_bytes()).unwrap()
    }

    #[test]
    fn records_give_their_attributes_then_their_fields_in_order() {
        let records = parse(
            r##"[{"@type":"d","@rid":"#14:0","@version":1,"@class":"Person","@fieldTypes":"born=t,big=l","name":"Ada","born":"1815-12-10 00:00:00","big":12345678901234,"tags":["a"]},
                {"@type":"d","@rid":"#14:1","@version":2,"@class":"Person","name":"Bob","extra":true}]"##,
        );
        let (schema, batches) = batches(&records, 10).unwrap().unwrap();
        let header: Vec<(&str, LogicalType, &str)> = schema
            .columns
            .iter()
            .map(|c| (c.name.as_str(), c.logical, c.native_type.as_str()))
            .collect();
        assert_eq!(
            header,
            [
                ("@rid", LogicalType::Text, "LINK"),
                ("@class", LogicalType::Text, "STRING"),
                ("@version", LogicalType::Int, "INTEGER"),
                ("name", LogicalType::Text, "STRING"),
                ("born", LogicalType::Text, "DATETIME"),
                ("big", LogicalType::Int, "LONG"),
                ("tags", LogicalType::Json, "EMBEDDEDLIST"),
                ("extra", LogicalType::Bool, "BOOLEAN"),
            ]
        );
        let batch = &batches[0];
        assert_eq!(batch.num_rows(), 2);
        let big = batch
            .column(5)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(big.value(0), 12345678901234);
        assert!(big.is_null(1));
    }

    #[test]
    fn decimals_stay_exact_and_mixed_columns_are_json() {
        let records = parse(
            r#"[{"@fieldTypes":"d=c,x=f","d":12345678901234567890.123456789,"x":1.5,"n":1,"m":1},
                {"@fieldTypes":"d=c","d":0.1,"x":2,"n":2.5,"m":"one"}]"#,
        );
        let (schema, batches) = batches(&records, 10).unwrap().unwrap();
        let logical: Vec<LogicalType> = schema.columns.iter().map(|c| c.logical).collect();
        assert_eq!(
            logical,
            [
                LogicalType::Decimal,
                // `x` is a FLOAT in one record and an INTEGER in the other: a float.
                LogicalType::Float,
                LogicalType::Float,
                LogicalType::Json
            ]
        );
        assert_eq!(schema.columns[3].native_type, "mixed");
        let d = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(d.value(0), "12345678901234567890.123456789");
        let n = batches[0]
            .column(2)
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        assert_eq!((n.value(0), n.value(1)), (1.0, 2.5));
        let m = batches[0]
            .column(3)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!((m.value(0), m.value(1)), ("1", "\"one\""));
    }

    #[test]
    fn fields_past_the_limit_go_into_the_rest_column() {
        let mut record = Map::new();
        for i in 0..MAX_FIELDS + 2 {
            record.insert(format!("f{i}"), Value::from(i));
        }
        let (schema, batches) = batches(&[record], 10).unwrap().unwrap();
        assert_eq!(schema.columns.len(), MAX_FIELDS + 1);
        assert_eq!(schema.columns[MAX_FIELDS].name, REST);
        let rest = batches[0]
            .column(MAX_FIELDS)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(rest.value(0), r#"{"f256":256,"f257":257}"#);
    }

    #[test]
    fn an_empty_result_has_no_columns_and_batches_respect_their_size() {
        assert!(batches(&parse("[]"), 10).unwrap().is_none());
        let many: Vec<String> = (0..5).map(|i| format!("{{\"n\":{i}}}")).collect();
        let records = parse(&format!("[{}]", many.join(",")));
        let (_, batches) = batches(&records, 2).unwrap().unwrap();
        let sizes: Vec<usize> = batches.iter().map(|b| b.num_rows()).collect();
        assert_eq!(sizes, [2, 2, 1]);
    }

    #[test]
    fn a_value_that_is_not_an_object_is_a_value_column() {
        let parsed = parse("[1, \"two\"]");
        assert_eq!(parsed[0]["value"], Value::from(1));
        assert!(records(b"{\"errors\": []}").is_err());
        assert!(records(b"not json").is_err());
    }
}
