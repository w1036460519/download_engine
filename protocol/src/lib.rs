include!(concat!(env!("OUT_DIR"), "/download.rs"));
use field::Value as V;
pub use prost::Message;
use serde_json::Value;

impl From<Value> for Field {
    fn from(v: Value) -> Self {
        let value = match v {
            Value::Bool(b) => V::Flag(b),
            Value::Null => V::NullValue(true),
            Value::String(s) => V::Text(s),
            Value::Number(n) if n.is_i64() => V::Integer(n.as_i64().unwrap()),
            Value::Number(n) if n.is_u64() => V::Unsigned(n.as_u64().unwrap()),
            Value::Number(n) => V::Real(n.as_f64().unwrap()),
            Value::Array(a) => V::Items(Items {
                values: a.into_iter().map(Self::from).collect(),
            }),
            Value::Object(m) => V::Record(Record::from(m)),
        };
        Self { value: Some(value) }
    }
}
impl From<serde_json::Map<String, Value>> for Record {
    fn from(m: serde_json::Map<String, Value>) -> Self {
        Self {
            fields: m.into_iter().map(|(k, v)| (k, v.into())).collect(),
        }
    }
}
#[derive(Debug)]
pub struct InvalidField;

impl Record {
    pub fn into_value(self) -> Result<Value, InvalidField> {
        self.fields
            .into_iter()
            .map(|(k, v)| Ok((k, v.try_into()?)))
            .collect::<Result<_, _>>()
            .map(Value::Object)
    }
}
impl TryFrom<Field> for Value {
    type Error = InvalidField;
    fn try_from(field: Field) -> Result<Self, Self::Error> {
        Ok(match field.value.ok_or(InvalidField)? {
            V::NullValue(true) => Value::Null,
            V::Flag(b) => b.into(),
            V::Integer(i) => i.into(),
            V::Unsigned(i) => i.into(),
            V::Real(n) if n.is_finite() => n.into(),
            V::Text(s) => s.into(),
            V::Items(items) => Value::Array(
                items
                    .values
                    .into_iter()
                    .map(Value::try_from)
                    .collect::<Result<_, _>>()?,
            ),
            V::Record(m) => m.into_value()?,
            _ => return Err(InvalidField),
        })
    }
}
impl Reply {
    pub fn error(code: i32, message: &str) -> Self {
        Self {
            code,
            message: message.into(),
            ..Default::default()
        }
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn records_round_trip_without_precision_loss() {
        let value = serde_json::json!({"状态":["🦋",null,0.5,true,{},[],9007199254740993_i64,i64::MIN,u64::MAX]});
        let encoded = Field::from(value.clone()).encode_to_vec();
        assert_eq!(
            Value::try_from(Field::decode(encoded.as_slice()).unwrap()).unwrap(),
            value
        );
        assert!(Value::try_from(Field::default()).is_err());
    }
}
