// Copyright (c) 2023 -      bosonnetwork.io
//
// Permission is hereby granted, free of charge, to any person obtaining a copy
// of this software and associated documentation files (the "Software"), to deal
// in the Software without restriction, including without limitation the rights
// to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
// copies of the Software, and to permit persons to whom the Software is
// furnished to do so, subject to the following conditions:
//
// The above copyright notice and this permission notice shall be included in all
// copies or substantial portions of the Software.
//
// THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
// IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
// FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
// AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
// LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
// OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
// SOFTWARE.

use std::{
    collections::HashMap,
    hash::Hash,
};

use log::warn;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use serde_cbor::Value;

use boson_api::{
    errors::ArgumentError,
    Result,
};
use crate::MessageContentHandler;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum ContentFormat {
    #[serde(rename = "t")]
    Text,
    #[serde(rename = "b")]
    Binary,
    #[serde(rename = "o")]
    Object,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct PhotonContent {
    #[serde(
        rename = "h",
        default,
        skip_serializing_if = "HashMap::is_empty"
    )]
    headers: HashMap<String, Value>,

    #[serde(rename = "f")]
    format: ContentFormat,

    #[serde(rename = "b")]
    body: Value,
}

impl Default for PhotonContent {
    fn default() -> Self {
        Self {
            headers: HashMap::new(),
            format: ContentFormat::Text,
            body: Value::Text(String::new()),
        }
    }
}

impl MessageContentHandler for PhotonContent {
    fn headers(&self) -> HashMap<String, serde_json::Value> {
        self.headers
            .iter()
            .map(|(k,v)| {
                let value = serde_json::to_value(v).unwrap_or_else(|error| {
                    warn!("Failed to convert content header '{k}' to JSON: {error}");
                    serde_json::Value::String(format!("{v:?}"))
                });
                (k.clone(), value)
            })
            .collect()
    }

    fn body(&self) -> Vec<u8> {
        self.as_binary().unwrap_or_default()
    }

    fn as_text(&self) -> Result<String> {
        PhotonContent::as_text(self)
    }

    fn as_binary(&self) -> Result<Vec<u8>> {
        PhotonContent::as_binary(self)
    }

    // TODO:
    // as_object
}

impl PhotonContent {
    pub fn empty() -> Self {
        Self::default()
    }

    pub(crate) fn new(
        headers: HashMap<String, Value>,
        format: ContentFormat,
        body: Value,
    ) -> Result<Self> {
        let valid = match (&format, &body) {
            (ContentFormat::Text, Value::Text(_)) => true,
            (ContentFormat::Binary, Value::Bytes(_)) => true,
            (ContentFormat::Object, body) => serde_json::to_value(body).is_ok(),
            _ => false,
        };
        if !valid {
            return Err(ArgumentError::new(
                "Message body does not match its format",
            ));
        }
        Ok(Self {headers, format, body})
    }

    pub fn text_with_headers(
        headers: HashMap<String, Value>,
        text: impl Into<String>,
    ) -> Self {
        Self {
            headers,
            format: ContentFormat::Text,
            body: Value::Text(text.into()),
        }
    }

    pub fn text(text: impl Into<String>) -> Self {
        Self::text_with_headers(HashMap::new(), text)
    }

    pub fn binary_with_headers(
        headers: HashMap<String, Value>,
        binary: Vec<u8>,
    ) -> Self {
        Self {
            headers,
            format: ContentFormat::Binary,
            body: Value::Bytes(binary),
        }
    }

    pub fn binary(binary: Vec<u8>) -> Self {
        Self::binary_with_headers(HashMap::new(), binary)
    }

    pub fn object_with_headers<T: Serialize>(
        headers: HashMap<String, Value>,
        object: &T,
    ) -> Result<Self> {
        let object = serde_json::to_value(object)
            .map_err(|error| ArgumentError::new(error.to_string()))?;
        let body = serde_cbor::value::to_value(object)
            .map_err(|error| ArgumentError::new(error.to_string()))?;
        Self::new(headers, ContentFormat::Object, body)
    }

    pub fn object<T: Serialize>(object: &T) -> Result<Self> {
        Self::object_with_headers(HashMap::new(), object)
    }

    pub fn headers(&self) -> &HashMap<String, Value> {
        &self.headers
    }

    pub fn format(&self) -> ContentFormat {
        self.format
    }

    pub fn body(&self) -> &Value {
        &self.body
    }

    pub fn as_text(&self) -> Result<String> {
        match (&self.format, &self.body) {
            (ContentFormat::Text, Value::Text(text)) => Ok(text.clone()),
            (ContentFormat::Binary, Value::Bytes(bytes)) => {
                Ok(String::from_utf8_lossy(bytes).into_owned())
            }
            (ContentFormat::Object, body) => {
                let value: serde_json::Value = serde_cbor::value::from_value(body.clone())
                    .map_err(|error| ArgumentError::new(error.to_string()))?;
                serde_json::to_string(&value)
                    .map_err(|error| ArgumentError::new(error.to_string()).into())
            }
            _ => Err(ArgumentError::new(
                "Message body does not match its format",
            )
            .into()),
        }
    }

    pub fn as_binary(&self) -> Result<Vec<u8>> {
        match (&self.format, &self.body) {
            (ContentFormat::Text, Value::Text(text)) => Ok(text.as_bytes().to_vec()),
            (ContentFormat::Binary, Value::Bytes(bytes)) => Ok(bytes.clone()),
            (ContentFormat::Object, body) => serde_cbor::to_vec(body)
                .map_err(|error| ArgumentError::new(error.to_string()).into()),
            _ => Err(ArgumentError::new(
                "Message body does not match its format",
            )
            .into()),
        }
    }

    pub fn as_object<T: DeserializeOwned>(&self) -> Result<T> {
        if self.format != ContentFormat::Object {
            return Err(ArgumentError::new(
                "Message content is not an object").into());
        }
        serde_cbor::value::from_value(self.body.clone())
            .map_err(|error| ArgumentError::new(error.to_string()).into())
    }

    pub fn as_list<T: DeserializeOwned>(&self) -> Result<Vec<T>> {
        self.as_object()
    }

    pub fn as_map<K: DeserializeOwned + Hash + Eq, V: DeserializeOwned>(
        &self,
    ) -> Result<HashMap<K, V>> {
        self.as_object()
    }

    pub fn parse(data: &[u8]) -> Result<Self> {
        let content: Self = serde_cbor::from_slice(data)
            .map_err(|error| ArgumentError::new(error.to_string()))?;
        Self::new(content.headers, content.format, content.body)
    }

    pub(crate) fn serialize(&self) -> Vec<u8> {
        serde_cbor::to_vec(self).expect("Serializing PhotonContent failed")
    }
}

#[cfg(test)]
#[path = "../unitests/test_content.rs"]
mod test_content;
