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
    env, fs,
    path::Path,
    sync::Once,
};

static INIT: Once = Once::new();

/// Loads a local, untracked test environment file if the variables are not already set.
///
/// The file uses `KEY=VALUE` lines. It is intentionally not committed so deployments can run the
/// API tests without publishing service addresses or credentials in the repository.
pub fn init() {
    INIT.call_once(|| {
        let root = Path::new(env!("CARGO_MANIFEST_DIR"));
        for path in [
            root.join("tests/apitests/.env.test"),
            root.join(".env.test"),
        ] {
            let Ok(content) = fs::read_to_string(&path) else {
                continue;
            };
            for line in content.lines() {
                let line = line.trim();
                if line.is_empty() || line.starts_with('#') {
                    continue;
                }
                let Some((key, value)) = line.split_once('=') else {
                    continue;
                };
                let key = key.trim();
                if key.is_empty() || env::var_os(key).is_some() {
                    continue;
                }
                let value = value.trim().trim_matches('"').trim_matches('\'');
                unsafe {
                    env::set_var(key, value);
                }
            }
        }
    });
}

pub fn var(name: &str) -> Option<String> {
    init();
    env::var(name).ok()
}
