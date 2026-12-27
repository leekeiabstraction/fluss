// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! Trusted Verus declarations for standard-library items that `vstd` does not
//! cover. Compiled only under Verus.
//!
//! Everything here is assumed, not proved. Keep each declaration as weak as the
//! proofs allow and list it in `fluss-rust/VERIFICATION.md`.

use vstd::prelude::*;

verus! {

/// `std::io::Error`, opaque to Verus.
#[verifier::external_type_specification]
#[verifier::external_body]
pub struct ExIoError(std::io::Error);

/// `std::io::ErrorKind`, a plain enum.
#[verifier::external_type_specification]
pub struct ExIoErrorKind(std::io::ErrorKind);

/// `std::io::Error::new` returns without panicking. Nothing is assumed about
/// the error it builds.
pub assume_specification<E>[ std::io::Error::new ](kind: std::io::ErrorKind, error: E) -> std::io::Error
    where E: std::convert::Into<std::boxed::Box<dyn std::error::Error + Send + Sync>>,
;

/// The crate's error type, opaque to Verus.
#[verifier::external_type_specification]
#[verifier::external_body]
pub struct ExFlussError(crate::error::Error);

/// `std::str::Utf8Error`, opaque to Verus.
#[verifier::external_type_specification]
#[verifier::external_body]
pub struct ExUtf8Error(std::str::Utf8Error);

/// `std::str::from_utf8` returns without panicking. Nothing is assumed about its result.
pub assume_specification<'a>[ std::str::from_utf8 ](v: &'a [u8]) -> Result<&'a str, std::str::Utf8Error>;

/// `usize::div_ceil` panics only on a zero divisor.
pub assume_specification[ usize::div_ceil ](lhs: usize, rhs: usize) -> usize
    requires
        rhs != 0,
;

/// `from_ne_bytes` reinterprets bytes and cannot panic. Nothing is assumed about the value.
pub assume_specification[ i16::from_ne_bytes ](bytes: [u8; 2]) -> i16;

pub assume_specification[ f32::from_ne_bytes ](bytes: [u8; 4]) -> f32;

pub assume_specification[ f64::from_ne_bytes ](bytes: [u8; 8]) -> f64;

} // verus!
