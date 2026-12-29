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
pub assume_specification[ usize::div_ceil ](lhs: usize, rhs: usize) -> (r: usize)
    requires
        rhs != 0,
    ensures
        r as int == (lhs as int + rhs as int - 1) / (rhs as int),
;

/// `from_ne_bytes` reinterprets bytes and cannot panic. Nothing is assumed about the value.
pub assume_specification[ i16::from_ne_bytes ](bytes: [u8; 2]) -> i16;

pub assume_specification[ f32::from_ne_bytes ](bytes: [u8; 4]) -> f32;

pub assume_specification[ f64::from_ne_bytes ](bytes: [u8; 8]) -> f64;

/// `bytes::Bytes`, opaque to Verus.
#[verifier::external_type_specification]
#[verifier::external_body]
pub struct ExBytes(bytes::Bytes);

/// The contents of a `Bytes`.
pub uninterp spec fn bytes_view(b: bytes::Bytes) -> Seq<u8>;

/// `Bytes::len` is the length of its contents, which, like any Rust allocation, is at most
/// `isize::MAX` bytes.
pub assume_specification[ bytes::Bytes::len ](b: &bytes::Bytes) -> (n: usize)
    ensures
        n == bytes_view(*b).len(),
        n <= isize::MAX,
;

/// Dereferencing a `Bytes` gives its contents.
pub assume_specification[ <bytes::Bytes as core::ops::Deref>::deref ](b: &bytes::Bytes) -> (s: &[u8])
    ensures
        s@ == bytes_view(*b),
;

/// Cloning a `Bytes` keeps its contents.
pub assume_specification[ <bytes::Bytes as Clone>::clone ](b: &bytes::Bytes) -> (c: bytes::Bytes)
    ensures
        bytes_view(c) == bytes_view(*b),
;

/// `from_le_bytes` reinterprets bytes and cannot panic. Nothing is assumed about the value.
pub assume_specification[ i16::from_le_bytes ](bytes: [u8; 2]) -> i16;

pub assume_specification[ i32::from_le_bytes ](bytes: [u8; 4]) -> i32;

pub assume_specification[ i64::from_le_bytes ](bytes: [u8; 8]) -> i64;

/// `Bytes::copy_from_slice` copies the slice.
pub assume_specification[ bytes::Bytes::copy_from_slice ](data: &[u8]) -> (b: bytes::Bytes)
    ensures
        bytes_view(b) == data@,
;

/// Converting a `Vec<u8>` into a `Bytes` keeps its contents.
pub assume_specification[ <bytes::Bytes as From<Vec<u8>>>::from ](data: Vec<u8>) -> (b: bytes::Bytes)
    ensures
        bytes_view(b) == data@,
;

/// `from_bits` reinterprets bits and cannot panic. Nothing is assumed about the value.
pub assume_specification[ f32::from_bits ](bits: u32) -> f32;

pub assume_specification[ f64::from_bits ](bits: u64) -> f64;

/// A column or element type, opaque to Verus.
#[verifier::external_type_specification]
#[verifier::external_body]
pub struct ExDataType(crate::metadata::DataType);

/// Cloning a `DataType` returns without panicking. Nothing is assumed about the result.
pub assume_specification[ <crate::metadata::DataType as Clone>::clone ](dt: &crate::metadata::DataType) -> crate::metadata::DataType;

/// `crc32c::crc32c` returns without panicking. Nothing is assumed about the checksum.
pub assume_specification[ crc32c::crc32c ](data: &[u8]) -> u32;

} // verus!
