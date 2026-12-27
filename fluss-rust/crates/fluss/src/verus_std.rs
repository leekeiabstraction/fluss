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

} // verus!
