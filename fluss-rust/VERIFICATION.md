# Formal verification with Verus

Parts of the `fluss-rs` crate are checked with [Verus](https://github.com/verus-lang/verus),
a verifier for Rust. Verus proves, for every possible input, that annotated
functions cannot panic or overflow and that they meet their written contract.

Verification is opt-in and invisible to a normal build: without the `verus`
feature the crate does not depend on `vstd`, and every annotation is behind
`cfg(verus_only)`, which only Verus sets.

## Status

The CI job (`.github/workflows/rust-verus.yml`) is advisory and does not block merges.

| Module | Verified | What is proved |
| --- | --- | --- |
| `util/varint.rs` | `write_unsigned_varint_to_slice`, `write_unsigned_varint_u64_to_slice` | Never panics given room for the encoding; writes exactly the encoding of the value and leaves the rest of the slice untouched |
| | `read_unsigned_varint_at`, `read_unsigned_varint_u64_at`, `read_unsigned_varint_bytes` | Never panics on any input; returns exactly what the format specification decodes, and an error exactly when it decodes nothing |
| | `size_of_unsigned_varint`, `size_of_unsigned_varint_u64` | The branch-free formula equals the encoded length, with no overflow |
| | `verified_roundtrip_u32`, `verified_roundtrip_u64` | End to end: a written value has the predicted size and reads back unchanged |
| `row/compacted/compacted_row_reader.rs` | Every method of `CompactedRowReader` | Never panics, whatever bytes the segment holds; a successful read never goes past the row's `limit`; `read_int` / `read_long` return what the varint specification decodes; `read_bytes` returns exactly the bytes of the segment it reports consuming |

The format specification and the lemmas (including the round-trip theorems
`lemma_decode32_roundtrip` and `lemma_decode64_roundtrip`) are in
`util/varint_spec.rs`.

Not verified in `varint.rs`:

- `write_unsigned_varint_buf` and `write_unsigned_varint_u64_buf` take a
  `bytes::BufMut`, which Verus cannot see into. They encode with the verified
  slice writers and then call `put_slice` once.
- `write_unsigned_varint` and `read_unsigned_varint` are generic over
  `std::io::Write` / `Read` and currently unused.

`read_unsigned_varint_at` requires `max_bytes <= 5` and
`read_unsigned_varint_u64_at` requires `max_bytes <= 10`; larger values would
overflow the shift. Their callers in `CompactedRowReader` are verified, so
these two preconditions are checked.

### `CompactedRowReader`

The guarantee is about the data: no segment contents can make the reader
panic or read outside the row. It rests on a type invariant, `limit <=
segment.len()`, which `new` establishes and every method relies on.

Two preconditions fall on callers, and Verus enforces a precondition only on
verified callers. The callers here (`CompactedRow`, `CompactedRowDeserializer`)
are not verified:

- `new` requires `offset + length <= data.len()`. Both callers pass `0` and
  `data.len()`.
- `is_null_at` requires the column to lie inside the null bitmap. Both callers
  take the column from the row type the reader was sized for.

Not verified in `compacted_row_reader.rs`:

- `CompactedRowDeserializer`. It depends on decimals, timestamps, arrays, maps
  and variants, none of which are annotated.
- The five `*_error` helpers at the end of the file. They only build an error
  message with `format!`, which Verus does not model, and are marked
  `external_body`.

## Running it

Verus pins an exact Rust toolchain and is released weekly. Use the release named
by `VERUS_VERSION` in `.github/workflows/rust-verus.yml`.

1. Download that release for your platform from
   <https://github.com/verus-lang/verus/releases>, unzip it and put the directory
   on your `PATH`. On macOS, run the bundled `macos_allow_gatekeeper.sh` first.
2. Run `verus --version`. If a toolchain is missing it prints the `rustup` command
   to install it.
3. From `fluss-rust/`:

```bash
cargo verus verify -p fluss-rs --features verus
```

The last lines should read `verification results:: N verified, 0 errors`. The
first run also verifies `vstd`, which takes about a minute.

`--features verus` is required: it is what brings in `vstd`. Without it the
command fails with errors such as ``cannot find attribute `verus_spec` ``.

## Writing verified code

`util/varint.rs` and `util/varint_spec.rs` are the reference. The rules:

| What | How |
| --- | --- |
| Imports | `#[cfg(verus_only)] use vstd::prelude::*;` |
| Spec and proof functions | In a sibling `*_spec.rs` module declared `#[cfg(verus_only)]`, inside `verus! { ... }` |
| Contract on an executable function | `#[cfg_attr(verus_only, verus_spec(ret => requires ..., ensures ...))]` |
| Loop invariant | `#[cfg_attr(verus_only, verus_spec(invariant ..., decreases ...))]` on the loop |
| Proof block in an executable function | `#[cfg(verus_only)] proof! { ... }` |

Executable code stays plain Rust outside `verus!`, so `rustfmt`, `clippy`, IDEs
and unit tests treat it as usual. Code without an annotation is ignored by Verus,
and verified code may only call functions that have a contract.

Things that are easy to trip over:

- In `ensures`, a `&mut` parameter must be written `old(x)` or `final(x)`.
- Do not declare a parameter `mut` and then mention it in `ensures`; the clause
  sees the modified value. Copy it into a local instead.
- A loop sees only its own `invariant`, not the function's `requires`.
- `rustfmt` does not format the inside of `verus!` or `proof!`.
- While iterating, `cargo verus focus -p fluss-rs --features verus -- --verify-module util::varint`
  checks one module.

Keep unit tests for verified functions. They run on the normal toolchain and
guard against a contract that is proved but does not say what was intended.
When a proof first goes green, break the code on purpose and confirm Verus
objects; a proof that survives is not checking what you think.

## Why it is set up this way

- **Optional dependency.** `vstd` and its macro crates would otherwise be built
  by every user, and `vstd`, `verus_builtin` and `verus_builtin_macros` are
  published without a license file, which `bindings/python/generate_binary_license.py`
  rejects. As an optional feature they appear in `DEPENDENCIES.rust.tsv` (which
  is generated with `--all-features`) but in no shipped artifact.
- **`cfg_attr` on every annotation.** A plain `#[verus_spec]` needs `vstd` in
  normal builds, and on a loop it does not compile on a stable toolchain.
- **`feature(proc_macro_hygiene)` in `lib.rs`.** Attribute macros on loops need
  it on the Verus toolchain. It is behind `cfg(verus_only)` and never reaches a
  normal build.
- **Exact `vstd` version.** Each Verus release works with one `vstd` version.

## Upgrading Verus

Change these together in one PR:

1. `VERUS_VERSION`, `VERUS_TOOLCHAIN` and `VERUS_SHA256_ARM64_LINUX` in
   `.github/workflows/rust-verus.yml`.
2. The `vstd` version in `crates/fluss/Cargo.toml` (`cargo verus new --lib x`
   with the new release prints the matching one), then `cargo update -p vstd`.
3. `python3 scripts/dependencies.py generate`.

## What is trusted

A proof is only as good as its assumptions. Besides Verus, Z3, the Rust
compiler and `vstd`'s own axioms (used here: `leading_zeros`), the following are
taken on faith. They live in `crates/fluss/src/verus_std.rs`; add to this list
whenever that file, an `external_body`, an `assume_specification` or an
`assume(...)` is added.

| Assumption | Why it is acceptable |
| --- | --- |
| `std::io::Error` and `std::io::ErrorKind` exist as types | No properties are assumed about them |
| `std::io::Error::new` returns without panicking | Nothing is assumed about the value it returns |
| `crate::error::Error` and `std::str::Utf8Error` exist as types | No properties are assumed about them |
| `std::str::from_utf8` returns without panicking | Nothing is assumed about its result |
| `usize::div_ceil` panics only on a zero divisor | Documented behaviour; nothing is assumed about the value |
| `i16`, `f32` and `f64` `from_ne_bytes` return without panicking | They reinterpret a fixed-size array; nothing is assumed about the value |
| The `*_error` helpers in `compacted_row_reader.rs` return without panicking | Each is a single `format!` over integers, strings and `Display` values |

The specification itself is also trusted: `encode` in `util/varint_spec.rs` is
the definition of the format that everything else is measured against. It is
a few lines long; read it.
