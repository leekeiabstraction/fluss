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
| `record/kv/kv_record.rs` | `KvRecord::read_from`, `size_of` | Never panics, whatever the bytes; a record that is read lies inside the data and is at least its length field long |
| `record/kv/kv_record_batch.rs` | Every `KvRecordBatch` accessor, `checked_size`, `records_span`, `KvRecordIterator::next_record` | Never panics, whatever the bytes; the checksum is computed over bytes inside the data; every record the iterator returns ends inside its batch, and the iterator advances |
| `row/binary_array.rs` | `FlussArray`: `validate`, the three constructors, `is_null_at`, `extent`, the slot and span reads, the primitive, string, binary and nested-array getters | Never panics, whatever bytes the array holds and whatever position is asked for; every byte range a read returns lies inside the data; a nested array is built only from a range inside its parent |
| `row/binary_map.rs` | `FlussMap`: `validate`, the three constructors, `check_no_null_keys`, the accessors | Never panics, whatever the bytes; every map has exactly one value for each key |
| `client/write/idempotence.rs` | Every method of `BucketEntry`, the per-bucket idempotence state | Never panics; each operation keeps the in-flight batches in strictly increasing sequence order, with every sequence non-negative and below the next one to hand out |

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

### `KvRecord` and `KvRecordBatch`

These rely on a model of `bytes::Bytes` in `verus_std.rs`: its contents are a
sequence of at most `isize::MAX` bytes, and `len`, dereferencing and `clone`
agree with that sequence. `Bytes::slice` is reached through `slice_bytes` in
`util/mod.rs`, a one-line wrapper with a stated contract.

Not verified in these two files:

- `KvRecord::write_to_buf` writes to a `BytesMut`, and `KvRecord::row` and
  `KvRecordBatch::records` take trait objects. `records` gets its positions
  from the verified `records_span`.
- `Iterator::next` for `KvRecordIterator` only calls the verified
  `next_record`. `vstd` attaches iterator laws to `Iterator::next` that are not
  worth proving here.
- The `*_error` helpers, as in the row reader.

### `FlussArray`

The guarantee rests on a type invariant that `validate` establishes: the
element count came from a non-negative `i32`, and the header it implies (count
plus null bits) lies inside the data. Offsets and lengths found in the slots
are never trusted; each is bounds-checked before use.

One precondition falls on callers: the inherent `FlussArray::is_null_at`
requires `pos < size()`. Its verified callers are `extent`,
`check_no_null_keys` in `binary_map.rs`, and `checked_is_null_at`, which backs
`DataGetters::is_null_at` and returns an error for a position past the size.
Two callers in `row/datum.rs` are not verified. One loops over `0..arr.size()`.
The other reads a map's value array at positions below the map's size, which
is in range because of the `FlussMap` invariant below.

`calculate_header_in_bytes` requires `num_elements <= i32::MAX`. The verified
caller is `validate`; `FlussArrayWriter` also calls it and is not verified.

`extent` computes in `u64` because the offsets and lengths it adds come from
the data and their sum can exceed a 32-bit `usize`.

Not verified in `binary_array.rs`:

- `get_decimal`, `get_date`, `get_time`, `get_timestamp_ntz`,
  `get_timestamp_ltz`, `get_map` and `get_row`. They hand bytes to types Verus
  does not model, and locate those bytes through the verified reads.
- `FlussArrayWriter`, the trait implementations and `round_to_nearest_word`
  (used only by the writer).
- `calculate_fix_length_part_size`, `is_variable_length_type` and
  `is_timestamp_type`, which match on `DataType`. The first is trusted to
  return between 1 and 8.
- `extent_to_usize` and the `*_error` helpers.

### `FlussMap`

The type invariant is that the key array and the value array have the same
element count. `validate` and `from_arrays` establish it, so `entries` can
index both arrays with one position.

`check_no_null_keys` is a verified caller of `FlussArray::is_null_at`, which
discharges that function's `pos < size()` precondition.

That each array occupies exactly its own region of the map is checked by
`validate` and covered by a unit test, but it is not part of the proved
contract: `FlussArray::extent` has no postcondition.

Not verified in `binary_map.rs`:

- `entries`, `get` and the `Entries` iterator, which produce `Datum` values.
- `FlussMapWriter`.
- `concat_map_bytes`, which builds the bytes for `from_arrays`, and the
  `*_error` helpers.

### `BucketEntry` (idempotence)

This proof is about state, not bytes. `BucketEntry::wf` is the well-formedness
condition: in-flight batches are sorted by strictly increasing sequence, and
each sequence is at least 0 and below `next_sequence`. `new` establishes it and
`take_next_sequence`, `add_in_flight`, `complete`, `fail`, `remove_in_flight`
and `maybe_update_writer_id` each preserve it. It is a `requires` / `ensures`
pair, not a type invariant, so the contracts show it.

`IdempotenceManager` is not verified. It holds the `Mutex<HashMap<..>>`, takes
the lock and calls one `BucketEntry` method, so these preconditions are not
checked at its call sites:

- `take_next_sequence` requires `next_sequence < i32::MAX`. Nothing enforces
  this. At `i32::MAX` the increment panics in a debug build and wraps to a
  negative sequence in a release build, as the Java client's does.
- `add_in_flight` requires a sequence that was handed out and is not already
  in flight. The accumulator passes the value it just got from
  `next_sequence_and_increment`.

Not part of `wf`, because `fail` does not preserve it: `last_acked_sequence <
next_sequence`. Failing a batch below the last acknowledged one with
`adjust_sequences` moves `next_sequence` down to it.

The read-only queries on `IdempotenceManager` (`is_first_in_flight_batch`,
`get_adjusted_sequence`, `is_next_sequence`, `is_already_committed`,
`can_retry_for_error`) read `BucketEntry` fields directly and are not verified.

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
| `usize::div_ceil(a, b)` panics only on a zero divisor and returns `(a + b - 1) / b` | Documented behaviour |
| `i16`, `f32` and `f64` `from_ne_bytes` return without panicking | They reinterpret a fixed-size array; nothing is assumed about the value |
| The `*_error` helpers in `compacted_row_reader.rs`, `kv_record.rs`, `kv_record_batch.rs`, `binary_array.rs` and `binary_map.rs` return without panicking | Each is a single `format!` over integers, strings and `Display` values |
| `bytes::Bytes` holds a sequence of at most `isize::MAX` bytes; `len`, `Deref::deref` and `clone` agree with it | Documented behaviour of `Bytes`; the size bound holds for every Rust allocation |
| `slice_bytes(b, start, end)` returns `b[start..end]` and panics only when the range is out of bounds | It is `b.slice(start..end)`, whose documented behaviour this is |
| `i16`, `i32` and `i64` `from_le_bytes` return without panicking | They reinterpret a fixed-size array; nothing is assumed about the value |
| `crc32c::crc32c` returns without panicking | Nothing is assumed about the checksum |
| `Bytes::copy_from_slice` and `Bytes::from(Vec<u8>)` keep the bytes they are given | Documented behaviour of `Bytes` |
| `f32::from_bits` and `f64::from_bits` return without panicking | They reinterpret bits; nothing is assumed about the value |
| `crate::metadata::DataType` exists as a type | No properties are assumed about it |
| `calculate_fix_length_part_size` returns between 1 and 8 | It is one `match` whose arms are the literals 1, 2, 4 and 8 |
| A cloned `FlussArray` has the same element count | `Clone` is derived, so it copies every field |
| Cloning a `DataType` returns without panicking | Nothing is assumed about the result |
| `concat_map_bytes` returns without panicking | It appends three slices to a `Vec`; nothing is assumed about the bytes |
| `is_variable_length_type`, `is_timestamp_type` and `extent_to_usize` return without panicking | The first two are a `match` over `DataType`; the third is `usize::try_from` with an error message |

The specification itself is also trusted: `encode` in `util/varint_spec.rs` is
the definition of the format that everything else is measured against. It is
a few lines long; read it.
