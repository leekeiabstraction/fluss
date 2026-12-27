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

//! Verus specification of the unsigned varint format used by `varint.rs`.
//!
//! Compiled only under Verus. See `fluss-rust/VERIFICATION.md`.

use vstd::prelude::*;
use vstd::std_specs::bits::{u32_leading_zeros, u64_leading_zeros};

verus! {

/// The varint encoding of `v`: seven bits per byte, least significant group
/// first, with the top bit of a byte set when more bytes follow.
pub open spec fn encode(v: u64) -> Seq<u8>
    decreases v,
{
    if v < 128 {
        seq![v as u8]
    } else {
        seq![(v % 128 + 128) as u8].add(encode(v / 128))
    }
}

/// What the 64-bit slice decoder computes: reads at most `fuel` bytes of `s`
/// from `pos`, or-ing each seven-bit group into `acc` at `shift`.
/// `None` when the input ends or `fuel` runs out before a terminating byte.
pub open spec fn decode64(s: Seq<u8>, pos: int, acc: u64, shift: u64, fuel: nat) -> Option<(u64, int)>
    decreases fuel,
{
    if fuel == 0 || pos < 0 || pos >= s.len() {
        None
    } else {
        let b = s[pos];
        let acc2 = acc | (((b & 0x7F) as u64) << shift);
        if b & 0x80 == 0 {
            Some((acc2, pos + 1))
        } else {
            decode64(s, pos + 1, acc2, (shift + 7) as u64, (fuel - 1) as nat)
        }
    }
}

/// The 32-bit counterpart of [`decode64`].
pub open spec fn decode32(s: Seq<u8>, pos: int, acc: u32, shift: u32, fuel: nat) -> Option<(u32, int)>
    decreases fuel,
{
    if fuel == 0 || pos < 0 || pos >= s.len() {
        None
    } else {
        let b = s[pos];
        let acc2 = acc | (((b & 0x7F) as u32) << shift);
        if b & 0x80 == 0 {
            Some((acc2, pos + 1))
        } else {
            decode32(s, pos + 1, acc2, (shift + 7) as u32, (fuel - 1) as nat)
        }
    }
}

/// Every encoding is non-empty and at most ten bytes long.
pub proof fn lemma_encode_len(v: u64)
    ensures
        1 <= encode(v).len() <= 10,
        v <= u32::MAX ==> encode(v).len() <= 5,
{
    lemma_encode_len_thresholds(v);
}

/// The length of an encoding is determined by which power of 128 bounds the value.
pub proof fn lemma_encode_len_thresholds(v: u64)
    ensures
        v < 0x80 ==> encode(v).len() == 1,
        0x80 <= v < 0x4000 ==> encode(v).len() == 2,
        0x4000 <= v < 0x20_0000 ==> encode(v).len() == 3,
        0x20_0000 <= v < 0x1000_0000 ==> encode(v).len() == 4,
        0x1000_0000 <= v < 0x8_0000_0000 ==> encode(v).len() == 5,
        0x8_0000_0000 <= v < 0x400_0000_0000 ==> encode(v).len() == 6,
        0x400_0000_0000 <= v < 0x2_0000_0000_0000 ==> encode(v).len() == 7,
        0x2_0000_0000_0000 <= v < 0x100_0000_0000_0000 ==> encode(v).len() == 8,
        0x100_0000_0000_0000 <= v < 0x8000_0000_0000_0000 ==> encode(v).len() == 9,
        0x8000_0000_0000_0000 <= v ==> encode(v).len() == 10,
    decreases v,
{
    if v >= 128 {
        lemma_encode_len_thresholds(v / 128);
    }
}

/// One iteration of the 32-bit encoder loop emits the head of the encoding.
pub proof fn lemma_encode_step32(v: u32)
    requires
        v & !0x7Fu32 != 0,
    ensures
        (v >> 7) < v,
        encode(v as u64) == seq![((v as u8) & 0x7F) | 0x80].add(encode((v >> 7) as u64)),
{
    assert(v >= 128 && (v >> 7) < v && (v >> 7) as u64 == (v as u64) / 128
        && ((v as u8) & 0x7F) | 0x80 == ((v as u64) % 128 + 128) as u8) by (bit_vector)
        requires
            v & !0x7Fu32 != 0,
    ;
}

/// The 32-bit encoder loop exits on the final, single-byte encoding.
pub proof fn lemma_encode_last32(v: u32)
    requires
        v & !0x7Fu32 == 0,
    ensures
        encode(v as u64) == seq![v as u8],
{
    assert(v < 128) by (bit_vector)
        requires
            v & !0x7Fu32 == 0,
    ;
}

/// One iteration of the 64-bit encoder loop emits the head of the encoding.
pub proof fn lemma_encode_step64(v: u64)
    requires
        v & !0x7Fu64 != 0,
    ensures
        (v >> 7) < v,
        encode(v) == seq![((v as u8) & 0x7F) | 0x80].add(encode(v >> 7)),
{
    assert(v >= 128 && (v >> 7) < v && (v >> 7) == v / 128
        && ((v as u8) & 0x7F) | 0x80 == (v % 128 + 128) as u8) by (bit_vector)
        requires
            v & !0x7Fu64 != 0,
    ;
}

/// The 64-bit encoder loop exits on the final, single-byte encoding.
pub proof fn lemma_encode_last64(v: u64)
    requires
        v & !0x7Fu64 == 0,
    ensures
        encode(v) == seq![v as u8],
{
    assert(v < 128) by (bit_vector)
        requires
            v & !0x7Fu64 == 0,
    ;
}

/// A successful decode consumes between one and `fuel` bytes, all inside `s`.
pub proof fn lemma_decode64_bounds(s: Seq<u8>, pos: int, acc: u64, shift: u64, fuel: nat)
    ensures
        decode64(s, pos, acc, shift, fuel) matches Some((_, next)) ==> pos < next <= s.len() && next
            - pos <= fuel,
    decreases fuel,
{
    if fuel > 0 && 0 <= pos < s.len() && s[pos] & 0x80 != 0 {
        lemma_decode64_bounds(
            s,
            pos + 1,
            acc | (((s[pos] & 0x7F) as u64) << shift),
            (shift + 7) as u64,
            (fuel - 1) as nat,
        );
    }
}

/// A successful decode consumes between one and `fuel` bytes, all inside `s`.
pub proof fn lemma_decode32_bounds(s: Seq<u8>, pos: int, acc: u32, shift: u32, fuel: nat)
    ensures
        decode32(s, pos, acc, shift, fuel) matches Some((_, next)) ==> pos < next <= s.len() && next
            - pos <= fuel,
    decreases fuel,
{
    if fuel > 0 && 0 <= pos < s.len() && s[pos] & 0x80 != 0 {
        lemma_decode32_bounds(
            s,
            pos + 1,
            acc | (((s[pos] & 0x7F) as u32) << shift),
            (shift + 7) as u32,
            (fuel - 1) as nat,
        );
    }
}

/// Decoding the encoding of `w`, mid-stream: the generalisation that the
/// round-trip theorems below are instances of.
proof fn lemma_decode64_encode(s: Seq<u8>, pos: int, w: u64, acc: u64, shift: u64, fuel: nat)
    requires
        0 <= pos,
        pos + encode(w).len() <= s.len(),
        s.subrange(pos, pos + encode(w).len()) == encode(w),
        fuel >= encode(w).len(),
        shift < 64,
        w <= u64::MAX >> shift,
    ensures
        decode64(s, pos, acc, shift, fuel) == Some((acc | (w << shift), pos + encode(w).len())),
    decreases w,
{
    let e = encode(w);
    let b = s[pos];
    assert(b == s.subrange(pos, pos + e.len())[0]);
    if w < 128 {
        assert(b & 0x80 == 0 && ((b & 0x7F) as u64) == w) by (bit_vector)
            requires
                w < 128,
                b == w as u8,
        ;
    } else {
        let w2 = w / 128;
        let acc2 = acc | (((b & 0x7F) as u64) << shift);
        assert(b == (w % 128 + 128) as u8);
        assert(b & 0x80 != 0 && shift <= 56 && w2 <= u64::MAX >> ((shift + 7) as u64) && acc2 | (w2 << (
        (shift + 7) as u64)) == acc | (w << shift)) by (bit_vector)
            requires
                w >= 128,
                b == (w % 128 + 128) as u8,
                w2 == w / 128,
                shift < 64,
                w <= u64::MAX >> shift,
                acc2 == acc | (((b & 0x7F) as u64) << shift),
        ;
        let tail = s.subrange(pos + 1, pos + 1 + encode(w2).len());
        assert forall|i: int| 0 <= i < encode(w2).len() implies #[trigger] tail[i] == encode(w2)[i] by {
            assert(s.subrange(pos, pos + e.len())[i + 1] == e[i + 1]);
        }
        assert(tail =~= encode(w2));
        lemma_decode64_encode(s, pos + 1, w2, acc2, (shift + 7) as u64, (fuel - 1) as nat);
    }
}

/// The 32-bit counterpart of [`lemma_decode64_encode`].
proof fn lemma_decode32_encode(s: Seq<u8>, pos: int, w: u32, acc: u32, shift: u32, fuel: nat)
    requires
        0 <= pos,
        pos + encode(w as u64).len() <= s.len(),
        s.subrange(pos, pos + encode(w as u64).len()) == encode(w as u64),
        fuel >= encode(w as u64).len(),
        shift < 32,
        w <= u32::MAX >> shift,
    ensures
        decode32(s, pos, acc, shift, fuel) == Some(
            (acc | (w << shift), pos + encode(w as u64).len()),
        ),
    decreases w,
{
    let e = encode(w as u64);
    let b = s[pos];
    assert(b == s.subrange(pos, pos + e.len())[0]);
    if w < 128 {
        assert(b & 0x80 == 0 && ((b & 0x7F) as u32) == w) by (bit_vector)
            requires
                w < 128,
                b == (w as u64) as u8,
        ;
    } else {
        let w2 = w / 128;
        let acc2 = acc | (((b & 0x7F) as u32) << shift);
        assert(b == ((w as u64) % 128 + 128) as u8);
        assert(w2 as u64 == (w as u64) / 128);
        assert(b & 0x80 != 0 && shift <= 24 && w2 <= u32::MAX >> ((shift + 7) as u32) && acc2 | (w2 << (
        (shift + 7) as u32)) == acc | (w << shift)) by (bit_vector)
            requires
                w >= 128,
                b == ((w as u64) % 128 + 128) as u8,
                w2 == w / 128,
                shift < 32,
                w <= u32::MAX >> shift,
                acc2 == acc | (((b & 0x7F) as u32) << shift),
        ;
        let tail = s.subrange(pos + 1, pos + 1 + encode(w2 as u64).len());
        assert forall|i: int| 0 <= i < encode(w2 as u64).len() implies #[trigger] tail[i] == encode(
            w2 as u64,
        )[i] by {
            assert(s.subrange(pos, pos + e.len())[i + 1] == e[i + 1]);
        }
        assert(tail =~= encode(w2 as u64));
        lemma_decode32_encode(s, pos + 1, w2, acc2, (shift + 7) as u32, (fuel - 1) as nat);
    }
}

/// Round trip, 64-bit: wherever the encoding of `v` sits in a buffer, the
/// decoder returns `v` and the position just past it.
pub proof fn lemma_decode64_roundtrip(s: Seq<u8>, pos: int, v: u64, fuel: nat)
    requires
        0 <= pos,
        pos + encode(v).len() <= s.len(),
        s.subrange(pos, pos + encode(v).len()) == encode(v),
        fuel >= encode(v).len(),
    ensures
        decode64(s, pos, 0, 0, fuel) == Some((v, pos + encode(v).len())),
{
    assert(v <= u64::MAX >> 0u64) by (bit_vector);
    lemma_decode64_encode(s, pos, v, 0, 0, fuel);
    assert(0u64 | (v << 0u64) == v) by (bit_vector);
}

/// Round trip, 32-bit: wherever the encoding of `v` sits in a buffer, the
/// decoder returns `v` and the position just past it.
pub proof fn lemma_decode32_roundtrip(s: Seq<u8>, pos: int, v: u32, fuel: nat)
    requires
        0 <= pos,
        pos + encode(v as u64).len() <= s.len(),
        s.subrange(pos, pos + encode(v as u64).len()) == encode(v as u64),
        fuel >= encode(v as u64).len(),
    ensures
        decode32(s, pos, 0, 0, fuel) == Some((v, pos + encode(v as u64).len())),
{
    assert(v <= u32::MAX >> 0u32) by (bit_vector);
    lemma_decode32_encode(s, pos, v, 0, 0, fuel);
    assert(0u32 | (v << 0u32) == v) by (bit_vector);
}

/// The branch-free size formula for `u32` computes the encoded length.
pub proof fn lemma_size_formula32(v: u32)
    ensures
        v.leading_zeros() <= 32,
        ((((38 - v.leading_zeros()) * 74899) as u32) >> 19) + (v.leading_zeros() >> 5) == encode(
            v as u64,
        ).len(),
{
    let lz = v.leading_zeros();
    vstd::std_specs::bits::axiom_u32_leading_zeros(v);
    lemma_encode_len_thresholds(v as u64);
    let k = (((38 - lz) * 74899) as u32) >> 19;
    if lz == 32 {
        assert((((38u32 - 32u32) * 74899u32) as u32) >> 19 == 0) by (bit_vector);
        assert(32u32 >> 5 == 1) by (bit_vector);
    } else {
        assert(lz >> 5 == 0 && ((k == 1 && v < 0x80) || (k == 2 && 0x80 <= v < 0x4000) || (k == 3
            && 0x4000 <= v < 0x20_0000) || (k == 4 && 0x20_0000 <= v < 0x1000_0000) || (k == 5
            && 0x1000_0000 <= v))) by (bit_vector)
            requires
                lz < 32,
                (v >> sub(31u32, lz)) & 1u32 != 0u32,
                v >> sub(32u32, lz) == 0,
                k == (((38 - lz) * 74899) as u32) >> 19,
        ;
    }
}

/// The branch-free size formula for `u64` computes the encoded length.
pub proof fn lemma_size_formula64(v: u64)
    ensures
        0 <= u64_leading_zeros(v) <= 64,
        ({
            let lz = u64_leading_zeros(v) as u32;
            ((((70 - lz) * 74899) as u32) >> 19) + (lz >> 6) == encode(v).len()
        }),
{
    let lz = u64_leading_zeros(v) as u32;
    vstd::std_specs::bits::axiom_u64_leading_zeros(v);
    lemma_encode_len_thresholds(v);
    let k = (((70 - lz) * 74899) as u32) >> 19;
    if lz == 64 {
        assert((((70u32 - 64u32) * 74899u32) as u32) >> 19 == 0) by (bit_vector);
        assert(64u32 >> 6 == 1) by (bit_vector);
    } else {
        let lz64 = lz as u64;
        assert(lz >> 6 == 0 && ((k == 1 && v < 0x80) || (k == 2 && 0x80 <= v < 0x4000) || (k == 3
            && 0x4000 <= v < 0x20_0000) || (k == 4 && 0x20_0000 <= v < 0x1000_0000) || (k == 5
            && 0x1000_0000 <= v < 0x8_0000_0000) || (k == 6 && 0x8_0000_0000 <= v
            < 0x400_0000_0000) || (k == 7 && 0x400_0000_0000 <= v < 0x2_0000_0000_0000) || (k == 8
            && 0x2_0000_0000_0000 <= v < 0x100_0000_0000_0000) || (k == 9 && 0x100_0000_0000_0000
            <= v < 0x8000_0000_0000_0000) || (k == 10 && 0x8000_0000_0000_0000 <= v))) by (bit_vector)
            requires
                lz < 64,
                lz64 == lz as u64,
                (v >> sub(63u64, lz64)) & 1u64 != 0u64,
                v >> sub(64u64, lz64) == 0,
                k == (((70 - lz) * 74899) as u32) >> 19,
        ;
    }
}

/// How the unrolled decoder's view of a byte as `i8` relates to the masks
/// used by [`decode32`].
pub proof fn lemma_byte_as_i8(b: u8)
    ensures
        ((b as i8) >= 0) == (b & 0x80 == 0),
        (b as i8) >= 0 ==> (b as i8) as u32 == (b & 0x7F) as u32,
        ((b as i8) & 127) as u32 == (b & 0x7F) as u32,
        0u32 | (((b & 0x7F) as u32) << 0u32) == (b & 0x7F) as u32,
{
    assert(((b as i8) >= 0) == (b & 0x80 == 0)) by (bit_vector);
    assert((b as i8) >= 0 ==> (b as i8) as u32 == (b & 0x7F) as u32) by (bit_vector);
    assert(((b as i8) & 127) as u32 == (b & 0x7F) as u32) by (bit_vector);
    assert(0u32 | (((b & 0x7F) as u32) << 0u32) == (b & 0x7F) as u32) by (bit_vector);
}

} // verus!
