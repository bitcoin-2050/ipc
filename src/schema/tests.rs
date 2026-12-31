// Copyright 2026 Mounir R'Quiba
// SPDX-License-Identifier: Apache-2.0

//! The schema constants, derived again from their source: each interface identifier is
//! the compiler's child identifier of its file and name (MD5, RFC 1321, written here for
//! the test), each method appears once, and each struct's fields fit in its size.

use std::fmt::Write;

use super::*;
use crate::wire::{DataField, WireValue};

/// MD5's per-round shift amounts (RFC 1321, section 3.4).
const SHIFTS: [u32; 64] = [
    7, 12, 17, 22, 7, 12, 17, 22, 7, 12, 17, 22, 7, 12, 17, 22, 5, 9, 14, 20, 5, 9, 14, 20, 5, 9,
    14, 20, 5, 9, 14, 20, 4, 11, 16, 23, 4, 11, 16, 23, 4, 11, 16, 23, 4, 11, 16, 23, 6, 10, 15,
    21, 6, 10, 15, 21, 6, 10, 15, 21, 6, 10, 15, 21,
];

/// MD5's table `T[i] = floor(2^32 * |sin(i)|)` (RFC 1321, section 3.4).
const SINE_TABLE: [u32; 64] = [
    0xd76a_a478,
    0xe8c7_b756,
    0x2420_70db,
    0xc1bd_ceee,
    0xf57c_0faf,
    0x4787_c62a,
    0xa830_4613,
    0xfd46_9501,
    0x6980_98d8,
    0x8b44_f7af,
    0xffff_5bb1,
    0x895c_d7be,
    0x6b90_1122,
    0xfd98_7193,
    0xa679_438e,
    0x49b4_0821,
    0xf61e_2562,
    0xc040_b340,
    0x265e_5a51,
    0xe9b6_c7aa,
    0xd62f_105d,
    0x0244_1453,
    0xd8a1_e681,
    0xe7d3_fbc8,
    0x21e1_cde6,
    0xc337_07d6,
    0xf4d5_0d87,
    0x455a_14ed,
    0xa9e3_e905,
    0xfcef_a3f8,
    0x676f_02d9,
    0x8d2a_4c8a,
    0xfffa_3942,
    0x8771_f681,
    0x6d9d_6122,
    0xfde5_380c,
    0xa4be_ea44,
    0x4bde_cfa9,
    0xf6bb_4b60,
    0xbebf_bc70,
    0x289b_7ec6,
    0xeaa1_27fa,
    0xd4ef_3085,
    0x0488_1d05,
    0xd9d4_d039,
    0xe6db_99e5,
    0x1fa2_7cf8,
    0xc4ac_5665,
    0xf429_2244,
    0x432a_ff97,
    0xab94_23a7,
    0xfc93_a039,
    0x655b_59c3,
    0x8f0c_cc92,
    0xffef_f47d,
    0x8584_5dd1,
    0x6fa8_7e4f,
    0xfe2c_e6e0,
    0xa301_4314,
    0x4e08_11a1,
    0xf753_7e82,
    0xbd3a_f235,
    0x2ad7_d2bb,
    0xeb86_d391,
];

/// MD5 of `input` (RFC 1321), for this test only.
fn md5(input: &[u8]) -> [u8; 16] {
    let mut message = input.to_vec();
    let bit_length = u64::try_from(input.len()).unwrap().wrapping_mul(8);
    message.push(0x80);
    while message.len() % 64 != 56 {
        message.push(0);
    }
    message.extend_from_slice(&bit_length.to_le_bytes());
    let mut state = [0x6745_2301_u32, 0xefcd_ab89, 0x98ba_dcfe, 0x1032_5476];
    for block in message.chunks(64) {
        let words: Vec<u32> = block
            .chunks(4)
            .map(|bytes| u32::from_le_bytes(bytes.try_into().unwrap()))
            .collect();
        let [mut first, mut second, mut third, mut fourth] = state;
        for i in 0..64 {
            let (mixed, index) = match i / 16 {
                0 => ((second & third) | (!second & fourth), i),
                1 => ((fourth & second) | (!fourth & third), (5 * i + 1) % 16),
                2 => (second ^ third ^ fourth, (3 * i + 5) % 16),
                _ => (third ^ (second | !fourth), (7 * i) % 16),
            };
            let rotated = first
                .wrapping_add(mixed)
                .wrapping_add(SINE_TABLE[i])
                .wrapping_add(words[index])
                .rotate_left(SHIFTS[i]);
            first = fourth;
            fourth = third;
            third = second;
            second = second.wrapping_add(rotated);
        }
        state[0] = state[0].wrapping_add(first);
        state[1] = state[1].wrapping_add(second);
        state[2] = state[2].wrapping_add(third);
        state[3] = state[3].wrapping_add(fourth);
    }
    let mut digest = [0_u8; 16];
    for (chunk, word) in digest.chunks_mut(4).zip(state) {
        chunk.copy_from_slice(&word.to_le_bytes());
    }
    digest
}

/// The compiler's `generateChildId`: MD5 of the parent's identifier (little-endian) then
/// the name, the first eight bytes read big-endian, top bit set.
fn child_id(parent: u64, name: &str) -> u64 {
    let mut input = parent.to_le_bytes().to_vec();
    input.extend_from_slice(name.as_bytes());
    let digest = md5(&input);
    u64::from_be_bytes(digest[..8].try_into().unwrap()) | (1 << 63)
}

#[test]
fn derived_md5_meets_the_rfc_1321_vectors() {
    let hex = |digest: [u8; 16]| {
        let mut text = String::new();
        for byte in digest {
            write!(text, "{byte:02x}").unwrap();
        }
        text
    };
    assert_eq!(hex(md5(b"")), "d41d8cd98f00b204e9800998ecf8427e");
    assert_eq!(hex(md5(b"abc")), "900150983cd24fb0d6963f7d28e17f72");
    assert_eq!(
        hex(md5(
            b"12345678901234567890123456789012345678901234567890123456789012345678901234567890"
        )),
        "57edf4a22be3c955ac49da2e2107b67a"
    );
}

#[test]
fn derived_every_interface_identifier_is_the_child_id_of_its_file_and_name() {
    let expected = [
        (init::INIT, init::FILE_ID, "Init"),
        (mining::MINING, mining::FILE_ID, "Mining"),
        (mining::BLOCK_TEMPLATE, mining::FILE_ID, "BlockTemplate"),
        (echo::ECHO, echo::FILE_ID, "Echo"),
        (rpc_interface::RPC, rpc_interface::FILE_ID, "Rpc"),
        (proxy::THREAD_MAP, proxy::FILE_ID, "ThreadMap"),
        (proxy::THREAD, proxy::FILE_ID, "Thread"),
    ];
    for (interface, file, name) in expected {
        assert_eq!(interface.0, child_id(file, name), "{name}");
    }
}

#[test]
fn derived_each_method_appears_once_with_the_schema_s_ordinals() {
    let methods = all_methods();
    for (index, method) in methods.iter().enumerate() {
        let duplicates = methods
            .iter()
            .skip(index + 1)
            .filter(|other| other.interface == method.interface && other.ordinal == method.ordinal)
            .count();
        assert_eq!(duplicates, 0, "{}", method.name);
        assert_eq!(find_method(method.interface, method.ordinal), Some(*method));
    }
    assert_eq!(mining::SUBMIT_SOLUTION.ordinal, 10);
    assert_eq!(mining::WAIT_NEXT.ordinal, 8);
    assert_eq!(init::MAKE_MINING.ordinal, 3);
    assert_eq!(find_method(mining::MINING, 10), None);
}

/// Whether `field` lies inside a data section of `data_words` words.
fn fits<Value: WireValue>(field: DataField<Value>, data_words: u16) -> bool {
    field.bit_offset() + u64::from(Value::BITS) <= u64::from(data_words) * 64
}

#[test]
fn derived_each_struct_s_fields_fit_in_its_size() {
    use mining::{block_check_options, block_create_options, block_wait_options, coinbase_tx};
    let coinbase_size = coinbase_tx::SIZE;
    assert!(fits(coinbase_tx::LOCK_TIME, coinbase_size.data_words));
    assert!(fits(
        coinbase_tx::BLOCK_REWARD_REMAINING_SATS,
        coinbase_size.data_words
    ));
    assert!(coinbase_tx::REQUIRED_OUTPUTS.index() < coinbase_size.pointer_count);
    let options_size = block_create_options::SIZE;
    assert!(fits(
        block_create_options::COINBASE_OUTPUT_MAX_ADDITIONAL_SIGOPS,
        options_size.data_words
    ));
    assert!(fits(
        block_wait_options::FEE_THRESHOLD_SATS,
        block_wait_options::SIZE.data_words
    ));
    assert!(fits(
        block_check_options::CHECK_POW,
        block_check_options::SIZE.data_words
    ));
    let solution_size = mining::submit_solution_params::SIZE;
    assert!(fits(
        mining::submit_solution_params::NONCE,
        solution_size.data_words
    ));
    assert!(mining::submit_solution_params::COINBASE.index() < solution_size.pointer_count);
    assert!(fits(
        mining::wait_tip_changed_params::TIMEOUT_MS,
        mining::wait_tip_changed_params::SIZE.data_words
    ));
    assert!(fits(
        mining::create_new_block_params::COOLDOWN,
        mining::create_new_block_params::SIZE.data_words
    ));
    assert!(fits(
        mining::get_tip_results::HAS_RESULT,
        mining::get_tip_results::SIZE.data_words
    ));
    assert!(fits(
        common::block_ref::HEIGHT,
        common::block_ref::SIZE.data_words
    ));
}

/// The numbers below are those of the compiler of Cap'n Proto, and not ours: `capnp compile -o-` of version 1.6.1, on the
/// schemas of `bitcoin` 32.1. The client and the server of every other test read our constants: one that is wrong is wrong
/// on both sides, which then agree.
fn assert_number<Value: WireValue + PartialEq + std::fmt::Debug>(
    name: &str,
    ours: DataField<Value>,
    first_bit: u64,
    default: Value,
) {
    assert_eq!(ours.bit_offset(), first_bit, "{name}");
    assert_eq!(ours.default_value(), default, "{name}");
}

/// The same for the pointers of a struct of `data_words` words of numbers, in their order.
fn assert_layout(name: &str, ours: StructSize, data_words: u16, pointers: &[PointerField]) {
    let pointer_count = u16::try_from(pointers.len()).unwrap();
    assert_eq!(ours, StructSize::new(data_words, pointer_count), "{name}");
    for (index, pointer) in (0..).zip(pointers) {
        assert_eq!(pointer.index(), index, "{name}");
    }
}

#[test]
fn derived_what_a_miner_sends_is_where_the_schema_puts_it() {
    use mining::block_check_options as checked;
    use mining::check_block_params as check;
    use mining::submit_block_params as block;
    use mining::submit_solution_params as solution;

    assert_layout(
        "submitSolution",
        solution::SIZE,
        2,
        &[solution::CONTEXT, solution::COINBASE],
    );
    assert_number("version", solution::VERSION, 0, 0);
    assert_number("timestamp", solution::TIMESTAMP, 32, 0);
    assert_number("nonce", solution::NONCE, 64, 0);
    assert_layout(
        "submitBlock",
        block::SIZE,
        0,
        &[block::CONTEXT, block::BLOCK],
    );
    let pointers = [check::CONTEXT, check::BLOCK, check::OPTIONS];
    assert_layout("checkBlock", check::SIZE, 0, &pointers);
    assert_layout("BlockCheckOptions", checked::SIZE, 1, &[]);
    assert_number("checkMerkleRoot", checked::CHECK_MERKLE_ROOT, 0, true);
    assert_number("checkPow", checked::CHECK_POW, 1, true);
}

#[test]
fn derived_what_a_miner_asks_is_where_the_schema_puts_it() {
    use mining::block_create_options as created;
    use mining::block_wait_options as waited;
    use mining::create_new_block_params as create;
    use mining::get_transactions_params as identifiers;
    use mining::wait_next_params as next;
    use mining::wait_tip_changed_params as tip;

    assert_layout(
        "createNewBlock",
        create::SIZE,
        1,
        &[create::CONTEXT, create::OPTIONS],
    );
    assert_number("cooldown", create::COOLDOWN, 0, true);
    assert_layout("BlockCreateOptions", created::SIZE, 3, &[]);
    assert_number("useMempool", created::USE_MEMPOOL, 0, true);
    assert_number(
        "blockReservedWeight",
        created::BLOCK_RESERVED_WEIGHT,
        64,
        8_000,
    );
    let sigops = created::COINBASE_OUTPUT_MAX_ADDITIONAL_SIGOPS;
    assert_number("coinbaseOutputMaxAdditionalSigops", sigops, 128, 400);
    assert_layout(
        "waitTipChanged",
        tip::SIZE,
        1,
        &[tip::CONTEXT, tip::CURRENT_TIP],
    );
    assert_number("timeout", tip::TIMEOUT_MS, 0, 1.797_693_134_862_315_7e308);
    assert_layout("waitNext", next::SIZE, 0, &[next::CONTEXT, next::OPTIONS]);
    assert_layout("BlockWaitOptions", waited::SIZE, 2, &[]);
    assert_number(
        "timeout",
        waited::TIMEOUT_MS,
        0,
        1.797_693_134_862_315_7e308,
    );
    assert_number(
        "feeThreshold",
        waited::FEE_THRESHOLD_SATS,
        64,
        2_100_000_000_000_000,
    );
    let pointers = [identifiers::CONTEXT, identifiers::IDENTIFIERS];
    assert_layout("getTransactionsByTxID", identifiers::SIZE, 0, &pointers);
}

#[test]
fn derived_what_a_node_answers_is_where_the_schema_puts_it() {
    use common::block_ref as block;
    use mining::coinbase_tx as coinbase;
    use mining::get_tip_results as tip;
    use verdict_results as verdict;

    let pointers = [
        coinbase::SCRIPT_SIG_PREFIX,
        coinbase::WITNESS,
        coinbase::REQUIRED_OUTPUTS,
    ];
    assert_layout("CoinbaseTx", coinbase::SIZE, 3, &pointers);
    assert_number("version", coinbase::VERSION, 0, 0);
    assert_number("sequence", coinbase::SEQUENCE, 32, 0);
    assert_number(
        "blockRewardRemaining",
        coinbase::BLOCK_REWARD_REMAINING_SATS,
        64,
        0,
    );
    assert_number("lockTime", coinbase::LOCK_TIME, 128, 0);
    assert_layout("BlockRef", block::SIZE, 1, &[block::HASH]);
    assert_number("height", block::HEIGHT, 0, 0);
    assert_layout("getTip", tip::SIZE, 1, &[tip::RESULT]);
    assert_number("hasResult", tip::HAS_RESULT, 0, false);
    assert_layout(
        "submitBlock",
        verdict::SIZE,
        1,
        &[verdict::REASON, verdict::DEBUG],
    );
    assert_number("result", verdict::RESULT, 0, false);
    assert_layout(
        "getBlock",
        pointer_result::SIZE,
        0,
        &[pointer_result::RESULT],
    );
    assert_layout("isTestChain", bool_result::SIZE, 1, &[]);
    assert_number("result", bool_result::RESULT, 0, false);
}

#[test]
fn derived_the_rest_of_a_connection_is_where_the_schema_puts_it() {
    use echo::echo_params as echoed;
    use init::construct_struct as construct;
    use proxy::{context, make_pool_params as pool, make_thread_params as thread};
    use rpc_interface::execute_rpc_params as command;

    assert_layout(
        "Context",
        context::SIZE,
        0,
        &[context::THREAD, context::CALLBACK_THREAD],
    );
    assert_layout("makeThread", thread::SIZE, 0, &[thread::NAME]);
    assert_layout("makePool", pool::SIZE, 1, &[]);
    assert_number("count", pool::COUNT, 0, 0);
    assert_layout("construct", construct::SIZE, 0, &[construct::THREAD_MAP]);
    assert_layout(
        "makeMining",
        context_only_params::SIZE,
        0,
        &[context_only_params::CONTEXT],
    );
    assert_layout("echo", echoed::SIZE, 0, &[echoed::CONTEXT, echoed::ECHO]);
    let pointers = [
        command::CONTEXT,
        command::REQUEST,
        command::URI,
        command::USER,
    ];
    assert_layout("executeRpc", command::SIZE, 0, &pointers);
}

const MINING_ID: u64 = 0xf9c6_8436_df3a_f39e;
const TEMPLATE_ID: u64 = 0xf967_1ad8_41b2_f622;
const INIT_ID: u64 = 0x8838_c700_ba5c_ba65;
const ECHO_ID: u64 = 0xd36b_8964_0dc9_4399;
const RPC_ID: u64 = 0xacb1_d37f_0a71_3129;
const THREAD_MAP_ID: u64 = 0xee5e_3717_9ad9_dc9d;
const THREAD_ID: u64 = 0x81c1_e260_0d0b_56c5;

/// Each constant that a client calls, then the interface, the number and the name of the schema.
const METHODS_OF_THE_SCHEMA: [(Method, u64, u16, &str); 32] = [
    (mining::IS_TEST_CHAIN, MINING_ID, 0, "isTestChain"),
    (
        mining::IS_INITIAL_BLOCK_DOWNLOAD,
        MINING_ID,
        1,
        "isInitialBlockDownload",
    ),
    (mining::GET_TIP, MINING_ID, 2, "getTip"),
    (mining::WAIT_TIP_CHANGED, MINING_ID, 3, "waitTipChanged"),
    (mining::CREATE_NEW_BLOCK, MINING_ID, 4, "createNewBlock"),
    (mining::CHECK_BLOCK, MINING_ID, 5, "checkBlock"),
    (mining::INTERRUPT, MINING_ID, 6, "interrupt"),
    (mining::SUBMIT_BLOCK, MINING_ID, 7, "submitBlock"),
    (
        mining::GET_TRANSACTIONS_BY_TXID,
        MINING_ID,
        8,
        "getTransactionsByTxID",
    ),
    (
        mining::GET_TRANSACTIONS_BY_WITNESS_ID,
        MINING_ID,
        9,
        "getTransactionsByWitnessID",
    ),
    (mining::DESTROY, TEMPLATE_ID, 0, "destroy"),
    (mining::GET_BLOCK_HEADER, TEMPLATE_ID, 1, "getBlockHeader"),
    (mining::GET_BLOCK, TEMPLATE_ID, 2, "getBlock"),
    (mining::GET_TX_FEES, TEMPLATE_ID, 3, "getTxFees"),
    (mining::GET_TX_SIGOPS, TEMPLATE_ID, 4, "getTxSigops"),
    (mining::GET_COINBASE_TX, TEMPLATE_ID, 5, "getCoinbaseTx"),
    (
        mining::GET_COINBASE_MERKLE_PATH,
        TEMPLATE_ID,
        6,
        "getCoinbaseMerklePath",
    ),
    (
        mining::SUBMIT_SOLUTION_OLD_7,
        TEMPLATE_ID,
        7,
        "submitSolutionOld7",
    ),
    (mining::WAIT_NEXT, TEMPLATE_ID, 8, "waitNext"),
    (mining::INTERRUPT_WAIT, TEMPLATE_ID, 9, "interruptWait"),
    (mining::SUBMIT_SOLUTION, TEMPLATE_ID, 10, "submitSolution"),
    (init::CONSTRUCT, INIT_ID, 0, "construct"),
    (init::MAKE_ECHO, INIT_ID, 1, "makeEcho"),
    (init::MAKE_MINING_OLD_2, INIT_ID, 2, "makeMiningOld2"),
    (init::MAKE_MINING, INIT_ID, 3, "makeMining"),
    (init::MAKE_RPC, INIT_ID, 4, "makeRpc"),
    (echo::DESTROY, ECHO_ID, 0, "destroy"),
    (echo::ECHO_METHOD, ECHO_ID, 1, "echo"),
    (rpc_interface::EXECUTE_RPC, RPC_ID, 0, "executeRpc"),
    (proxy::MAKE_THREAD, THREAD_MAP_ID, 0, "makeThread"),
    (proxy::MAKE_POOL, THREAD_MAP_ID, 1, "makePool"),
    (proxy::GET_NAME, THREAD_ID, 0, "getName"),
];

#[test]
fn derived_each_method_has_the_number_of_the_schema() {
    for (method, interface, ordinal, name) in METHODS_OF_THE_SCHEMA {
        let ours = (method.interface.0, method.ordinal, method.name);
        assert_eq!(ours, (interface, ordinal, name));
    }
    assert_eq!(all_methods().len(), METHODS_OF_THE_SCHEMA.len());
}
