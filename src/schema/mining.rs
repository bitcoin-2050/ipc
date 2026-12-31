// Copyright 2026 Mounir R'Quiba
// SPDX-License-Identifier: Apache-2.0

//! `interface Mining` and `interface BlockTemplate` with their structs (`mining.capnp`, file
//! `@0xc77d03df6a41b505`).

use super::{CONTEXT_FIRST, Execution, InterfaceId, Method};

/// The file's identifier.
pub const FILE_ID: u64 = 0xc77d_03df_6a41_b505;
/// `interface Mining`.
pub const MINING: InterfaceId = InterfaceId(0xf9c6_8436_df3a_f39e);
/// `interface BlockTemplate`.
pub const BLOCK_TEMPLATE: InterfaceId = InterfaceId(0xf967_1ad8_41b2_f622);

/// `const maxMoney :Int64 = 2100000000000000`.
pub const MAX_MONEY_SATS: i64 = 2_100_000_000_000_000;
/// `const maxDouble :Float64 = 1.7976931348623157e308`.
pub const MAX_DOUBLE: f64 = f64::MAX;
/// `const defaultBlockReservedWeight :UInt32 = 8000`.
pub const DEFAULT_BLOCK_RESERVED_WEIGHT: u64 = 8_000;
/// `const defaultCoinbaseOutputMaxAdditionalSigops :UInt32 = 400`.
pub const DEFAULT_COINBASE_OUTPUT_MAX_ADDITIONAL_SIGOPS: u64 = 400;

/// A method of `Mining` with a `Context` first.
const fn mining_method(ordinal: u16, name: &'static str) -> Method {
    Method {
        interface: MINING,
        ordinal,
        name,
        execution: CONTEXT_FIRST,
    }
}

/// A method of `BlockTemplate` with a `Context` first.
const fn template_method(ordinal: u16, name: &'static str) -> Method {
    Method {
        interface: BLOCK_TEMPLATE,
        ordinal,
        name,
        execution: CONTEXT_FIRST,
    }
}

/// `isTestChain @0 (context) -> (result: Bool)`.
pub const IS_TEST_CHAIN: Method = mining_method(0, "isTestChain");
/// `isInitialBlockDownload @1 (context) -> (result: Bool)`.
pub const IS_INITIAL_BLOCK_DOWNLOAD: Method = mining_method(1, "isInitialBlockDownload");
/// `getTip @2 (context) -> (result: Common.BlockRef, hasResult: Bool)`.
pub const GET_TIP: Method = mining_method(2, "getTip");
/// `waitTipChanged @3 (context, currentTip: Data, timeout: Float64 = .maxDouble) ->
/// (result: Common.BlockRef)`.
pub const WAIT_TIP_CHANGED: Method = mining_method(3, "waitTipChanged");
/// `createNewBlock @4 (context, options: BlockCreateOptions, cooldown: Bool = true) ->
/// (result: BlockTemplate)`.
pub const CREATE_NEW_BLOCK: Method = mining_method(4, "createNewBlock");
/// `checkBlock @5 (context, block: Data, options: BlockCheckOptions) -> (reason: Text,
/// debug: Text, result: Bool)`.
pub const CHECK_BLOCK: Method = mining_method(5, "checkBlock");
/// `interrupt @6 () -> ()`: no `Context`, run at once.
pub const INTERRUPT: Method = Method {
    interface: MINING,
    ordinal: 6,
    name: "interrupt",
    execution: Execution::OnEventLoop,
};
/// `submitBlock @7 (context, block: Data) -> (reason: Text, debug: Text, result: Bool)`.
pub const SUBMIT_BLOCK: Method = mining_method(7, "submitBlock");
/// `getTransactionsByTxID @8 (context, txids: List(Data)) -> (result: List(Data))`.
pub const GET_TRANSACTIONS_BY_TXID: Method = mining_method(8, "getTransactionsByTxID");
/// `getTransactionsByWitnessID @9 (context, wtxids: List(Data)) -> (result: List(Data))`.
pub const GET_TRANSACTIONS_BY_WITNESS_ID: Method = mining_method(9, "getTransactionsByWitnessID");

/// The methods of `Mining`.
pub const MINING_METHODS: [Method; 10] = [
    IS_TEST_CHAIN,
    IS_INITIAL_BLOCK_DOWNLOAD,
    GET_TIP,
    WAIT_TIP_CHANGED,
    CREATE_NEW_BLOCK,
    CHECK_BLOCK,
    INTERRUPT,
    SUBMIT_BLOCK,
    GET_TRANSACTIONS_BY_TXID,
    GET_TRANSACTIONS_BY_WITNESS_ID,
];

/// `destroy @0 (context) -> ()`.
pub const DESTROY: Method = template_method(0, "destroy");
/// `getBlockHeader @1 (context) -> (result: Data)`.
pub const GET_BLOCK_HEADER: Method = template_method(1, "getBlockHeader");
/// `getBlock @2 (context) -> (result: Data)`.
pub const GET_BLOCK: Method = template_method(2, "getBlock");
/// `getTxFees @3 (context) -> (result: List(Int64))`.
pub const GET_TX_FEES: Method = template_method(3, "getTxFees");
/// `getTxSigops @4 (context) -> (result: List(Int64))`.
pub const GET_TX_SIGOPS: Method = template_method(4, "getTxSigops");
/// `getCoinbaseTx @5 (context) -> (result: CoinbaseTx)`.
pub const GET_COINBASE_TX: Method = template_method(5, "getCoinbaseTx");
/// `getCoinbaseMerklePath @6 (context) -> (result: List(Data))`.
pub const GET_COINBASE_MERKLE_PATH: Method = template_method(6, "getCoinbaseMerklePath");
/// `submitSolutionOld7 @7 (…) -> (result: Bool)`: deprecated, answered by an error.
pub const SUBMIT_SOLUTION_OLD_7: Method = template_method(7, "submitSolutionOld7");
/// `waitNext @8 (context, options: BlockWaitOptions) -> (result: BlockTemplate)`.
pub const WAIT_NEXT: Method = template_method(8, "waitNext");
/// `interruptWait @9 () -> ()`: no `Context`, run at once.
pub const INTERRUPT_WAIT: Method = Method {
    interface: BLOCK_TEMPLATE,
    ordinal: 9,
    name: "interruptWait",
    execution: Execution::OnEventLoop,
};
/// `submitSolution @10 (context, version: UInt32, timestamp: UInt32, nonce: UInt32,
/// coinbase: Data) -> (reason: Text, debug: Text, result: Bool)`.
pub const SUBMIT_SOLUTION: Method = template_method(10, "submitSolution");

/// The methods of `BlockTemplate`.
pub const BLOCK_TEMPLATE_METHODS: [Method; 11] = [
    DESTROY,
    GET_BLOCK_HEADER,
    GET_BLOCK,
    GET_TX_FEES,
    GET_TX_SIGOPS,
    GET_COINBASE_TX,
    GET_COINBASE_MERKLE_PATH,
    SUBMIT_SOLUTION_OLD_7,
    WAIT_NEXT,
    INTERRUPT_WAIT,
    SUBMIT_SOLUTION,
];

/// The error a node answers to `submitSolutionOld7`.
pub const SUBMIT_SOLUTION_OLD_7_ERROR: &str =
    "Old submitSolution (@7) not supported. Please update your client!";

/// `getTip`'s results.
pub mod get_tip_results {
    use crate::wire::{DataField, PointerField, StructSize};

    /// Its size.
    pub const SIZE: StructSize = StructSize::new(1, 1);
    /// `result @0 :Common.BlockRef`.
    pub const RESULT: PointerField = PointerField::new(0);
    /// `hasResult @1 :Bool`.
    pub const HAS_RESULT: DataField<bool> = DataField::new(0, false);
}

/// `waitTipChanged`'s parameters.
pub mod wait_tip_changed_params {
    use crate::wire::{DataField, PointerField, StructSize};

    /// Its size.
    pub const SIZE: StructSize = StructSize::new(1, 2);
    /// `context @0`.
    pub const CONTEXT: PointerField = PointerField::new(0);
    /// `currentTip @1 :Data`.
    pub const CURRENT_TIP: PointerField = PointerField::new(1);
    /// `timeout @2 :Float64 = .maxDouble`, in milliseconds.
    pub const TIMEOUT_MS: DataField<f64> = DataField::new(0, super::MAX_DOUBLE);
}

/// `createNewBlock`'s parameters.
pub mod create_new_block_params {
    use crate::wire::{DataField, PointerField, StructSize};

    /// Its size.
    pub const SIZE: StructSize = StructSize::new(1, 2);
    /// `context @0`.
    pub const CONTEXT: PointerField = PointerField::new(0);
    /// `options @1 :BlockCreateOptions`.
    pub const OPTIONS: PointerField = PointerField::new(1);
    /// `cooldown @2 :Bool = true`.
    pub const COOLDOWN: DataField<bool> = DataField::new(0, true);
}

/// `checkBlock`'s parameters.
pub mod check_block_params {
    use crate::wire::{PointerField, StructSize};

    /// Its size.
    pub const SIZE: StructSize = StructSize::new(0, 3);
    /// `context @0`.
    pub const CONTEXT: PointerField = PointerField::new(0);
    /// `block @1 :Data`.
    pub const BLOCK: PointerField = PointerField::new(1);
    /// `options @2 :BlockCheckOptions`.
    pub const OPTIONS: PointerField = PointerField::new(2);
}

/// `submitBlock`'s parameters.
pub mod submit_block_params {
    use crate::wire::{PointerField, StructSize};

    /// Its size.
    pub const SIZE: StructSize = StructSize::new(0, 2);
    /// `context @0`.
    pub const CONTEXT: PointerField = PointerField::new(0);
    /// `block @1 :Data`.
    pub const BLOCK: PointerField = PointerField::new(1);
}

/// `getTransactionsByTxID`'s and `getTransactionsByWitnessID`'s parameters.
pub mod get_transactions_params {
    use crate::wire::{PointerField, StructSize};

    /// Its size.
    pub const SIZE: StructSize = StructSize::new(0, 2);
    /// `context @0`.
    pub const CONTEXT: PointerField = PointerField::new(0);
    /// `txids @1` or `wtxids @1 :List(Data)`.
    pub const IDENTIFIERS: PointerField = PointerField::new(1);
}

/// `submitSolution`'s (and `submitSolutionOld7`'s) parameters.
pub mod submit_solution_params {
    use crate::wire::{DataField, PointerField, StructSize};

    /// Its size.
    pub const SIZE: StructSize = StructSize::new(2, 2);
    /// `context @0`.
    pub const CONTEXT: PointerField = PointerField::new(0);
    /// `version @1 :UInt32`.
    pub const VERSION: DataField<u32> = DataField::new(0, 0);
    /// `timestamp @2 :UInt32`.
    pub const TIMESTAMP: DataField<u32> = DataField::new(1, 0);
    /// `nonce @3 :UInt32`.
    pub const NONCE: DataField<u32> = DataField::new(2, 0);
    /// `coinbase @4 :Data`.
    pub const COINBASE: PointerField = PointerField::new(1);
}

/// `waitNext`'s parameters.
pub mod wait_next_params {
    use crate::wire::{PointerField, StructSize};

    /// Its size.
    pub const SIZE: StructSize = StructSize::new(0, 2);
    /// `context @0`.
    pub const CONTEXT: PointerField = PointerField::new(0);
    /// `options @1 :BlockWaitOptions`.
    pub const OPTIONS: PointerField = PointerField::new(1);
}

/// `struct BlockCreateOptions`.
pub mod block_create_options {
    use crate::wire::{DataField, StructSize};

    /// Its size.
    pub const SIZE: StructSize = StructSize::new(3, 0);
    /// `useMempool @0 :Bool = true`.
    pub const USE_MEMPOOL: DataField<bool> = DataField::new(0, true);
    /// `blockReservedWeight @1 :UInt64 = .defaultBlockReservedWeight`.
    pub const BLOCK_RESERVED_WEIGHT: DataField<u64> =
        DataField::new(1, super::DEFAULT_BLOCK_RESERVED_WEIGHT);
    /// `coinbaseOutputMaxAdditionalSigops @2 :UInt64 =
    /// .defaultCoinbaseOutputMaxAdditionalSigops`.
    pub const COINBASE_OUTPUT_MAX_ADDITIONAL_SIGOPS: DataField<u64> =
        DataField::new(2, super::DEFAULT_COINBASE_OUTPUT_MAX_ADDITIONAL_SIGOPS);
}

/// `struct BlockWaitOptions`.
pub mod block_wait_options {
    use crate::wire::{DataField, StructSize};

    /// Its size.
    pub const SIZE: StructSize = StructSize::new(2, 0);
    /// `timeout @0 :Float64 = .maxDouble`, in milliseconds.
    pub const TIMEOUT_MS: DataField<f64> = DataField::new(0, super::MAX_DOUBLE);
    /// `feeThreshold @1 :Int64 = .maxMoney`, in satoshis.
    pub const FEE_THRESHOLD_SATS: DataField<i64> = DataField::new(1, super::MAX_MONEY_SATS);
}

/// `struct BlockCheckOptions`.
pub mod block_check_options {
    use crate::wire::{DataField, StructSize};

    /// Its size.
    pub const SIZE: StructSize = StructSize::new(1, 0);
    /// `checkMerkleRoot @0 :Bool = true`.
    pub const CHECK_MERKLE_ROOT: DataField<bool> = DataField::new(0, true);
    /// `checkPow @1 :Bool = true`.
    pub const CHECK_POW: DataField<bool> = DataField::new(1, true);
}

/// `struct CoinbaseTx`.
pub mod coinbase_tx {
    use crate::wire::{DataField, PointerField, StructSize};

    /// Its size.
    pub const SIZE: StructSize = StructSize::new(3, 3);
    /// `version @0 :UInt32`.
    pub const VERSION: DataField<u32> = DataField::new(0, 0);
    /// `sequence @1 :UInt32`.
    pub const SEQUENCE: DataField<u32> = DataField::new(1, 0);
    /// `scriptSigPrefix @2 :Data`.
    pub const SCRIPT_SIG_PREFIX: PointerField = PointerField::new(0);
    /// `witness @3 :Data`.
    pub const WITNESS: PointerField = PointerField::new(1);
    /// `blockRewardRemaining @4 :Int64`.
    pub const BLOCK_REWARD_REMAINING_SATS: DataField<i64> = DataField::new(1, 0);
    /// `requiredOutputs @5 :List(Data)`.
    pub const REQUIRED_OUTPUTS: PointerField = PointerField::new(2);
    /// `lockTime @6 :UInt32`.
    pub const LOCK_TIME: DataField<u32> = DataField::new(4, 0);
}
