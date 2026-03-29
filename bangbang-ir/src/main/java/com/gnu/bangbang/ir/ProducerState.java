package com.gnu.bangbang.ir;

/**
 * Producer snapshot의 개별 producer 상태.
 */
public record ProducerState(
        long producerId,
        short producerEpoch,
        int lastSequence,
        long lastOffset,
        int coordinatorEpoch,
        long currentTxnFirstOffset
) {
}
