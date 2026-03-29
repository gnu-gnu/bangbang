package com.gnu.bangbang.ir;

/**
 * .txnindex 파일의 엔트리: 중단된 트랜잭션 정보.
 */
public record AbortedTxn(long producerId, long firstOffset, long lastOffset, long lastStableOffset) {
}
