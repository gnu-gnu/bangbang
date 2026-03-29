package com.gnu.bangbang.ir;

/**
 * .timeindex 파일의 엔트리: (타임스탬프, 상대 오프셋).
 */
public record TimeIndexEntry(long timestamp, int relativeOffset) {
}
