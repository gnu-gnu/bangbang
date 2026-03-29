package com.gnu.bangbang.ir;

/**
 * leader-epoch-checkpoint 파일의 엔트리: (에포크, 시작 오프셋).
 */
public record LeaderEpochEntry(int epoch, long startOffset) {
}
