package com.gnu.bangbang.ir;

/**
 * .index 파일의 엔트리: (상대 오프셋, 파일 내 위치).
 */
public record IndexEntry(int relativeOffset, int position) {
}
