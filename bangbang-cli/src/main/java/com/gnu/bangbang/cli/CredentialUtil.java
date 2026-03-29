package com.gnu.bangbang.cli;

/**
 * CLI 자격증명 해석 유틸리티.
 * CLI 인자 → 환경변수 순서로 fallback.
 */
final class CredentialUtil {

    private CredentialUtil() {
    }

    static String resolve(String cliValue, String envName) {
        if (cliValue != null && !cliValue.isBlank()) return cliValue;
        String envValue = System.getenv(envName);
        if (envValue != null && !envValue.isBlank()) return envValue;
        throw new IllegalArgumentException(
                "Missing credential: provide --" + envName.toLowerCase().replace('_', '-')
                        + " or set " + envName + " environment variable");
    }
}
