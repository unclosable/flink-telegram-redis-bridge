package io.github.flinktelegrambridge.telegram;

import java.util.ArrayList;
import java.util.List;

/** Splits text without separating a UTF-16 surrogate pair or a MarkdownV2 escape pair. */
final class TelegramMessageChunker {
    static final int MAX_MESSAGE_LENGTH = 4096;

    private TelegramMessageChunker() {}

    static List<String> split(String text) {
        List<String> chunks = new ArrayList<>();
        for (int start = 0; start < text.length();) {
            int upper = Math.min(text.length(), start + MAX_MESSAGE_LENGTH);
            upper = safeEnd(text, start, upper);
            if (upper == text.length()) {
                chunks.add(text.substring(start));
                break;
            }
            int end = preferredEnd(text, start, upper);
            if (end <= start) end = upper;
            chunks.add(text.substring(start, end));
            start = end;
        }
        return chunks;
    }

    static boolean isIndividuallyValidMarkdownV2(String text) {
        if (text.endsWith("\\") && !text.endsWith("\\\\")) return false;
        int stars = 0, underscores = 0, ticks = 0;
        for (int i = 0; i < text.length(); i++) {
            char c = text.charAt(i);
            if (c == '\\' && i + 1 < text.length()) { i++; continue; }
            if (c == '*') stars++;
            else if (c == '_') underscores++;
            else if (c == '`') ticks++;
        }
        return stars % 2 == 0 && underscores % 2 == 0 && ticks % 2 == 0;
    }

    private static int preferredEnd(String text, int start, int upper) {
        for (int i = upper; i > start; i--) if (text.charAt(i - 1) == '\n') return i;
        for (int i = upper; i > start; i--) if (Character.isWhitespace(text.charAt(i - 1))) return i;
        return upper;
    }

    private static int safeEnd(String text, int start, int end) {
        if (end < text.length() && Character.isHighSurrogate(text.charAt(end - 1)) && Character.isLowSurrogate(text.charAt(end))) end--;
        if (end > start && text.charAt(end - 1) == '\\' && !isEscapedBackslash(text, start, end - 1)) end--;
        return end;
    }

    private static boolean isEscapedBackslash(String text, int start, int index) {
        int count = 0;
        for (int i = index - 1; i >= start && text.charAt(i) == '\\'; i--) count++;
        return count % 2 == 1;
    }
}
