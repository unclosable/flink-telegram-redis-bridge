package io.github.flinktelegrambridge.telegram;

import org.junit.jupiter.api.Test;
import org.apache.flink.api.java.ClosureCleaner;
import org.apache.flink.api.common.ExecutionConfig.ClosureCleanerLevel;
import org.apache.flink.util.InstantiationUtil;
import org.telegram.telegrambots.meta.api.objects.replykeyboard.ForceReplyKeyboard;
import io.github.flinktelegrambridge.protocol.TelegramPayloads;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;

import java.io.IOException;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

class TelegramMessageSinkFunctionTest {
    @Test
    void deliverySettingsAndConfiguredSinkRoundTripThroughFlinkSerialization() throws Exception {
        TelegramMessageSinkFunction.DeliverySettings settings =
                new TelegramMessageSinkFunction.DeliverySettings(3, 500, true, "harness:outbound:dead-letter");

        byte[] settingsBytes = InstantiationUtil.serializeObject(settings);
        assertEquals(settings, InstantiationUtil.deserializeObject(settingsBytes, getClass().getClassLoader()));

        TelegramMessageSinkFunction sink = new TelegramMessageSinkFunction(
                List.of(new io.github.flinktelegrambridge.config.AppConfig.TelegramBotConfig("personal", "token", "123")));
        ClosureCleaner.clean(sink, ClosureCleanerLevel.RECURSIVE, true);
        byte[] sinkBytes = InstantiationUtil.serializeObject(sink);
        assertNotNull(InstantiationUtil.deserializeObject(sinkBytes, getClass().getClassLoader()));
    }

    @Test
    void everyPipelineOperatorRoundTripsThroughFlinkSerialization() throws Exception {
        assertCleanAndRoundTrips(new HarnessOutboundSourceFunction());
        assertCleanAndRoundTrips(new TelegramLongPollingSourceFunction("personal", "token"));
        assertCleanAndRoundTrips(new TelegramToHarnessEnvelopeFunction());
        assertCleanAndRoundTrips(new HarnessRedisStreamSinkFunction("harness:inbound"));
        assertCleanAndRoundTrips(new TelegramMessageSinkFunction(List.of(new io.github.flinktelegrambridge.config.AppConfig.TelegramBotConfig("personal", "token", "123"))));
    }

    @Test
    void freeTextReplyKeyboardIncludesInputPlaceholder() {
        ForceReplyKeyboard keyboard = TelegramMessageSinkFunction.freeTextReplyKeyboard();

        assertTrue(keyboard.getForceReply());
        assertEquals("Type your answer…", keyboard.getInputFieldPlaceholder());
    }

    @Test
    void passesMarkdownParseModeToTelegramRequest() {
        var request = TelegramMessageSinkFunction.sendMessageOf(
                new TelegramPayloads.TelegramOutboundMessage("123", "*done*", "MarkdownV2", false, null), "123");
        assertEquals("MarkdownV2", request.getParseMode());
    }

    @Test
    void chunksLongMarkdownWithoutBreakingEscapePairs() {
        String text = "a".repeat(4095) + "\\!" + "b".repeat(4903);
        List<String> chunks = TelegramMessageChunker.split(text);
        assertEquals(text, String.join("", chunks));
        assertTrue(chunks.stream().allMatch(part -> part.length() <= TelegramMessageChunker.MAX_MESSAGE_LENGTH));
        assertTrue(chunks.stream().noneMatch(part -> part.endsWith("\\")));
    }

    @Test
    void longTextDeliversMoreThanOneMessage() {
        List<String> delivered = new ArrayList<>();
        TelegramMessageSinkFunction sink = sink((bot, request) -> { delivered.add(request.getText()); return new org.telegram.telegrambots.meta.api.objects.message.Message(); }, (stream, json) -> { throw new AssertionError("no DLQ"); });
        String text = "x".repeat(TelegramMessageChunker.MAX_MESSAGE_LENGTH + 1);
        assertDoesNotThrow(() -> sink.invoke(payload(text), null));
        assertTrue(delivered.size() > 1);
        assertEquals(text, String.join("", delivered));
    }

    @Test
    void chunksDoNotSplitEmojiSurrogatePair() {
        String text = "a".repeat(4095) + "😀" + "b";
        List<String> chunks = TelegramMessageChunker.split(text);
        assertEquals(text, String.join("", chunks));
        assertTrue(chunks.stream().noneMatch(part -> Character.isHighSurrogate(part.charAt(part.length() - 1))));
    }

    @Test
    void retriesTransientFailureThenSucceeds() {
        AtomicInteger attempts = new AtomicInteger();
        List<String> dead = new ArrayList<>();
        TelegramMessageSinkFunction sink = sink((bot, request) -> {
            if (attempts.incrementAndGet() < 3) throw new IOException("timeout");
            return null;
        }, (stream, json) -> dead.add(json));
        assertDoesNotThrow(() -> sink.invoke(payload("hello"), null));
        assertEquals(3, attempts.get());
        assertTrue(dead.isEmpty());
    }

    @Test
    void permanentFailureIsNotRetriedAndIsDeadLettered() {
        AtomicInteger attempts = new AtomicInteger(); List<String> dead = new ArrayList<>();
        TelegramMessageSinkFunction sink = sink((bot, request) -> { attempts.incrementAndGet(); throw new IllegalStateException("[400] Bad Request: chat not found"); }, (stream, json) -> dead.add(json));
        assertDoesNotThrow(() -> sink.invoke(payload("hello"), null));
        assertEquals(1, attempts.get()); assertEquals(1, dead.size()); assertTrue(dead.get(0).contains("attempt_count\":1"));
    }

    @Test
    void markdownParseFailureRetriesChunkAsPlainTextWithoutDeadLettering() {
        AtomicInteger attempts = new AtomicInteger(); List<String> parseModes = new ArrayList<>(); List<String> dead = new ArrayList<>();
        TelegramMessageSinkFunction sink = sink((bot, request) -> {
            parseModes.add(request.getParseMode());
            if (attempts.incrementAndGet() == 1) throw new IllegalStateException("[400] Bad Request: CAN'T  PARSE entities");
            return null;
        }, (stream, json) -> dead.add(json));

        assertDoesNotThrow(() -> sink.invoke(payload("*technical reply*", "MarkdownV2"), null));

        assertEquals("MarkdownV2", parseModes.get(0));
        assertNull(parseModes.get(1));
        assertEquals(2, attempts.get());
        assertTrue(dead.isEmpty());
    }

    @Test
    void markdownParseFailureWhosePlainTextFallbackFailsIsDeadLettered() {
        AtomicInteger attempts = new AtomicInteger(); List<String> parseModes = new ArrayList<>(); List<String> dead = new ArrayList<>();
        TelegramMessageSinkFunction sink = sink((bot, request) -> {
            parseModes.add(request.getParseMode()); attempts.incrementAndGet();
            if (parseModes.size() == 1) throw new IllegalStateException("[400] Bad Request: can't parse entities");
            throw new IllegalStateException("[400] Bad Request: chat not found");
        }, (stream, json) -> dead.add(json));

        assertDoesNotThrow(() -> sink.invoke(payload("*technical reply*", "MarkdownV2"), null));

        assertEquals("MarkdownV2", parseModes.get(0));
        assertNull(parseModes.get(1));
        assertEquals(2, attempts.get());
        assertEquals(1, dead.size());
        assertTrue(dead.get(0).contains("chat not found"));
    }

    @Test
    void nonParsePermanentFailureIsNotRetriedAsPlainText() {
        AtomicInteger attempts = new AtomicInteger(); List<String> parseModes = new ArrayList<>(); List<String> dead = new ArrayList<>();
        TelegramMessageSinkFunction sink = sink((bot, request) -> {
            parseModes.add(request.getParseMode()); attempts.incrementAndGet();
            throw new IllegalStateException("[400] Bad Request: chat not found");
        }, (stream, json) -> dead.add(json));

        assertDoesNotThrow(() -> sink.invoke(payload("*technical reply*", "MarkdownV2"), null));

        assertEquals(List.of("MarkdownV2"), parseModes);
        assertEquals(1, attempts.get());
        assertEquals(1, dead.size());
    }

    @Test
    void markdownParseFallbackOnlyResendsTheRejectedChunk() {
        List<String> sent = new ArrayList<>(); List<String> parseModes = new ArrayList<>(); List<String> dead = new ArrayList<>();
        String firstChunk = "a".repeat(TelegramMessageChunker.MAX_MESSAGE_LENGTH);
        List<String> chunks = TelegramMessageChunker.split(firstChunk + " b");
        TelegramMessageSinkFunction sink = sink((bot, request) -> {
            sent.add(request.getText()); parseModes.add(request.getParseMode());
            if (sent.size() == 2) throw new IllegalStateException("[400] Bad Request: can't parse entities");
            return new org.telegram.telegrambots.meta.api.objects.message.Message();
        }, (stream, json) -> dead.add(json));

        assertDoesNotThrow(() -> sink.invoke(payload(firstChunk + " b", "MarkdownV2"), null));

        assertEquals(chunks.get(0), sent.get(0));
        assertEquals(chunks.get(1), sent.get(1));
        assertEquals(chunks.get(1), sent.get(2));
        assertEquals(List.of("MarkdownV2", "MarkdownV2"), parseModes.subList(0, 2));
        assertNull(parseModes.get(2));
        assertTrue(dead.isEmpty());
    }

    @Test
    void exhaustedRetriesAreDeadLetteredWithoutEscaping() {
        AtomicInteger attempts = new AtomicInteger(); List<String> dead = new ArrayList<>();
        TelegramMessageSinkFunction sink = sink((bot, request) -> { attempts.incrementAndGet(); throw new IOException("timeout"); }, (stream, json) -> dead.add(json));
        assertDoesNotThrow(() -> sink.invoke(payload("hello"), null));
        assertEquals(3, attempts.get()); assertEquals(1, dead.size()); assertTrue(dead.get(0).contains("attempt_count\":3"));
    }

    @Test
    void exhaustedRetriesDeadLetterAndDlqFailureDoesNotEscape() {
        AtomicInteger attempts = new AtomicInteger();
        TelegramMessageSinkFunction sink = sink((bot, request) -> { attempts.incrementAndGet(); throw new IOException("connection reset"); }, (stream, json) -> { throw new IllegalStateException("redis down"); });
        assertDoesNotThrow(() -> sink.invoke(payload("hello"), null));
        assertEquals(3, attempts.get());
    }

    private static TelegramMessageSinkFunction sink(TelegramMessageSinkFunction.TelegramSender sender, TelegramMessageSinkFunction.DeadLetterWriter dead) {
        return new TelegramMessageSinkFunction(List.of(new io.github.flinktelegrambridge.config.AppConfig.TelegramBotConfig("personal", "token", "123")), new TelegramMessageSinkFunction.DeliverySettings(3, 0, true, "dlq"), sender, dead, millis -> {});
    }

    private static String payload(String text) {
        return "{\"chatId\":\"123\",\"text\":\"" + text + "\"}";
    }

    private static String payload(String text, String parseMode) {
        return "{\"chatId\":\"123\",\"text\":\"" + text + "\",\"parseMode\":\"" + parseMode + "\"}";
    }

    private static <T extends Serializable> T flinkRoundTrip(T value) throws Exception {
        return InstantiationUtil.deserializeObject(
                InstantiationUtil.serializeObject(value), TelegramMessageSinkFunctionTest.class.getClassLoader());
    }
    private static <T extends Serializable> void assertCleanAndRoundTrips(T value) throws Exception {
        assertNotNull(flinkRoundTrip(value));
        ClosureCleaner.clean(value, ClosureCleanerLevel.RECURSIVE, true);
        assertNotNull(flinkRoundTrip(value));
    }
}
