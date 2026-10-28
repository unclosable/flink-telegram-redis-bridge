package io.github.flinktelegrambridge.service;

import io.github.flinktelegrambridge.protocol.HarnessEnvelope;
import io.github.flinktelegrambridge.protocol.HarnessParseResult;
import io.github.flinktelegrambridge.protocol.QuestionCallbackBinding;
import io.github.flinktelegrambridge.protocol.QuestionCallbackOption;
import io.github.flinktelegrambridge.protocol.RoutingDecision;
import io.github.flinktelegrambridge.protocol.TelegramPayloads;
import io.github.flinktelegrambridge.telegram.MarkdownV2Renderer;

import com.fasterxml.jackson.databind.JsonNode;

import java.util.Map;
import java.util.List;
import java.util.ArrayList;
import java.util.UUID;
import java.util.Set;
import java.util.Base64;

/**
 * Routes a parsed outbound envelope to a Telegram delivery decision.
 *
 * <ul>
 *   <li>{@code assistant_message} &rarr; forward {@code content.text} to Telegram.</li>
 *   <li>{@code error} &rarr; forward a short error text when a chat id is resolvable.</li>
 *   <li>{@code system_command_result} &rarr; forward {@code content.message} to Telegram.</li>
 *   <li>{@code question_request} &rarr; render each question with opaque callback buttons.</li>
 *   <li>malformed / unsupported / unknown &rarr; drop safely (never throw, never retry forever).</li>
 * </ul>
 *
 * <p>Pure logic: no Redis, no Telegram, no Flink. The chat id is recovered from
 * {@code metadata.chatId}, falling back to the trailing {@code :chat:<chatId>}
 * marker in {@code conversation_id}. The bot id is recovered from
 * {@code metadata.botId}, then from {@code telegram:<botId>:chat:<chatId>}.
 */
public final class HarnessOutboundRouter {

    public static final String CONVERSATION_CHAT_MARKER = ":chat:";
    private static final String TELEGRAM_CONVERSATION_PREFIX = "telegram:";
    private static final int MAX_ERROR_TEXT_LENGTH = 500;
    private final Set<String> allowedBotIds;
    private final boolean groupMessageEnabled;
    private final long outboundImageMaxBytes;

    public HarnessOutboundRouter() {
        this(Set.of(), false, 10_485_760L);
    }

    public HarnessOutboundRouter(Set<String> allowedBotIds, boolean groupMessageEnabled) {
        this(allowedBotIds, groupMessageEnabled, 10_485_760L);
    }
    public HarnessOutboundRouter(Set<String> allowedBotIds, boolean groupMessageEnabled, long outboundImageMaxBytes) {
        this.allowedBotIds = Set.copyOf(allowedBotIds);
        this.groupMessageEnabled = groupMessageEnabled;
        this.outboundImageMaxBytes = outboundImageMaxBytes;
    }

    public RoutingDecision route(HarnessParseResult result) {
        if (result.isMalformed()) {
            return RoutingDecision.drop("malformed envelope dropped: " + result.reason());
        }
        if (result.isUnsupportedType()) {
            return RoutingDecision.drop("unsupported envelope type dropped: " + result.type());
        }
        HarnessEnvelope envelope = result.envelope();
        switch (envelope.type()) {
            case HarnessEnvelope.TYPE_ASSISTANT_MESSAGE:
                return routeAssistantMessage(envelope);
            case HarnessEnvelope.TYPE_ERROR:
                return routeError(envelope);
            case HarnessEnvelope.TYPE_SYSTEM_COMMAND_RESULT:
                return routeSystemCommandResult(envelope);
            case HarnessEnvelope.TYPE_GROUP_MESSAGE:
                return routeGroupMessage(envelope);
            case HarnessEnvelope.TYPE_QUESTION_REQUEST:
                return routeQuestionRequest(envelope);
            default:
                return RoutingDecision.drop("unsupported outbound type dropped: " + envelope.type());
        }
    }

    private RoutingDecision routeGroupMessage(HarnessEnvelope envelope) {
        if (!groupMessageEnabled) return RoutingDecision.drop("group_message dropped: feature disabled");
        String text = textOf(envelope.content());
        if (text == null || text.isBlank()) return RoutingDecision.drop("group_message dropped: blank text");
        String targetChatId = metadataString(envelope, "target_chat_id");
        if (targetChatId == null) return RoutingDecision.drop("group_message dropped: missing target_chat_id");
        String botId = metadataString(envelope, "bot_id");
        if (botId == null) return RoutingDecision.drop("group_message dropped: missing bot_id");
        if (!allowedBotIds.contains(botId)) return RoutingDecision.drop("group_message dropped: unknown bot_id " + botId);
        boolean markdown = envelope.contentType() != null && "text/markdown".equalsIgnoreCase(envelope.contentType());
        String rendered = markdown ? MarkdownV2Renderer.render(text) : text;
        return RoutingDecision.forward(new TelegramPayloads.TelegramOutboundMessage(
                targetChatId, rendered, markdown ? "MarkdownV2" : "", false, botId));
    }

    private RoutingDecision routeAssistantMessage(HarnessEnvelope envelope) {
        String chatId = resolveChatId(envelope);
        if (chatId == null) {
            return RoutingDecision.drop("assistant_message dropped: no resolvable chatId");
        }
        List<Object> payloads = new ArrayList<>();
        String botId = resolveBotId(envelope);
        JsonNode images = envelope.content() == null ? null : envelope.content().get(HarnessEnvelope.CONTENT_IMAGES);
        if (images != null && images.isArray()) for (JsonNode image : images) {
            String mediaType = nonBlankString(image.get("media_type"));
            String data = nonBlankString(image.get("data"));
            String name = nonBlankString(image.get("name"));
            if (mediaType == null || !mediaType.startsWith("image/") || data == null) {
                warnSkippedImage(name, "missing data or non-image media type");
                continue;
            }
            // Reject before Base64 decoding: decoded bytes can never exceed this bound when the
            // canonical encoded form is within cap * 4 / 3 plus padding slack.
            long maxEncodedLength = (outboundImageMaxBytes * 4L + 2L) / 3L + 8L;
            if (data.length() > maxEncodedLength) {
                warnSkippedImage(name, "encoded payload exceeds " + outboundImageMaxBytes + " byte cap");
                continue;
            }
            final byte[] decoded;
            try {
                decoded = Base64.getDecoder().decode(data);
            } catch (IllegalArgumentException invalid) {
                warnSkippedImage(name, "invalid base64");
                continue;
            }
            if (decoded.length > outboundImageMaxBytes) {
                warnSkippedImage(name, "decoded payload exceeds " + outboundImageMaxBytes + " byte cap");
                continue;
            }
            if (!Base64.getEncoder().encodeToString(decoded).equals(data)) {
                warnSkippedImage(name, "non-canonical base64");
                continue;
            }
            payloads.add(new TelegramPayloads.TelegramOutboundPhoto(chatId, botId,
                    name == null ? "image" : name, mediaType, data));
        }
        String text = textOf(envelope.content());
        if (text != null && !text.isBlank()) {
            boolean markdown = envelope.contentType() != null && "text/markdown".equalsIgnoreCase(envelope.contentType());
            payloads.add(new TelegramPayloads.TelegramOutboundMessage(chatId, markdown ? MarkdownV2Renderer.render(text) : text,
                    markdown ? "MarkdownV2" : "", false, botId));
        }
        return payloads.isEmpty() ? RoutingDecision.drop("assistant_message dropped: blank text and no valid images") : RoutingDecision.forwardPayloads(payloads);
    }

    private static void warnSkippedImage(String name, String reason) {
        org.slf4j.LoggerFactory.getLogger(HarnessOutboundRouter.class)
                .warn("Skipping outbound image name={}: {}", name, reason);
    }

    private RoutingDecision routeError(HarnessEnvelope envelope) {
        String chatId = resolveChatId(envelope);
        String detail = textOf(envelope.content());
        if (detail == null || detail.isBlank()) {
            detail = "An unexpected error occurred.";
        }
        if (detail.length() > MAX_ERROR_TEXT_LENGTH) {
            detail = detail.substring(0, MAX_ERROR_TEXT_LENGTH) + "...";
        }
        if (chatId == null) {
            return RoutingDecision.drop("error dropped (no resolvable chatId): " + detail);
        }
        return forwardText(chatId, "Error: " + detail, envelope);
    }

    private RoutingDecision routeSystemCommandResult(HarnessEnvelope envelope) {
        String chatId = resolveChatId(envelope);
        if (chatId == null) {
            return RoutingDecision.drop("system_command_result dropped: no resolvable chatId");
        }
        String status = nonBlankString(envelope.content() == null ? null : envelope.content().get("status"));
        String message = nonBlankString(envelope.content() == null ? null : envelope.content().get("message"));
        if (message == null) {
            message = "ok".equals(status) ? "Command succeeded." : "Command failed.";
        }
        return forwardText(chatId, message, envelope);
    }

    private RoutingDecision routeQuestionRequest(HarnessEnvelope envelope) {
        String chatId = resolveChatId(envelope);
        if (chatId == null) {
            return RoutingDecision.drop("question_request dropped: no resolvable chatId");
        }
        if (envelope.correlationId() == null || envelope.correlationId().isBlank()) {
            return RoutingDecision.drop("question_request dropped: missing correlation_id");
        }
        JsonNode rawQuestions = envelope.content() == null ? null : envelope.content().get("questions");
        if (rawQuestions == null || !rawQuestions.isArray() || rawQuestions.isEmpty()) {
            return RoutingDecision.drop("question_request dropped: missing questions");
        }

        List<TelegramPayloads.TelegramOutboundMessage> messages = new ArrayList<>();
        List<QuestionCallbackBinding> bindings = new ArrayList<>();
        String botId = resolveBotId(envelope);
        for (JsonNode rawQuestion : rawQuestions) {
            if (!rawQuestion.isObject()) {
                return RoutingDecision.drop("question_request dropped: invalid question shape");
            }
            String questionId = nonBlankString(rawQuestion.get("id"));
            String text = nonBlankString(rawQuestion.get("text"));
            if (questionId == null || text == null) {
                return RoutingDecision.drop("question_request dropped: question id/text missing");
            }
            boolean multiSelect = rawQuestion.path("multi_select").asBoolean(false);
            List<QuestionCallbackOption> callbackOptions = new ArrayList<>();
            JsonNode rawOptions = rawQuestion.get("options");
            if (rawOptions != null && rawOptions.isArray()) {
                for (JsonNode rawOption : rawOptions) {
                    String option = nonBlankString(rawOption);
                    if (option == null) continue;
                    String callbackKey = UUID.randomUUID().toString();
                    callbackOptions.add(new QuestionCallbackOption(callbackKey, option));
                }
            }
            String completionKey = callbackOptions.isEmpty() ? null : UUID.randomUUID().toString();
            List<List<TelegramPayloads.TelegramInlineKeyboardButton>> keyboard = new ArrayList<>();
            String confirmKey = multiSelect && !callbackOptions.isEmpty() ? UUID.randomUUID().toString() : null;
            for (QuestionCallbackOption option : callbackOptions) {
                keyboard.add(List.of(new TelegramPayloads.TelegramInlineKeyboardButton(option.value(), "hq:" + option.callbackKey())));
                bindings.add(new QuestionCallbackBinding(
                        option.callbackKey(), envelope.correlationId(), envelope.conversationId(), questionId,
                        option.value(), chatId, botId, multiSelect, callbackOptions, confirmKey, false, false, text, completionKey));
            }
            if (confirmKey != null) {
                keyboard.add(List.of(new TelegramPayloads.TelegramInlineKeyboardButton("Confirm", "hq:" + confirmKey)));
                bindings.add(new QuestionCallbackBinding(
                        confirmKey, envelope.correlationId(), envelope.conversationId(), questionId,
                        "", chatId, botId, true, callbackOptions, confirmKey, true, false, text, completionKey));
            }
            QuestionCallbackBinding freeTextBinding = null;
            if (callbackOptions.isEmpty()) {
                String freeTextKey = UUID.randomUUID().toString();
                freeTextBinding = new QuestionCallbackBinding(
                        freeTextKey, envelope.correlationId(), envelope.conversationId(), questionId,
                        "", chatId, botId, false, List.of(), null, false, true, text);
                bindings.add(freeTextBinding);
            }
            messages.add(new TelegramPayloads.TelegramOutboundMessage(
                    chatId, text, "", false, botId, keyboard, freeTextBinding != null, freeTextBinding));
        }
        return RoutingDecision.forward(messages, bindings);
    }

    /**
     * Recovers the Telegram chat id from {@code metadata.chatId}, falling back to
     * parsing the trailing {@code :chat:<chatId>} marker in {@code conversation_id}.
     */
    public static String resolveChatId(HarnessEnvelope envelope) {
        if (envelope == null) {
            return null;
        }
        Object metadataChatId = envelope.metadata() == null ? null : envelope.metadata().get("chatId");
        if (metadataChatId != null && !metadataChatId.toString().isBlank()) {
            return metadataChatId.toString().trim();
        }
        String conversationId = envelope.conversationId();
        if (conversationId == null) {
            return null;
        }
        int markerIndex = conversationId.lastIndexOf(CONVERSATION_CHAT_MARKER);
        if (markerIndex < 0) {
            return null;
        }
        String chatId = conversationId.substring(markerIndex + CONVERSATION_CHAT_MARKER.length());
        return chatId.isBlank() ? null : chatId;
    }

    static String resolveBotId(HarnessEnvelope envelope) {
        String metadataBotId = metadataString(envelope, "botId");
        if (metadataBotId != null) {
            return metadataBotId;
        }

        // Connector replies can omit botId; recover it so shared Telegram chats use their originating bot.
        String conversationId = envelope == null ? null : envelope.conversationId();
        if (conversationId == null || !conversationId.startsWith(TELEGRAM_CONVERSATION_PREFIX)) {
            return null;
        }
        int markerIndex = conversationId.lastIndexOf(CONVERSATION_CHAT_MARKER);
        if (markerIndex <= TELEGRAM_CONVERSATION_PREFIX.length()) {
            return null;
        }
        String chatId = conversationId.substring(markerIndex + CONVERSATION_CHAT_MARKER.length());
        if (chatId.isBlank()) {
            return null;
        }
        String botId = conversationId.substring(TELEGRAM_CONVERSATION_PREFIX.length(), markerIndex).trim();
        return botId.isBlank() ? null : botId;
    }

    private static String metadataString(HarnessEnvelope envelope, String key) {
        if (envelope == null || envelope.metadata() == null) return null;
        Object value = envelope.metadata().get(key);
        if (value == null) return null;
        String text = value.toString().trim();
        return text.isBlank() ? null : text;
    }

    private static String textOf(JsonNode content) {
        if (content == null || content.isNull()) {
            return null;
        }
        if (content.isTextual()) return content.asText();
        JsonNode text = content.get(HarnessEnvelope.CONTENT_TEXT);
        return text == null || text.isNull() ? null : text.asText();
    }

    private static RoutingDecision forwardText(String chatId, String text, HarnessEnvelope envelope) {
        boolean markdown = envelope.contentType() != null && "text/markdown".equalsIgnoreCase(envelope.contentType());
        String rendered = markdown ? MarkdownV2Renderer.render(text) : text;
        return RoutingDecision.forward(new TelegramPayloads.TelegramOutboundMessage(
                chatId, rendered, markdown ? "MarkdownV2" : "", false, resolveBotId(envelope)));
    }

    private static String nonBlankString(JsonNode value) {
        if (value == null) return null;
        String text = value.asText().trim();
        return text.isBlank() ? null : text;
    }

    private static long decodedSize(String base64) {
        if (base64 == null) return -1;
        try { return java.util.Base64.getDecoder().decode(base64).length; }
        catch (IllegalArgumentException ignored) { return -1; }
    }
}
