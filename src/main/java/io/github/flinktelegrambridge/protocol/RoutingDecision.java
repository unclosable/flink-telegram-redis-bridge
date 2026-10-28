package io.github.flinktelegrambridge.protocol;

import java.util.List;

/**
 * Result of routing a parsed outbound envelope: either forward a concrete
 * Telegram outbound message or drop the entry (with a logged reason).
 */
public final class RoutingDecision {

    private final boolean forward;
    private final List<Object> outboundMessages;
    private final List<QuestionCallbackBinding> callbackBindings;
    private final String reason;

    private RoutingDecision(
            boolean forward,
            List<Object> outboundMessages,
            List<QuestionCallbackBinding> callbackBindings,
            String reason) {
        this.forward = forward;
        this.outboundMessages = outboundMessages;
        this.callbackBindings = callbackBindings;
        this.reason = reason;
    }

    public static RoutingDecision forward(TelegramPayloads.TelegramOutboundMessage message) {
        return forward(List.of(message), List.of());
    }

    public static RoutingDecision forwardPayloads(List<?> messages) {
        return new RoutingDecision(true, List.copyOf(messages), List.of(), null);
    }

    public static RoutingDecision forward(
            List<? extends TelegramPayloads.TelegramOutboundMessage> messages,
            List<QuestionCallbackBinding> callbackBindings) {
        return new RoutingDecision(true, List.copyOf(messages), List.copyOf(callbackBindings), null);
    }

    public static RoutingDecision drop(String reason) {
        return new RoutingDecision(false, List.of(), List.of(), reason);
    }

    public boolean shouldForward() {
        return forward;
    }

    public TelegramPayloads.TelegramOutboundMessage outboundMessage() {
        return outboundMessages.isEmpty() ? null : (TelegramPayloads.TelegramOutboundMessage) outboundMessages.get(0);
    }

    public List<Object> outboundMessages() {
        return outboundMessages;
    }

    public List<QuestionCallbackBinding> callbackBindings() {
        return callbackBindings;
    }

    public String reason() {
        return reason;
    }
}
