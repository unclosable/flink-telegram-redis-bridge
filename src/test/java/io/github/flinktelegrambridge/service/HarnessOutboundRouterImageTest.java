package io.github.flinktelegrambridge.service;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.flinktelegrambridge.protocol.HarnessEnvelope;
import io.github.flinktelegrambridge.protocol.HarnessParseResult;
import io.github.flinktelegrambridge.protocol.TelegramPayloads;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import static org.junit.jupiter.api.Assertions.*;

class HarnessOutboundRouterImageTest {
    private static final ObjectMapper JSON = new ObjectMapper();

    @Test void photosThenTextInInputOrder() {
        var content = JSON.createObjectNode().put("text", "after photos");
        var images = content.putArray("images");
        images.addObject().put("media_type", "image/png").put("name", "one.png").put("data", "YQ==");
        images.addObject().put("media_type", "image/jpeg").put("name", "two.jpg").put("data", "Yg==");
        var decision = new HarnessOutboundRouter().route(HarnessParseResult.valid(envelope(content)));
        assertTrue(decision.shouldForward());
        assertEquals(3, decision.outboundMessages().size());
        assertEquals("one.png", ((TelegramPayloads.TelegramOutboundPhoto) decision.outboundMessages().get(0)).filename());
        assertEquals("two.jpg", ((TelegramPayloads.TelegramOutboundPhoto) decision.outboundMessages().get(1)).filename());
        assertEquals("after photos", ((TelegramPayloads.TelegramOutboundMessage) decision.outboundMessages().get(2)).text());
    }

    @Test void skipsOversizeOrNonCanonicalImageAndStillRoutesText() {
        var content = JSON.createObjectNode().put("text", "still here");
        var images = content.putArray("images");
        images.addObject().put("media_type", "image/png").put("name", "huge.png").put("data", "a".repeat(100));
        images.addObject().put("media_type", "image/png").put("name", "unpadded.png").put("data", "YQ");
        var decision = new HarnessOutboundRouter(java.util.Set.of(), false, 1).route(HarnessParseResult.valid(envelope(content)));
        assertTrue(decision.shouldForward());
        assertEquals(1, decision.outboundMessages().size());
        assertEquals("still here", ((TelegramPayloads.TelegramOutboundMessage) decision.outboundMessages().getFirst()).text());
    }

    private static HarnessEnvelope envelope(com.fasterxml.jackson.databind.JsonNode content) {
        return new HarnessEnvelope(1, "telegram:bot:chat:1", null, null, null, "assistant_message", null, content, Map.of("chatId", "1"));
    }
}
