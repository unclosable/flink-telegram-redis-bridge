package io.github.flinktelegrambridge.telegram;

import static org.junit.jupiter.api.Assertions.*;
import io.github.flinktelegrambridge.config.AppConfig;
import io.github.flinktelegrambridge.protocol.TelegramPayloads;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import org.junit.jupiter.api.Test;
import org.telegram.telegrambots.meta.api.methods.send.SendMessage;
import org.telegram.telegrambots.meta.api.methods.send.SendPhoto;
import org.telegram.telegrambots.meta.api.objects.message.Message;

class TelegramPhotoSinkTest {
    @Test void photoPayloadUsesSendPhoto() {
        AtomicInteger photos = new AtomicInteger();
        TelegramMessageSinkFunction.TelegramSender sender = new TelegramMessageSinkFunction.TelegramSender() {
            public Message send(AppConfig.TelegramBotConfig bot, SendMessage request) { fail("text path should not be used"); return null; }
            public Message send(AppConfig.TelegramBotConfig bot, SendPhoto request) { photos.incrementAndGet(); return new Message(); }
        };
        TelegramMessageSinkFunction sink = new TelegramMessageSinkFunction(List.of(new AppConfig.TelegramBotConfig("bot", "token", "1")), new TelegramMessageSinkFunction.DeliverySettings(1, 0, true, "dlq"), sender, (stream, json) -> fail("no DLQ"), millis -> {});
        assertDoesNotThrow(() -> sink.invoke("{\"chatId\":\"1\",\"botId\":\"bot\",\"filename\":\"a.png\",\"mediaType\":\"image/png\",\"bytesBase64\":\"YQ==\"}", null));
        assertEquals(1, photos.get());
    }
    @Test void photoThenTextAreBothDelivered() {
        List<String> delivered = new java.util.ArrayList<>();
        TelegramMessageSinkFunction.TelegramSender sender = new TelegramMessageSinkFunction.TelegramSender() {
            public Message send(AppConfig.TelegramBotConfig bot, SendMessage request) { delivered.add("text:" + request.getText()); return new Message(); }
            public Message send(AppConfig.TelegramBotConfig bot, SendPhoto request) { delivered.add("photo"); return new Message(); }
        };
        TelegramMessageSinkFunction sink = sink(sender, (stream, json) -> fail("no DLQ"));
        sink.invoke("{\"chatId\":\"1\",\"botId\":\"bot\",\"filename\":\"a.png\",\"mediaType\":\"image/png\",\"bytesBase64\":\"YQ==\"}", null);
        sink.invoke("{\"chatId\":\"1\",\"botId\":\"bot\",\"text\":\"after\"}", null);
        assertEquals(List.of("photo", "text:after"), delivered);
    }
    @Test void permanentPhotoFailureWritesPhotoPayloadToDlqAndTextStillDelivers() {
        List<String> dead = new java.util.ArrayList<>(); List<String> delivered = new java.util.ArrayList<>();
        TelegramMessageSinkFunction.TelegramSender sender = new TelegramMessageSinkFunction.TelegramSender() {
            public Message send(AppConfig.TelegramBotConfig bot, SendMessage request) { delivered.add(request.getText()); return new Message(); }
            public Message send(AppConfig.TelegramBotConfig bot, SendPhoto request) { throw new IllegalStateException("[400] photo rejected"); }
        };
        TelegramMessageSinkFunction sink = sink(sender, (stream, json) -> dead.add(json));
        String photo = "{\"chatId\":\"1\",\"botId\":\"bot\",\"filename\":\"a.png\",\"mediaType\":\"image/png\",\"bytesBase64\":\"YQ==\"}";
        sink.invoke(photo, null); sink.invoke("{\"chatId\":\"1\",\"botId\":\"bot\",\"text\":\"after\"}", null);
        assertEquals(List.of("after"), delivered); assertEquals(1, dead.size()); assertTrue(dead.getFirst().contains("bytesBase64"));
    }
    private static TelegramMessageSinkFunction sink(TelegramMessageSinkFunction.TelegramSender sender, TelegramMessageSinkFunction.DeadLetterWriter dlq) {
        return new TelegramMessageSinkFunction(List.of(new AppConfig.TelegramBotConfig("bot", "token", "1")), new TelegramMessageSinkFunction.DeliverySettings(1, 0, true, "dlq"), sender, dlq, millis -> {});
    }
}
