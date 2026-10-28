package io.github.flinktelegrambridge.telegram;

import io.github.flinktelegrambridge.protocol.TelegramPayloads;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.util.Base64;
import org.telegram.telegrambots.meta.api.methods.GetFile;
import org.telegram.telegrambots.meta.api.methods.send.SendMessage;
import org.telegram.telegrambots.meta.generics.TelegramClient;
import org.telegram.telegrambots.meta.api.objects.File;

/** Downloads a Telegram file with a bounded in-memory buffer. The client is runtime-only state. */
final class TelegramMediaDownloader {
    interface MediaClient {
        File getFile(String fileId) throws Exception;
        InputStream download(File file) throws Exception;
        void sendNotice(String chatId, String text) throws Exception;
    }
    private final transient MediaClient client;
    private final long maxBytes;
    TelegramMediaDownloader(TelegramClient client, long maxBytes) { this(new MediaClient() {
        public File getFile(String fileId) throws Exception { return client.execute(new GetFile(fileId)); }
        public InputStream download(File file) throws Exception { return client.downloadFileAsStream(file); }
        public void sendNotice(String chatId, String text) throws Exception { client.execute(SendMessage.builder().chatId(chatId).text(text).build()); }
    }, maxBytes); }
    TelegramMediaDownloader(MediaClient client, long maxBytes) { this.client = client; this.maxBytes = maxBytes; }
    TelegramPayloads.TelegramInboundImage download(String fileId, String mediaType, String name, Integer width, Integer height) throws Exception {
        Exception last = null;
        for (int attempt = 0; attempt < 2; attempt++) try {
            var file = client.getFile(fileId);
            if (file.getFileSize() != null && file.getFileSize() > maxBytes) throw new IOException("image exceeds " + maxBytes + " byte limit");
            try (InputStream input = client.download(file); ByteArrayOutputStream output = new ByteArrayOutputStream()) {
                byte[] buffer = new byte[8192]; int read;
                while ((read = input.read(buffer)) >= 0) { if (output.size() + read > maxBytes) throw new IOException("image exceeds " + maxBytes + " byte limit"); output.write(buffer, 0, read); }
                return new TelegramPayloads.TelegramInboundImage(mediaType, name, width, height, Base64.getEncoder().encodeToString(output.toByteArray()));
            }
        } catch (IOException exception) { last = exception; }
        if (last != null) throw last;
        throw new IOException("image download failed");
    }
    void sendNotice(String chatId, String detail) throws Exception {
        client.sendNotice(chatId, "⚠️ image could not be retrieved: " + detail);
    }
}
