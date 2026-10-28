package io.github.flinktelegrambridge.telegram;

import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.flinktelegrambridge.config.AppConfig;
import io.github.flinktelegrambridge.protocol.TelegramPayloads;
import io.github.flinktelegrambridge.redis.HarnessRedisStreamClient;
import io.github.flinktelegrambridge.redis.LettuceHarnessRedisStreamClient;
import io.github.flinktelegrambridge.registry.LettuceQuestionCallbackRegistry;
import io.github.flinktelegrambridge.registry.QuestionCallbackRegistry;
import java.io.Serializable;
import java.io.IOException;
import java.util.*;
import java.util.concurrent.ThreadLocalRandom;
import org.apache.flink.streaming.api.functions.sink.legacy.RichSinkFunction;
import org.slf4j.*;
import org.telegram.telegrambots.client.okhttp.OkHttpTelegramClient;
import org.telegram.telegrambots.meta.api.methods.send.SendMessage;
import org.telegram.telegrambots.meta.api.methods.send.SendPhoto;
import org.telegram.telegrambots.meta.api.objects.InputFile;
import org.telegram.telegrambots.meta.api.objects.message.Message;
import org.telegram.telegrambots.meta.api.objects.replykeyboard.*;
import org.telegram.telegrambots.meta.api.objects.replykeyboard.buttons.*;
import org.telegram.telegrambots.meta.exceptions.TelegramApiRequestException;

/** Sends outbound messages. Delivery failures are dead-lettered and never fail the Flink task. */
public final class TelegramMessageSinkFunction extends RichSinkFunction<String> {
    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final Logger LOG = LoggerFactory.getLogger(TelegramMessageSinkFunction.class);
    private final List<AppConfig.TelegramBotConfig> bots;
    private final Map<String, AppConfig.TelegramBotConfig> botsById = new LinkedHashMap<>();
    private final DeliverySettings settings;
    private final String redisUri;
    private final String redisUsername;
    private final String redisPassword;
    private transient TelegramSender sender;
    private transient DeadLetterWriter dlq;
    private transient Sleeper sleeper;
    private transient QuestionCallbackRegistry callbackRegistry;

    public TelegramMessageSinkFunction() { this(configuredBots(AppConfig.load()), AppConfig.load()); }
    public TelegramMessageSinkFunction(String token) { this(token, ""); }
    public TelegramMessageSinkFunction(String token, String chat) { this(List.of(new AppConfig.TelegramBotConfig("personal", required(token, "Telegram bot token must not be blank."), normalized(chat))), AppConfig.load()); }
    public TelegramMessageSinkFunction(List<AppConfig.TelegramBotConfig> bots) { this(bots, AppConfig.load()); }
    private TelegramMessageSinkFunction(List<AppConfig.TelegramBotConfig> bots, AppConfig config) {
        List<AppConfig.TelegramBotConfig> normalizedBots = normalizeBots(bots);
        this.bots = List.copyOf(normalizedBots); for (var bot : normalizedBots) botsById.put(bot.id(), bot);
        this.settings = DeliverySettings.from(config);
        this.redisUri = config.redisUri(); this.redisUsername = config.redisUsername(); this.redisPassword = config.redisPassword();
    }
    TelegramMessageSinkFunction(List<AppConfig.TelegramBotConfig> bots, DeliverySettings settings, TelegramSender sender, DeadLetterWriter dlq, Sleeper sleeper) {
        List<AppConfig.TelegramBotConfig> normalizedBots = normalizeBots(bots);
        this.bots = List.copyOf(normalizedBots); for (var bot : normalizedBots) botsById.put(bot.id(), bot);
        this.settings=settings; this.redisUri = null; this.redisUsername = null; this.redisPassword = null;
        this.sender=sender; this.dlq=dlq; this.sleeper=sleeper;
    }

    @Override public void open(org.apache.flink.api.common.functions.OpenContext openContext) throws Exception {
        if (sender == null) sender = new ClientSender();
        if (dlq == null) dlq = new RedisDlq(redisUri, redisUsername, redisPassword);
        if (sleeper == null) sleeper = Thread::sleep;
        super.open(openContext);
    }

    @Override public void invoke(String value, Context context) {
        try {
            var node = MAPPER.readTree(required(value, "Telegram sink payload must not be blank."));
            if (node.has("bytesBase64")) {
                var payload = MAPPER.treeToValue(node, TelegramPayloads.TelegramOutboundPhoto.class);
                var bot = selectBot(payload.botId(), payload.chatId()); String chat = chatId(payload.chatId(), bot.defaultChatId());
                Message sent = deliver(bot, chat, photoOf(payload, chat), value);
                if (sent == null) return;
            } else {
                var payload = MAPPER.treeToValue(node, TelegramPayloads.TelegramOutboundMessage.class);
                var bot = selectBot(payload.botId(), payload.chatId()); String chat = chatId(payload.chatId(), bot.defaultChatId());
                for (var request : sendMessagesOf(payload, chat)) {
                    Message sent = deliver(bot, chat, request, value);
                if (sent == null) return;
                if (payload.freeTextBinding() != null) registry().registerFreeTextPrompt(payload.freeTextBinding(), sent.getMessageId());
                }
            }
        } catch (Exception e) { LOG.error("Telegram outbound message could not be prepared: {}", e.getMessage(), e); deadLetter(value, e, 0); }
    }
    @Override public void close() throws Exception { if(callbackRegistry != null) callbackRegistry.close(); if (dlq != null) dlq.close(); super.close(); }

    private Message deliver(AppConfig.TelegramBotConfig bot, String chat, SendMessage request, String original) {
        for (int attempt=1; attempt<=settings.maxAttempts(); attempt++) try {
            LOG.info("Sending Telegram message via bot {} to chat {} with textLength={} attempt={}", bot.id(), chat, request.getText().length(), attempt);
            return sender.send(bot, request);
        } catch (Exception e) {
            if (markdownV2ParseFailure(request, e)) {
                String markdownError = String.valueOf(e.getMessage());
                // Production saw a long pipe table rejected as an unclosed italic entity. Plain text is
                // preferable to silently losing this one chunk in the dead-letter stream.
                request.setParseMode(null);
                try {
                    Message fallback = sender.send(bot, request);
                    LOG.warn("Telegram rejected MarkdownV2 markup; delivered this chunk as plain text instead: {}", markdownError);
                    return fallback;
                } catch (Exception plainTextFailure) {
                    e = plainTextFailure;
                }
            }
            if (!transientFailure(e) || attempt == settings.maxAttempts()) {
                LOG.error("Telegram send via bot {} to chat {} failed after {} attempt(s): {}", bot.id(), chat, attempt, e.getMessage(), e);
                deadLetter(original, e, attempt); return null;
            }
            long delay = delay(e, attempt);
            LOG.warn("Transient Telegram send via bot {} failed; retrying in {} ms: {}", bot.id(), delay, e.getMessage());
            try { sleeper.sleep(delay); } catch (InterruptedException interrupted) { Thread.currentThread().interrupt(); deadLetter(original, interrupted, attempt); return null; }
        }
        return null;
    }
    private Message deliver(AppConfig.TelegramBotConfig bot, String chat, SendPhoto request, String original) {
        for (int attempt=1; attempt<=settings.maxAttempts(); attempt++) try {
            LOG.info("Sending Telegram photo via bot {} to chat {} attempt={}", bot.id(), chat, attempt);
            return sender.send(bot, request);
        } catch (Exception e) {
            if (!transientFailure(e) || attempt == settings.maxAttempts()) {
                LOG.error("Telegram photo via bot {} to chat {} failed after {} attempt(s): {}", bot.id(), chat, attempt, e.getMessage(), e);
                deadLetter(original, e, attempt); return null;
            }
            long delay = delay(e, attempt);
            LOG.warn("Transient Telegram photo via bot {} failed; retrying in {} ms: {}", bot.id(), delay, e.getMessage());
            try { sleeper.sleep(delay); } catch (InterruptedException interrupted) { Thread.currentThread().interrupt(); deadLetter(original, interrupted, attempt); return null; }
        }
        return null;
    }
    private static boolean markdownV2ParseFailure(SendMessage request, Exception failure) {
        if (!"MarkdownV2".equalsIgnoreCase(request.getParseMode())) return false;
        for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
            String message = cause.getMessage();
            if (message != null && message.matches("(?is).*can't\\s+parse\\s+entities.*")) return true;
        }
        return false;
    }
    private long delay(Exception e, int attempt) {
        if (e instanceof TelegramApiRequestException r && r.getParameters()!=null && r.getParameters().getRetryAfter()!=null) return r.getParameters().getRetryAfter()*1000L;
        long base=settings.initialBackoffMillis()*(1L << Math.min(attempt-1,20));
        return (long)(base*ThreadLocalRandom.current().nextDouble(.8,1.2));
    }
    private static boolean transientFailure(Exception e) {
        for(Throwable t=e;t!=null;t=t.getCause()) if(t instanceof IOException) return true;
        if(e instanceof TelegramApiRequestException r) return r.getErrorCode()!=null && (r.getErrorCode()==429 || r.getErrorCode()>=500);
        String m=String.valueOf(e.getMessage()).toLowerCase();
        return m.contains("unable to execute sendmessage method") || m.contains("connection reset") || m.contains("timeout") || m.matches(".*\\b5\\d{2}\\b.*") || m.contains("429");
    }
    private void deadLetter(String original, Exception failure, int attempts) {
        if(!settings.deadLetterEnabled()) return;
        try { dlq.write(settings.deadLetterStream(), MAPPER.writeValueAsString(Map.of("original_payload", original==null?"":original, "failure", Map.of("exception_class", failure.getClass().getName(), "message", String.valueOf(failure.getMessage()), "attempt_count", attempts)))); }
        catch(Exception e) { LOG.error("CRITICAL: failed to write Telegram dead-letter entry to {}: {}", settings.deadLetterStream(), e.getMessage(), e); }
    }

    static List<SendMessage> sendMessagesOf(TelegramPayloads.TelegramOutboundMessage p, String chat) {
        List<String> chunks=TelegramMessageChunker.split(required(p.text(), "Telegram outbound text must not be blank."));
        List<SendMessage> result=new ArrayList<>();
        for(String chunk:chunks) {
            SendMessage message=SendMessage.builder().chatId(chat).text(chunk).build();
            if(p.parseMode()!=null&&!p.parseMode().isBlank() && (!"MarkdownV2".equalsIgnoreCase(p.parseMode().trim()) || TelegramMessageChunker.isIndividuallyValidMarkdownV2(chunk))) message.setParseMode(p.parseMode().trim());
            if(Boolean.TRUE.equals(p.disableNotification())) message.setDisableNotification(true);
            if(chunks.size()==1&&!p.inlineKeyboard().isEmpty()) message.setReplyMarkup(keyboard(p.inlineKeyboard()));
            else if(chunks.size()==1&&Boolean.TRUE.equals(p.forceReply())) message.setReplyMarkup(freeTextReplyKeyboard());
            try { message.validate(); } catch (Exception validation) { throw new IllegalArgumentException("Invalid Telegram outbound message part", validation); }
            result.add(message);
        } return result;
    }
    static SendMessage sendMessageOf(TelegramPayloads.TelegramOutboundMessage p,String chat){return sendMessagesOf(p,chat).get(0);}
    static SendPhoto photoOf(TelegramPayloads.TelegramOutboundPhoto p, String chat) throws Exception {
        byte[] bytes = Base64.getDecoder().decode(required(p.bytesBase64(), "Telegram photo bytes must not be blank."));
        if (bytes.length > DeliverySettings.DEFAULT_IMAGE_MAX_BYTES) throw new IllegalArgumentException("Telegram photo exceeds configured size limit");
        SendPhoto photo = new SendPhoto(chat, new InputFile(new java.io.ByteArrayInputStream(bytes), required(p.filename(), "Telegram photo filename must not be blank."))); photo.validate(); return photo;
    }
    static ForceReplyKeyboard freeTextReplyKeyboard(){return ForceReplyKeyboard.builder().forceReply(true).inputFieldPlaceholder("Type your answer…").build();}
    private static InlineKeyboardMarkup keyboard(List<List<TelegramPayloads.TelegramInlineKeyboardButton>> rows) { List<InlineKeyboardRow> out=new ArrayList<>(); for(var row:rows){InlineKeyboardRow r=new InlineKeyboardRow();for(var b:row)if(b!=null)r.add(InlineKeyboardButton.builder().text(required(b.text(),"Inline keyboard button text must not be blank.")).callbackData(required(b.callbackData(),"Inline keyboard callback data must not be blank.")).build());if(!r.isEmpty())out.add(r);}if(out.isEmpty())throw new IllegalArgumentException("Inline keyboard must contain at least one button.");return new InlineKeyboardMarkup(out); }
    private QuestionCallbackRegistry registry(){if(callbackRegistry==null)callbackRegistry=new LettuceQuestionCallbackRegistry(AppConfig.load());return callbackRegistry;}
    private AppConfig.TelegramBotConfig selectBot(String botId, String requestedChat){
        String id=normalized(botId);
        if(!id.isBlank()) { AppConfig.TelegramBotConfig requested=botsById.get(id); if(requested!=null)return requested; LOG.warn("Requested outbound botId {} is not configured; falling back to personal bot {}",id,bots.get(0).id()); return bots.get(0); }
        try { String chat=chatId(requestedChat,bots.get(0).defaultChatId()); AppConfig.TelegramBotConfig matching=null; for(var bot:bots) if(bot.defaultChatId().equals(chat)) { if(matching!=null)return bots.get(0); matching=bot; } return matching==null?bots.get(0):matching; }
        catch(IllegalArgumentException ignored) { return bots.get(0); }
    }
    private static String chatId(String actual,String fallback){if(actual!=null&&!actual.isBlank())return actual.trim();if(fallback!=null&&!fallback.isBlank())return fallback.trim();throw new IllegalArgumentException("Telegram outbound chatId must be provided in the payload or via telegram.outbound.default-chat-id.");}
    private static List<AppConfig.TelegramBotConfig> configuredBots(AppConfig c){return c.telegramBots().isEmpty()?List.of(new AppConfig.TelegramBotConfig("personal",c.telegramBotToken(),c.telegramOutboundDefaultChatId())):c.telegramBots();}
    private static String normalized(String value){return value==null?"":value.trim();} private static String required(String value,String message){if(value==null||value.isBlank())throw new IllegalArgumentException(message);return value;}
    private static List<AppConfig.TelegramBotConfig> normalizeBots(List<AppConfig.TelegramBotConfig> values) {
        if (values == null || values.isEmpty()) throw new IllegalArgumentException("Telegram bot list must not be empty.");
        List<AppConfig.TelegramBotConfig> result = new ArrayList<>(); Set<String> ids = new HashSet<>();
        for (int index = 0; index < values.size(); index++) { AppConfig.TelegramBotConfig bot = values.get(index); if (bot == null) continue;
            String id = normalized(bot.id()); if (id.isBlank()) id = "bot-" + (index + 1);
            if (!ids.add(id)) throw new IllegalArgumentException("Duplicate Telegram bot id: " + id);
            result.add(new AppConfig.TelegramBotConfig(id, required(bot.token(), "Telegram bot token must not be blank."), normalized(bot.defaultChatId())));
        }
        if (result.isEmpty()) throw new IllegalArgumentException("Telegram bot list must not be empty."); return result;
    }

    record DeliverySettings(int maxAttempts,long initialBackoffMillis,boolean deadLetterEnabled,String deadLetterStream, long imageMaxBytes) implements Serializable {
        private static final long serialVersionUID = 1L;
        static final long DEFAULT_IMAGE_MAX_BYTES = 10_485_760L;
        DeliverySettings(int maxAttempts,long initialBackoffMillis,boolean deadLetterEnabled,String deadLetterStream) { this(maxAttempts, initialBackoffMillis, deadLetterEnabled, deadLetterStream, DEFAULT_IMAGE_MAX_BYTES); }
        static DeliverySettings from(AppConfig c){return new DeliverySettings(c.telegramOutboundMaxAttempts(),c.telegramOutboundRetryInitialBackoffMillis(),c.telegramOutboundDeadLetterEnabled(),c.telegramOutboundDeadLetterStream(), c.telegramOutboundImageMaxBytes());}
    }
    interface TelegramSender{Message send(AppConfig.TelegramBotConfig bot,SendMessage request)throws Exception; default Message send(AppConfig.TelegramBotConfig bot, SendPhoto request) throws Exception { throw new UnsupportedOperationException("Photo sending is not configured"); }} interface Sleeper{void sleep(long millis)throws InterruptedException;} interface DeadLetterWriter extends AutoCloseable{void write(String stream,String json);default void close(){}}
    private static final class ClientSender implements TelegramSender { private final Map<String,OkHttpTelegramClient> clients=new LinkedHashMap<>(); public Message send(AppConfig.TelegramBotConfig bot,SendMessage request)throws Exception{return clients.computeIfAbsent(bot.id(),id->new OkHttpTelegramClient(bot.token())).execute(request);} public Message send(AppConfig.TelegramBotConfig bot, SendPhoto request)throws Exception{return clients.computeIfAbsent(bot.id(),id->new OkHttpTelegramClient(bot.token())).execute(request);}}
    private static final class RedisDlq implements DeadLetterWriter {private final String redisUri;private final String redisUsername;private final String redisPassword;private HarnessRedisStreamClient client;RedisDlq(String redisUri,String redisUsername,String redisPassword){this.redisUri=redisUri;this.redisUsername=redisUsername;this.redisPassword=redisPassword;}public void write(String stream,String json){if(client==null)client=new LettuceHarnessRedisStreamClient(redisUri,redisUsername,redisPassword);client.xadd(stream,json);}public void close(){if(client!=null)client.close();}}
}
