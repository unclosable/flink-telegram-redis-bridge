# Flink Telegram Redis Bridge

A small Apache Flink application that bridges Telegram updates and Redis Streams. It is designed to sit between Telegram users and any service that understands the JSON contract in [PROTOCOL.md](PROTOCOL.md).

## DeepSeek Harness ecosystem

```
Telegram <-> flink-telegram-redis-bridge <-> Redis Streams <-> harness-redis-connector <-> DeepSeek Harness session/agent
```

This project is the transport-only Telegram <-> Redis Streams half of a DeepSeek Harness integration. [harness-redis-connector](https://github.com/unclosable/harness-redis-connector) is the DSH-side plugin: it adapts Redis Streams to DeepSeek Harness sessions and agents. The two projects share the documented wire contract in [PROTOCOL.md](PROTOCOL.md); either half can be used with any counterpart that implements that contract.

```
Telegram <-> inbound Flink job <-> harness:inbound (Redis Stream) <-> consumer
Telegram <-> outbound Flink job <-> harness:outbound (Redis Stream) <-> producer
```

The inbound job normalizes messages, replies, and callback queries. The outbound job consumes responses and sends Telegram messages. Redis consumer groups provide acknowledgement and stale-message recovery.

## Image messages

Telegram photos and supported image documents are downloaded with the receiving bot and emitted as canonical-base64 `content.images` with the caption in `content.text`. A failed/unsupported image notifies the same chat and is not appended to Redis. Assistant-envelope images are sent as captionless photos before the existing text path; relative to deployed build `69ba4e44`, text MarkdownV2 rendering, chunking, retries, plain-text fallback, and DLQ handling are unchanged and pinned by regression tests.

Defaults: `telegram.inbound.image.max-bytes=10485760`, `telegram.inbound.image.max-count=10`, and `telegram.outbound.image.max-bytes=10485760` (environment variables `TELEGRAM_INBOUND_IMAGE_MAX_BYTES`, `TELEGRAM_INBOUND_IMAGE_MAX_COUNT`, and `TELEGRAM_OUTBOUND_IMAGE_MAX_BYTES`).

## System commands

In a private chat, an exact bare `/renew` is a system-control command: the bridge emits the protocol intent `system_command` with `command: "renew_session"`, rather than forwarding the text as an ordinary message. The connector performs the session renewal and returns a `system_command_result`; its success or failure message is delivered to the originating Telegram chat. `/renew `, `/renew anything`, and `/Renew` are ordinary conversation messages. See [PROTOCOL.md](PROTOCOL.md) for the shared contract and ownership boundary.

## Quick start

Build the shaded artifact with Java 21:

```sh
mvn package
```

Submit `io.github.flinktelegrambridge.pipeline.TelegramToHarnessRedisPipeline` and `io.github.flinktelegrambridge.pipeline.HarnessRedisToTelegramPipeline` to a Flink 2.2 cluster. Set the required environment variables in each job's deployment.

| Variable | Required | Meaning |
| --- | --- | --- |
| `REDIS_URI` | yes | Redis endpoint, for example `redis://localhost:6379` |
| `REDIS_USERNAME` | no | Redis ACL user |
| `REDIS_PASSWORD` | no | Redis ACL credential |
| `HARNESS_REDIS_INBOUND_STREAM` | no | Inbound stream; default `harness:inbound` |
| `HARNESS_REDIS_OUTBOUND_STREAM` | no | Outbound stream; default `harness:outbound` |
| `HARNESS_REDIS_CONSUMER_GROUP` | no | Outbound consumer group; default `flink-harness-inbound` |
| `TELEGRAM_BOT_1_ID` | no | First bot identifier; defaults to `bot-1` |
| `TELEGRAM_BOT_1_TOKEN` | yes | First Telegram bot credential |
| `TELEGRAM_BOT_1_DEFAULT_CHAT_ID` | no | Fallback destination for this bot |
| `TELEGRAM_INBOUND_PRIVATE_ONLY` | no | Accept only private inbound chats; default `true` |
| `TELEGRAM_INBOUND_ALLOWED_USER_IDS` | no | Comma-separated Telegram user IDs allowed to create inbound envelopes. Blank entries are ignored; the default empty value allows all users for backward compatibility. |
| `TELEGRAM_GROUP_MESSAGE_ENABLED` | no | Enable outbound `group_message` delivery; default `false` |
| `TELEGRAM_OUTBOUND_MAX_ATTEMPTS` | no | Bounded attempts for transient Telegram failures; default `3` |
| `TELEGRAM_OUTBOUND_RETRY_INITIAL_BACKOFF_MILLIS` | no | Initial retry backoff (then exponential jitter); default `500` |
| `TELEGRAM_OUTBOUND_DEAD_LETTER_ENABLED` | no | Write failed outbound payloads to a DLQ; default `true` |
| `TELEGRAM_OUTBOUND_DEAD_LETTER_STREAM` | no | Redis Stream for failed outbound payloads; default `harness:outbound:dead-letter` |
| `REDIS_QUEUE_CONSUMER_IDLE_WAIT_MILLIS` | no | Redis read block time; default `1000` |
| `TELEGRAM_CALLBACK_REGISTRY_TTL_SECONDS` | no | Callback binding lifetime; default `86400` |

Use `TELEGRAM_BOT_2_*` through `TELEGRAM_BOT_16_*` for additional bots. A bot exists only when its numbered credential variable is non-empty. The legacy `TELEGRAM_BOT_TOKEN` and `TELEGRAM_OUTBOUND_DEFAULT_CHAT_ID` variables remain supported for a single bot.

## Outbound delivery failures

Outbound text longer than Telegram's 4096-character limit is split at newline or space boundaries where possible, without splitting an escaped MarkdownV2 character or an emoji surrogate pair. Transient Telegram failures (including 429/5xx, I/O failures, and the client transport failure class) are retried with bounded exponential backoff. Permanent failures, or exhausted retries, are written to the configurable dead-letter stream with the original payload and a machine-readable failure reason. A retry after an ambiguous timeout can produce a duplicate Telegram message; the bridge deliberately prefers that rare duplicate to a guaranteed silent loss. Set the retry/DLQ options above to tune or disable this behavior.

## Multi-bot routing

Inbound conversation IDs include the bot ID (`telegram:<bot>:chat:<chat>`), so different bots never share a conversation. Outbound payload metadata may select a bot; otherwise the bridge uses the bot encoded in the conversation ID, then the first configured bot. Each bot may have its own fallback chat ID.

## Interactive questions

An outbound `question_request` renders either an inline keyboard or a free-text prompt. Single-select answers are emitted immediately. Multi-select answers toggle options and emit only after **Confirm**. Free-text requests use Telegram's `ForceReply`. Callback data is a compact `hq:<uuid>` key; the question context is held in Redis for 24 hours. Completed prompts are edited, and stale, malformed, or duplicate interactions are acknowledged without becoming ordinary messages.

## Build and test

```sh
mvn test
mvn -q -DskipTests package
```

The package goal produces `target/flink-telegram-redis-bridge-*-all.jar` with Netty relocated.

## License

Apache-2.0. See [LICENSE](LICENSE).
