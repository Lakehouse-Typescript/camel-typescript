# Camel TypeScript features

[Project overview](README.md) · [Quick start](README.md#quick-start) · [CLI](README.md#command-line) · [Guide](GUIDE.md)

[Context and lifecycle](#context-and-lifecycle) · [Messages](#messages) · [Routing patterns](#routing-patterns) · [Components](#components) · [Error handling](#error-handling) · [Expressions and YAML](#expressions-and-yaml) · [Reference checks](#reference-checks)

This guide describes the implemented API and the settings that affect delivery. The [quick start](README.md#quick-start) includes a complete typed route.

## Context and lifecycle

- Define routes with `from(source)`. Set a unique `routeId`, `errorHandler`, `onException` and `onCompletion` before adding processors. The context assigns sequential IDs to unnamed routes.
- Call `validate()` to check route IDs, consumers, static destinations and endpoint settings. Call `start()` to register consumers, start polling and bind the HTTP listener. Startup releases resources automatically if initialization stops early.
- `routes` returns snapshots containing the route ID, source URI, step names and counts for received, in-flight, completed, failed, redelivered and handled exchanges.
- `awaitIdle()` waits for current work, including queue deliveries and wire taps. Timers, future polls and groups awaiting completion remain scheduled. `stop()` closes the sources, drains deliveries and releases resources. The context supports restart and async disposal.
- Use `new CamelContext({ properties: { source: 'orders' } })` with `direct:{{source}}` or `direct:{{source:default}}`. Endpoint properties are resolved before URI parsing.
- A context defaults to a maximum direct route depth of 100 and a producer cache of 1,000 entries. Configure `maxRouteDepth` and `producerCacheSize` to tune them. Zero cache entries selects per-send construction.

## Messages

An `Exchange<T>` carries `body`, case-insensitive `headers`, case-sensitive `properties`, `id`, `pattern`, `signal` and an optional `exception`. The `InOut` pattern requests a reply. `InOnly` signals one-way delivery. Supply an `AbortSignal` as the fourth argument of the producer methods for cancellation. Custom processors can observe `exchange.signal`.

Direct hops share the exchange and its completion callbacks. Branches copy the envelope and share object values. Treat shared objects as immutable, or clone the body in a processor before changing nested fields. Mock endpoints take snapshots of cloneable values.

| Operation                                         | Behavior                                                            |
| ------------------------------------------------- | ------------------------------------------------------------------- |
| `process`                                         | Run a synchronous or asynchronous exchange processor                |
| `transform`                                       | Compute the next body from `(body, exchange)` and infer its type    |
| `setBody`, `setHeader`, `setProperty`             | Assign constants or values computed from the exchange               |
| `removeHeader`, `removeHeaders`, `removeProperty` | Remove a name or apply a case-insensitive header glob such as `X-*` |
| `validate`, `throwException`, `stop`              | Check a predicate, raise an error, or end processing                |
| `marshal`, `unmarshal`                            | Use `'json'` or supply a typed `DataFormat`                         |
| `convertBodyTo`                                   | Convert to `string`, `buffer`, `number` or `boolean`                |
| `log`                                             | Format a message for the supplied `logger` or standard output       |

Use [`schemaRegistry`](GUIDE.md#upgrade-schema-registry-messages) from `camel-typescript/schema-registry` to route Confluent-framed Avro, JSON Schema and Protobuf messages. A custom `DataFormat` can implement `unmarshalExchange(exchange)` and `marshalExchange(exchange)` for metadata-aware decoding and encoding. Routes prefer these hooks when present.

Use [`messageFormat`](GUIDE.md#route-an-asyncapi-message) to transform a message payload while preserving its application headers, address and correlation fields.

## Routing patterns

| Step                         | Delivery behavior                                                                                                                                        |
| ---------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `to`, `toD`                  | Send to a static endpoint or compute a destination from an expression                                                                                    |
| `choice`                     | Run the first matching `when` branch, with an optional `otherwise`                                                                                       |
| `filter`                     | Run nested steps for matches. The single-argument form gates the rest of the route                                                                       |
| `loop`                       | Evaluate the count once, reuse the exchange and expose `CamelLoopIndex` and `CamelLoopSize`                                                              |
| `split`                      | Process each item in an independent exchange. The original body continues by default                                                                     |
| `multicast`, `recipientList` | Send independent copies to fixed or calculated destinations. The final destination supplies the default reply                                            |
| `routingSlip`                | Calculate a list once, chain replies and track `CamelSlipEndpoint`                                                                                       |
| `wireTap`                    | Schedule a one-way copy and optionally prepare it before delivery                                                                                        |
| `enrich`                     | Merge the original body and a resource reply                                                                                                             |
| `aggregate`                  | Group by key and run nested steps on completion by size or inactivity                                                                                    |
| `idempotentConsumer`         | Reserve a key atomically, skip duplicates by default and release on unhandled failure                                                                    |
| `loadBalance`                | Choose `roundRobin` or try each destination in order with `failover`                                                                                     |
| `circuitBreaker`             | Count consecutive failures, open after `failureThreshold` and allow one probe after `resetTimeout` milliseconds. An optional `fallback` supplies a reply |
| `delay`, `throttle`          | Wait for a duration or enforce a rolling message limit with `timePeriodMillis` and optional `rejectExecution`                                            |

### Split and aggregate

Set `concurrency` to cap workers or use `parallelProcessing: true` for ten workers. Set `stopOnException` to stop scheduling new work after a failure. An `aggregationStrategy` receives the previous result and the next exchange. `collectBodies` collects an array of replies.

Ordinary splits expose `CamelSplitIndex`, `CamelSplitSize` and `CamelSplitComplete`, with aggregation in source order. Async iterables stream automatically. Use `streaming: true` for a synchronous generator. Streaming keeps one item of lookahead, sets the total size on the final child and merges in completion order.

Use `lookahead: false` in a TypeScript or YAML split to stream live records immediately. This mode exposes `CamelSplitIndex` and leaves `CamelSplitComplete` and `CamelSplitSize` unset. When the route is cancelled, the splitter requests iterator cleanup and joins active workers. Pass the same signal to the upstream source so it can release its own pending I/O.

```ts
import { CamelContext } from 'camel-typescript';

async function* rows() {
  for (let i = 1; i <= 1000; i++) yield i;
}

const camel = new CamelContext();
let sum = 0;
camel.from<AsyncIterable<number>>('direct:rows').split(
  (ex) => ex.body,
  (part) =>
    part.process((ex) => {
      sum += ex.body;
    }),
  { concurrency: 4 },
);

await camel.start();
try {
  await camel.sendBody('direct:rows', rows());
  console.log(sum); // 500500
} finally {
  await camel.stop();
}
```

`aggregate` accepts `completionSize`, `completionTimeout` in milliseconds, or both. Each group starts a fresh inactivity timeout on arrival. The default aggregation collects bodies into an array. `maxGroups` defaults to 1,000. Set `forceCompletionOnStop` to flush pending groups during shutdown.

## Components

Use integer milliseconds or time suffixes such as `250ms`, `2s`, `1m` and `1h` for endpoint durations.

| URI                                     | Direction   | Settings and defaults                                                                                                                                            |
| --------------------------------------- | ----------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `direct:name`                           | Both        | One active consumer per name. Calls run inline. `failIfNoConsumers=false` makes the destination optional                                                   |
| `seda:name`                             | Both        | FIFO in memory, one worker and 1,000 waiting slots. Set `concurrentConsumers` and `size` on the consumer                                                         |
| `timer:name`                            | Source      | `delay=1000`, `period=1000`, `repeatCount=0` for continuous firing. `delay=-1` starts immediately. `includeMetadata` controls timer properties                   |
| `file:directory`                        | Both        | Poll regular files or produce files. See below                                                                                                                   |
| `platform-http:/orders/{id}`            | Source      | Path variables, request headers and query values become headers. `httpMethodRestrict=GET,POST` selects verbs                                                     |
| `http://host/path`, `https://host/path` | Destination | Node fetch with `httpMethod`, `responseTimeout`, `followRedirects` and `throwExceptionOnFailure`                                                                 |
| `bean:name`                             | Destination | Register with `bind(name, (body, exchange) => result)`. Returning `undefined` keeps the current body                                                             |
| `log:name`                              | Destination | `showBody=true` and `showHeaders=false` by default                                                                                                               |
| `mock:name`                             | Destination | Inspect `bodies` and `received`. Use `waitForCount`, `expectedBodiesReceived`, `expectedHeaderReceived`, `expectedMessageCount`, `assertIsSatisfied` and `reset` |

Use `registerComponent(scheme, component)` for custom transports. A component can implement `validate`, `produce` and `start`. A source receives a delivery function and returns a shutdown callback.

### Queues

`waitForTaskToComplete` accepts `Always`, `Never` and the default `IfReplyExpected`. The default reply timeout is 30 seconds. A timeout removes a waiting job. A job already running can complete independently. A full queue rejects sends with `QueueFullError` by default. Choose `blockWhenFull=true` with an optional `offerTimeout` or `discardWhenFull=true`. `queueSize(uri)` reports waiting messages.

Each queue belongs to a running context. Configure a consumer for each destination, or choose `discardIfNoConsumers=true` for optional sends. Use an external transport component for durable delivery across restarts.

### Files

File consumers poll in name order. `initialDelay` defaults to 1,000 ms and `delay` to 500 ms. Set `include`, `exclude`, `fileName` or `maxMessagesPerPoll` to select inputs. `readLock=changed` waits for matching file metadata across successive polls. Bodies are buffers by default. `charset=utf8` supplies strings.

Successful files move to `.camel` by default. Set `move` for a different child directory, `noop=true` to retain delivered versions, or `delete=true` to remove a file on success. `moveFailed` selects a directory for unhandled failures. Archive collisions get a unique suffix. A file replaced during processing remains eligible on the next poll.

Producers select `fileName`, then the `CamelFileName` header, then the exchange ID. Use a single file name such as `${file:name.noext}.json`. `fileExist` supports `Override`, `Append`, `Ignore` and `Fail`. Override publishes through a temporary file and rename. `appendChars` adds a suffix to the payload. `autoCreate` defaults to true.

### HTTP

The listener binds to `127.0.0.1` on an available port by default. Read `camel.httpUrl` after startup. Set `http.host` and `http.port` to choose the address. Request bodies are buffers or `null`. Return a body and optionally set `CamelHttpResponseCode` and output headers. The default request limit is 1 MiB. The producer returns a buffer, response headers and `CamelHttpResponseCode`. The default response limit is 16 MiB. Tune both limits with `http.maxRequestBytes` and `http.maxResponseBytes`.

Non-success HTTP status codes raise `HttpOperationFailedError` with `statusCode`, `responseBody` and `responseHeaders`. Use `throwExceptionOnFailure=false` to route on status. Build dynamic destinations from trusted configuration or an allowlist.

## Error handling

A route uses the first matching `onException` rule, its own `errorHandler`, or the context default. Set `maximumRedeliveries`, `redeliveryDelay`, `backOffMultiplier` and `maximumRedeliveryDelay` for retries. Each attempt restores the failed step's incoming body and headers. `onRedelivery` can prepare the next attempt. The error is available in `CamelExceptionCaught`.

Choose `handled` to finish the route or `continued` to proceed to the next step. `deadLetterChannel(uri, options)` forwards the failed message and handles the error. `useOriginalMessage` restores the unit of work's input. Unhandled errors reject requests. Background errors go to `onError(error, exchange)`.

The default `MemoryIdempotentRepository` retains up to 1,000 confirmed keys. Pending reservations remain protected until completion. Implement `add`, `confirm` and `remove` to provide your own store.

## Expressions and YAML

Use functions or the helpers `body`, `constant`, `header`, `exchangeProperty`, `tokenize`, `simple` and `simplePredicate`. A single Simple variable keeps its value type. Templates interpolate body paths, headers, properties, file metadata, route and exchange IDs. Predicates support comparison, `contains`, `startsWith`, `endsWith`, `regex`, `in`, `&&` and `||`.

The YAML loader accepts `route` and `from` roots, lists and multi-document streams. It supports URI parameters, nested steps, implicit expressions and explicit `expression` mappings. The following steps are available.

- `to`, `toD`, `wireTap`, `choice`, `filter`, `split`, `multicast`, `recipientList`, `loop` and `idempotentConsumer`
- `setBody`, `transform`, `setHeader`, `removeHeader`, `removeHeaders`, `setProperty` and `removeProperty`
- `marshal` and `unmarshal` for JSON, `convertBodyTo`, `validate`, `delay`, `log` and `stop`

Use [greeting.yaml](examples/greeting.yaml) and [http.yaml](examples/http.yaml) as starting points. The TypeScript DSL provides the full set of patterns described above.

## Reference checks

`npm run test:reference` executes equivalent routes in TypeScript and [Apache Camel 4.22.3](https://camel.apache.org/releases/release-4.22.3/) and compares the ordered trace. It covers choice, Simple values, case-insensitive headers, properties, split metadata, multicast, loops, retries, original-message dead letters, idempotency, streaming, routing slips, round robin and SEDA replies. The local Node.js suite also exercises filesystem effects, HTTP traffic, lifecycle rollback, cancellation and the installed CLI.
