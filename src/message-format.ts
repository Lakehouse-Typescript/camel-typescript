import { CamelError, type Awaitable, type Exchange } from './exchange.js';

interface Envelope {
  readonly payload: unknown;
}

export interface MessageFormatOptions<Input, Message extends Envelope, Output> {
  /** Decode and validate a delivery, including any application headers and address. */
  receive(record: Input): Awaitable<Message>;
  /** Validate the transformed payload in its envelope and encode a producer record. */
  send(message: Message): Awaitable<Output>;
}

/** Keep application metadata separate from Camel's case-insensitive routing headers. */
export function messageFormat<Input, Message extends Envelope, Output>(
  options: MessageFormatOptions<Input, Message, Output>,
) {
  async function decode(record: Input, exchange?: Exchange<Input>): Promise<Message['payload']> {
    const message = await options.receive(record);
    if (!message || typeof message !== 'object' || !Object.hasOwn(message, 'payload')) {
      throw new CamelError('Expected a message with a payload');
    }
    const { payload, ...metadata } = message;
    exchange?.setProperty('CamelMessage', metadata);
    return payload;
  }

  return {
    unmarshal: (record: Input) => decode(record),
    unmarshalExchange: (exchange: Exchange<Input>) => decode(exchange.body, exchange),
    marshalExchange(exchange: Exchange<Message['payload']>): Awaitable<Output> {
      const metadata = exchange.getProperty<Omit<Message, 'payload'>>('CamelMessage');
      if (!metadata) {
        throw new CamelError('Unmarshal a message before encoding its payload');
      }
      return options.send({ ...metadata, payload: exchange.body } as Message);
    },
  };
}
