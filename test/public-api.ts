import {
  CamelContext,
  Exchange,
  body,
  endpoint,
  header,
  simple,
  simplePredicate,
  type Processor,
  type DataFormat,
  type Predicate,
  type Steps,
} from 'camel-typescript';
import { loadYaml } from 'camel-typescript/yaml';

const ctx: CamelContext = loadYaml('- from: { uri: "direct:in" }');
const uppercase = endpoint<string, string>('direct:upper');
const price = endpoint<{ amount: number }, string>('direct:price');
ctx.from(uppercase).transform((value) => value.toUpperCase());
const render: Steps<string> = ctx
  .from(price)
  .setHeader('amount', (ex) => ex.body.amount)
  .transform((order) => order.amount)
  .transform(async (amount) => amount.toFixed(2))
  .to(uppercase);
render.process((ex) => {
  ex.body = ex.body.trim();
});
const messages = endpoint<string[], number>('direct:count');
ctx
  .from(messages)
  .split(body<string[]>(), (s) => s.to(uppercase))
  .transform((items) => items.length);
const check: Predicate<number> = simplePredicate('${body} >= 10');
const write: Processor<string> = (ex) => {
  ex.headers.id = ex.body.length;
};
const codec: DataFormat<number, string> = { marshal: (n) => n.toString(), unmarshal: (data) => Number(data) };
ctx
  .from<number>('direct:formats')
  .validate(check)
  .marshal(codec)
  .process(write)
  .unmarshal(codec)
  .convertBodyTo('string')
  .process(write)
  .setBody(simple<string>('${body}'))
  .process(write);
ctx.from<string>('direct:header').setHeader('id', header<string>('request-id'));
ctx
  .from<string>('direct:append')
  .transform((x) => x + '!')
  .to(uppercase);
const template = ctx.createProducerTemplate();
const response: Promise<Exchange<string>> = template.request(price, { amount: 5 });
const count: Promise<number> = template.requestBody(messages, ['a', 'b']);
const ok: Promise<void> = template.sendBody(price, { amount: 52 });
void [response, count, ok];
// @ts-expect-error The order amount must be numeric.
void ctx.requestBody(price, { amount: '5' });
// @ts-expect-error A one-way send still checks the endpoint input.
void template.sendBody(uppercase, 1);
// @ts-expect-error A numeric body cannot enter a string endpoint.
ctx.from<number>('direct:wrong').to(uppercase);
// @ts-expect-error The reply type is a string.
const invalid: Promise<number> = template.requestBody(price, { amount: 5 });
void invalid;
ctx
  .from<number>('direct:next')
  .transform(String)
  .process((ex) => {
    // @ts-expect-error A transformation changes the input type of the next processor.
    ex.body.toFixed();
  });
