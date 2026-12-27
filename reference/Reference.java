import java.util.*;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.camel.Exchange;
import org.apache.camel.builder.RouteBuilder;
import org.apache.camel.impl.DefaultCamelContext;
import org.apache.camel.support.processor.idempotent.MemoryIdempotentRepository;

public class Reference {
    static void trace(Object... fields) {
        System.out.println("TRACE " + String.join("|", Arrays.stream(fields).map(String::valueOf).toList()));
    }

    public static void main(String[] args) throws Exception {
        try (var context = new DefaultCamelContext()) {
            var attempts = new AtomicInteger();
            context.addRoutes(new RouteBuilder() {
                public void configure() {
                    from("direct:orders")
                        .setProperty("initial", body())
                        .setHeader("Tier", simple("${header.priority}"))
                        .choice()
                            .when(simple("${header.tier} == 'high' && ${body} >= 0"))
                                .setBody(simple("express-${body}"))
                            .when(simple("${body} < 0")).setBody(constant("rejected"))
                            .otherwise().setBody(simple("regular-${body}"))
                        .end()
                        .process(e -> trace("order", e.getProperty("initial"), e.getMessage().getBody(), e.getMessage().getHeader("tier")));
                    from("direct:split")
                        .split(body().tokenize(","))
                            .process(e -> trace("part",e.getMessage().getBody(), e.getProperty("CamelSplitIndex"),
                                   e.getProperty("CamelSplitSize"), e.getProperty("CamelSplitComplete")))
                            .setBody(constant("child"))
                        .end()
                        .process(e -> trace("after", e.getMessage().getBody()));
                    from("direct:left").setHeader("left",constant(1)).setBody(simple("L-${body}"));
                    from("direct:right").process(e -> trace("right",e.getMessage().getBody(),e.getMessage().getHeader("left")))
                        .setBody(simple("R-${body}"));
                    from("direct:both").multicast().to("direct:left","direct:right").end()
                        .process(e -> trace("both",e.getMessage().getBody(),e.getMessage().getHeader("left")));
                    from("direct:loop").loop(3)
                        .process(e -> trace("loop",e.getProperty("CamelLoopIndex"),e.getProperty("CamelLoopSize"),e.getMessage().getBody()))
                        .setBody(simple("${body}x"))
                        .end().process(e -> trace("done",e.getMessage().getBody()));
                    from("direct:retry")
                        .errorHandler(deadLetterChannel("direct:dead").useOriginalMessage().maximumRedeliveries(2).redeliveryDelay(0))
                        .setBody(simple("prepared-${body}"))
                        .process(e -> {
                            trace("attempt",e.getMessage().getBody(),e.getMessage().getHeader("CamelRedeliveryCounter"));
                            e.getMessage().setBody("changed");
                            if (attempts.incrementAndGet() != 3) throw new IllegalStateException("try again");
                        })
                        .process(e -> trace("ok",e.getMessage().getBody(),e.getMessage().getHeader("CamelRedeliveryCounter")));
                    from("direct:dead").process(e -> trace("dead",e.getMessage().getBody(),e.getProperty(Exchange.EXCEPTION_CAUGHT,Exception.class).getMessage()));
                    from("direct:once").idempotentConsumer(header("id"),MemoryIdempotentRepository.memoryIdempotentRepository(100))
                        .process(e -> trace("once",e.getMessage().getBody()));
                    from("direct:stream").split(body()).streaming()
                        .process(e -> trace("stream", e.getMessage().getBody(), e.getProperty("CamelSplitIndex"),
                                   e.getProperty("CamelSplitSize"), e.getProperty("CamelSplitComplete")));
                    from("direct:slip").routingSlip(header("steps"));
                    from("direct:prefix").setBody(simple("p-${body}"));
                    from("direct:suffix").setBody(simple("${body}-s"));
                    from("direct:balance").loadBalance().roundRobin().to("direct:prefix", "direct:suffix");
                    from("seda:reply").setBody(simple("queued-${body}"));
                }
            });
            context.start();
            try (var producer = context.createProducerTemplate()) {
                for (int i=-15;i<=32;i++)
                    producer.requestBodyAndHeader("direct:orders",i,"priority",i%3==0?"high":"low");
                for (String value : List.of("one,two,three", "solo", "東京,é,🍎,5"))
                    producer.requestBody("direct:split",value);
                producer.requestBody("direct:both","seed");
                producer.requestBody("direct:loop","s");
                producer.requestBody("direct:retry","first");
                producer.requestBody("direct:retry","second");
                for(int i=0;i<21;i++) producer.sendBodyAndHeader("direct:once",i,"id",i%7);
                producer.requestBody("direct:stream",List.of("1","2","3","4"));
                trace("slip",producer.requestBodyAndHeader("direct:slip","in","steps","direct:suffix,direct:prefix,direct:suffix"));
                for(int i=0;i<12;i++) trace("roundRobin",producer.requestBody("direct:balance",i));
                trace("seda",producer.requestBody("seda:reply","hi"));
            }
        }
    }
}
