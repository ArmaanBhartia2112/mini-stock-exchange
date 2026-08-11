package com.example.hft;

import com.lmax.disruptor.dsl.ProducerType;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class EngineConfiguration {
    private static final int SYMBOL_ID = 1;
    private static final int RING_BUFFER_SIZE = 65_536;
    private static final int MAX_RESTING_ORDERS = 65_536;

    @Bean
    public OrderBook orderBook() {
        return new OrderBook(SYMBOL_ID, MAX_RESTING_ORDERS);
    }

    @Bean(destroyMethod = "close")
    public MatchingEnginePipeline matchingEnginePipeline(OrderBook orderBook, UIBroadcaster uiBroadcaster) {
        // REST requests and the simulation thread can publish concurrently;
        // matching itself remains a single Disruptor consumer and sole book writer.
        MatchingEnginePipeline pipeline = new MatchingEnginePipeline(
                RING_BUFFER_SIZE,
                orderBook,
                uiBroadcaster,
                uiBroadcaster,
                ProducerType.MULTI);
        uiBroadcaster.attach(orderBook, pipeline);
        pipeline.start();
        return pipeline;
    }

    @Bean
    public OrderProducer orderProducer(MatchingEnginePipeline pipeline) {
        return new OrderProducer(pipeline.ringBuffer());
    }
}
