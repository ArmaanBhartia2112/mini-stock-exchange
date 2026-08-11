package com.example.hft;

import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

@RestController
@RequestMapping("/api/orders")
public final class OrderController {
    private final OrderProducer orderProducer;
    private final OrderIdSource orderIdSource;
    private final OrderBook orderBook;

    public OrderController(OrderProducer orderProducer, OrderIdSource orderIdSource, OrderBook orderBook) {
        this.orderProducer = orderProducer;
        this.orderIdSource = orderIdSource;
        this.orderBook = orderBook;
    }

    @PostMapping
    public OrderSubmissionResponse submit(@RequestBody OrderRequest request) {
        if (request.symbolId() != orderBook.symbolId()
                || request.side() == null
                || request.price() <= 0L
                || request.quantity() <= 0L) {
            throw new ResponseStatusException(
                    HttpStatus.BAD_REQUEST,
                    "valid symbol, side, positive price, and positive quantity are required");
        }

        long orderId = orderIdSource.next();
        long sequence = orderProducer.publish(orderId, request.symbolId(), request.side(), request.price(), request.quantity());
        return new OrderSubmissionResponse(orderId, sequence);
    }

    public record OrderRequest(int symbolId, Side side, long price, long quantity) {
    }

    public record OrderSubmissionResponse(long orderId, long sequence) {
    }
}
