This project is a high-throughput, ultra-low latency order matching engine designed to act as the core software of a financial or cryptocurrency exchange. It processes incoming "Buy" and "Sell" limit orders, matching them based on strict price/time priority while supporting complex execution logic like partial fills.

To overcome the traditional bottlenecks of standard Java concurrent queues, this engine is built on the LMAX Disruptor framework. By leveraging mechanical sympathy, a pre-allocated Ring Buffer, and the Single Writer Principle, the engine achieves microsecond latency and processes millions of orders per second without garbage collection pauses or thread locks.



https://github.com/user-attachments/assets/c2ace57e-1787-4da1-b398-e2e4eb6ca3d6



