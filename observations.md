1. How is Spark Streaming different from a Kafka consumer?

A Kafka consumer reads messages, while Spark Streaming can also process and transform them using DataFrames.

2. What role does Kafka play in this pipeline?

Kafka stores the messages and makes them available to Spark.

3. What role does Spark play?

Spark reads the messages, filters them and displays the results in micro-batches.

4. Why separate data storage from computation?

Because Kafka and Spark can work independently and scale separately.