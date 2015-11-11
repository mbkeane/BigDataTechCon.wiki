## Add a second flume agent with a Kafka source and chained interceptors

In [Anatomy of a Flume Flow](https://github.com/mbkeane/BigDataTechCon/wiki/The-basic-anatomy-of-a-Flume-Agent-and-a-Flume-Flow) a simple Flume flow was diagrammed.  In this exercise we will replicate that flume flow replacing AvroSouce with KafkaSource, file channel with KafkaChannel and HDFS Sink with KafkaSink.  The first agent in the flow was the end result of [Exercise 1](https://github.com/mbkeane/BigDataTechCon/wiki/Exercise-1) adding a second Flume agent, "interceptorAgent" will complete the flow.  The interceptor agent will demonstrate using Kafka as agent source as well as how to use flume interceptors to modify the event content in the pipeline.  

![](https://github.com/mbkeane/BigDataTechCon/raw/master/images/Exercise2.png)

Looking at the diagram the "interceptorAgent" uses the "data_in" kafka topic from exercise 1 as a source (the input to the interceptorAgent).  The channel uses the "filtered_channel" topic and 