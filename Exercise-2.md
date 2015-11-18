## Add a second flume agent with a Kafka source and chained interceptors

In [Anatomy of a Flume Flow](https://github.com/mbkeane/BigDataTechCon/wiki/The-basic-anatomy-of-a-Flume-Agent-and-a-Flume-Flow) a simple Flume flow was diagrammed.  In this exercise we will replicate that flume flow replacing AvroSouce with KafkaSource, file channel with KafkaChannel and HDFS Sink with KafkaSink.  The first agent in the flow was the end result of [Exercise 1](https://github.com/mbkeane/BigDataTechCon/wiki/Exercise-1) adding a second Flume agent, "interceptorAgent" will complete the flow.  The interceptor agent will demonstrate using Kafka as agent source as well as how to use flume interceptors to modify the event content in the pipeline.  

![](https://github.com/mbkeane/BigDataTechCon/raw/master/images/Exercise2.png)

Looking at the diagram the "interceptorAgent" uses the "data_in" kafka topic from exercise 1 as a source (the input to the interceptorAgent).  The channel uses the "filtered_channel" topic and sink sinks to the "filtered_data" topic.  Create the new topics now
```
cd /tmp/kafka_2.10-0.8.2.2
bin/kafka-topics.sh --create --zookeeper localhost:2181 --replication-factor 1 --partitions 1 --topic filtered_channel
bin/kafka-topics.sh --create --zookeeper localhost:2181 --replication-factor 1 --partitions 1 --topic filtered_data

# Verify the topics were created 
bin/kafka-topics.sh --list --zookeeper localhost:2181
```


Take a look at the properties file for interceptorAgent in /tmp/BigDataTechCon/configs/interceptorAgent.properties
```
# Flume configuration for interceptorAgent
interceptorAgent.sources = kafka-source-1
interceptorAgent.channels = kafka-other-channel
interceptorAgent.sinks = kafka-other-crime

# The source for this agent is the topic the spoolingAgent sinked to, data_in
# rather than spooldir type of source, use a kafka source
interceptorAgent.sources.kafka-source-1.type = org.apache.flume.source.kafka.KafkaSource
interceptorAgent.sources.kafka-source-1.zookeeperConnect = localhost:2181
# What topic does this source consume?
interceptorAgent.sources.kafka-source-1.topic = data_in
interceptorAgent.sources.kafka-source-1.batchSize = 100
interceptorAgent.sources.kafka-source-1.channels = kafka-theft-channel kafka-other-channel
# interceptorAgent.sources.kafka-source-1.channels = kafka-other-channel

#  Important: Do not configure a Kafka source to send data to a Kafka sink. If you do, the Kafka source
#             sets the topic in the event header, overriding the sink configuration and creating an
#             infinite loop, sending messages back and forth between the source and sink. If you need
#             to use both a source and a sink, use an interceptor to modify the event header and set a
#             different topic.
interceptorAgent.sources.kafka-source-1.interceptors = rm_topic filter
interceptorAgent.sources.kafka-source-1.interceptors.rm_topic.type = com.conversantmedia.tutorial.flume.DeleteTopicHeaderInterceptor$Builder
interceptorAgent.sources.kafka-source-1.interceptors.filter.type = com.conversantmedia.tutorial.flume.ColumnFilterInterceptor$Builder
interceptorAgent.sources.kafka-source-1.interceptors.filter.columns = 1,4,7


# Configure channel backing "OTHER" crimes
interceptorAgent.channels.kafka-other-channel.type = org.apache.flume.channel.kafka.KafkaChannel
interceptorAgent.channels.kafka-other-channel.brokerList = localhost:9092
interceptorAgent.channels.kafka-other-channel.topic = filtered_channel
interceptorAgent.channels.kafka-other-channel.zookeeperConnect = localhost:2181

# Configure sink to "crime_other" topic
interceptorAgent.sinks.kafka-other-crime.channel = kafka-other-channel
interceptorAgent.sinks.kafka-other-crime.type = org.apache.flume.sink.kafka.KafkaSink
interceptorAgent.sinks.kafka-other-crime.batchSize = 100
interceptorAgent.sinks.kafka-other-crime.brokerList = localhost:9092
interceptorAgent.sinks.kafka-other-crime.topic = filtered_data
#interceptorAgent.sinks.kafka-other-crime.kafka.consumer.timeout.ms = 100
```

Most of this should look pretty familiar. Whenever Flume is using a Kafka topic, whether in a source, channel or sink, the component needs properties for the zookeeper and topic.  However, the topic is optional if the Flume Event header has a key of "topic" with a value of the topic name.  The KafkaSource adds a header to the flume event with a header of "topic" and a value of topic being read in, in our example "data_in".  When the interceptorAgent went to sink the KafkaSink effectively had 2 different topic configured, one in interceptorAgent.properties and one in the Flume Event header.  Surprisingly the  header over road the property file resulting in the interceptorAgent both reading from the "data_in" topic in the KafkaSource as well as writing to the "data_in" topic in the KafkaSink.  

To demonstrate some simple "stream processing" functionality in Flume this tutorial includes a couple simple Flume interceptors chained together.  

DeleteTopicHeaderInterceptor - Deletes the "topic" header added in the KafkaSource to prevent the infinite loop.  This demonstrates altering the FlumeEvent header. 
ColumnFilterInterceptor - The test data included with this repository is a years worth of crime data for the city of Chicago.  This is CSV data that is fairly wide.  This interceptor simple splits each line on "," and keeps a configured subset of columns.  The code is all included and you can set break points in both interceptors, start the agent, and step through the logic.  

### Running the interceptorAgent Flume agent in your IDE
Create a run configuration for a interceptorAgent 
Main Class:  
* org.apache.flume.node.Application

VM Options:  
* -Dflume.monitoring.type=http
* -Dflume.monitoring.port=12345
* -DagentName=interceptorAgent
* -Dlog4j.configuration=file:/tmp/BigDataTechCon/configs/log4j.properties

Program Arguments:
* -f /tmp/BigDataTechCon/configs/interceptorAgent.properties
* -n interceptorAgent

Execute the interceptorAgent configuration

Open up a browser and view the [metrics port](http://localhost:12345/metrics) configured in the VM options.  Notice the EventReceivedCount for SOURCE.kafka-source-1 is 0.  The source did not include the 50,000 lines Flumed in [Exercise 1](https://github.com/mbkeane/BigDataTechCon/wiki/Exercise-1).  

Copy an additional data file to the spool directory
```
cp /tmp/BigDataTechCon/data/crime_data_2.csv /tmp/BigDataTechCon/spool/.
```

Refresh the flume agent metrics pages.  Note how the spoolingAgent now has accepted 100,000 events and the interceptorAgent now has accepted 50,000 events.  

Verify data from /tmp/BigDataTechCon/data/crime_data_2.csv is now in the "filtered_data" topic by using the console consumer to view the topic.  Note how the "filtered_data" topic only has columns 1, 4 and 7 from crime_data_2.csv as configured in interceptorAgent.properties

```
cd /tmp/kafka_2.10-0.8.2.2
bin/kafka-console-consumer.sh --zookeeper localhost:2181 --topic filtered_data --from-beginning
```

Stop the interceptorAgent.  Add break points in your IDE in the "intercept" method of ColumnFilterInterceptor.java and DeleteTopicHeaderInterceptor.java.  Execute the interceptorAgent run configuration in debug mode.  

Copy an additional data file to the spool directory
```
cp /tmp/BigDataTechCon/data/crime_data_3.csv /tmp/BigDataTechCon/spool/.
```

Step through the DeleteTopicHeaderInterceptor interceptor and see how the "topic" header is removed.  Step through the ColumnFilterInterceptor interceptor and see how the columns are filtered.  

This completes exercise 2.  At this point you should be somewhat comfortable running a basic flume flow from your IDE.  This will also server you well to debug more complex flume flows.  