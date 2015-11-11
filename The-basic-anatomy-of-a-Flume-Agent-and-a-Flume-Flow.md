### Flume Event
Flume wraps your log data in a Flume Event.  The content of your data is in the body. The headers map is really just meta data about the contents in the body.  A Flume Event is placed on Flume flow, a series of Flume agents configured to route the event from source to final destination.  
```
{
        "type":"record",
        "name":"AvroFlumeEvent",
        "namespace":"org.apache.flume.source.avro",
        "fields":[
                  {"name":"headers","type":{"type":"map","values":"string"}},
                  {"name":"body","type":"bytes"}
                 ]
}
```

### Flume Agent 
![](https://github.com/mbkeane/BigDataTechCon/raw/master/images/FlumeAgent.png)

All Flume Agents are composed of 3 parts.

1. **Source** consumes events from a producer.  There are numerous producers such as another Flume agent (Avro Source), a file on the file system (spooldir) or a Kafka topic (KafkaSource)
  1.  Interceptor(s) Are chained together and can modify or delete an event as it passes through the flume agent.
  2.  A Selector selector inspects and event and routes it to a specific channel based on the content of the event. 
2.  **Channel(s)** is the "persistence" stage of a Flume agent.  When a source commits transaction putting a Flume event on the channel completes the source can forget about it the channel is now responsible for assuring the event is delivered.  There are multiple channel types. 
  1.  File - the original "durable" channel.  The guarantee that an event put on a file channel is delivered is as strong an file system the channel is writing to.  If flume is writing to a RAID partition then in the event of disk failure the event will still be delivered.  
  2.  Memory - fast, but not durable events can be lost due to memory issues, agent restarts. 
  3.  Kafka - Events are stored temporarily on Kafka topics.  
3. **Sink(s)** - Pushed events to the nest stage in a flume flow.  There are numerous sink destinations in Flume.  
  1.  AvroSink - sinking to another Flume Agent in the flume flow. 
  2.  HDFS - An end point in a flume flow sinking to the HDFS file system.  
  3.  Kafka - Could be the end point in a flume flow or a pipelining step to another flume agent.  


### Flume Flow - the path(s) a Flume event can take from the start point to its end point. A typical example: 
![](https://github.com/mbkeane/BigDataTechCon/raw/master/images/TraditionalFlumeFlow.png)