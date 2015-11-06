### Flume Event
Flume wraps your log data in a Flume Event.  The content of your data is in the body. The headers map is really just meta data about the contents in the body.  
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
![Flume Event](https://github.com/mbkeane/BigDataTechCon/tree/master/images/FlumeAgent.jpg)
