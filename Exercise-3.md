### Editing Create a Camus map reduce job with a Kafka input and HDFS output

Open the camus maven project included in the tutorial repository in your IDE

As mentioned in the [README.md](https://github.com/mbkeane/BigDataTechCon) Camus out of the box expects the payload of every KafkaMessage to be a serialized Avro object prefixed with an integer schema version. However to implement a Camus job to work with our tutorial "filtered_data" Kafka topic (CSV data) we simply need to make a concrete implementation of the MessageDecoder abstract class which has a single abstract method, decode.  

The decode method returns a CamusWrapper object.  CamusWrapper is a container for KafkaMessages.  Since our data is simple CSV data we could simply extract the payload from the KafkaMessage and create a CamusWrapper with the payload as the record parameter to the CamusWrapper class.  However CamusWrapper has 3 constructors:
```
public CamusWrapper(R record)
public CamusWrapper(R record, long timestamp)
public CamusWrapper(R record, long timestamp, String server, String service)
```
The timestamp, server, and service arguments are optional arguments used in the partitioner.  In this example we use the DailyPartitioner included with Camus to organize the data in a 
`.../filtered_data/daily/YYYY/MM/DD` format.  

Looking at a few lines of data from the "filtered_data" topic we have:
```
03/23/2015 05:00:00 PM,CRIMINAL DAMAGE,N
03/23/2015 05:00:00 PM,ASSAULT,Y
03/23/2015 05:00:00 PM,THEFT,Y
03/23/2015 05:00:00 PM,CRIMINAL DAMAGE,N
03/23/2015 05:00:00 PM,THEFT,N
```

To organize this data based on the date of the criminal activity the decode method must extract the iso-date format, convert it to the epoch time and use the `public CamusWrapper(R record, long timestamp)` if we did not pass the timestamp the current time will be used and all the criminal activity will end up in a single file on the day the Camus job was run. 

Review the CsvMessageDecoder class included in the camus project.  In [Exercise 4](https://github.com/mbkeane/BigDataTechCon/wiki/Exercise-4) we will use this for demonstrating remote debugging a map reduce job. 

In `/tmp/camus/camus-example/src/main/resources/camus.properties` there is a detailed Camus properties example.  Included in `/tmp/BigDataTechCon/configs/camus.properties` is a stripped down properties file for  this tutorial.  

Key properties from `/tmp/BigDataTechCon/configs/camus.properties`:
```
# For this tutorial we are running in job in local mode, no Hadoop cluster needed.  These
# properties enable this
mapred.job.tracker=local
fs.default.name=file:///
mapreduce.job.local.dir=/tmp/mkeane/jobdir
mapreduce.framework.name=local

# final top-level data output directory, sub-directory will be dynamically created for each topic pulled
# etl.destination.path=/user/username/topics
etl.destination.path=/tmp/tutorial
etl.destination.path.topic.sub.dirformat='filtered_data'

# Specify what decoder to use, in this case included CsvMessageDecoder
# Decoder class can also be set on a per topic basis.
camus.message.decoder.class=com.conversantmedia.tutorial.camus.CsvMessageDecoder

# The provider is the writer class.  You'll notice in the camus project there is a 
# CsvRecordWriterProvider class I was working on before I stumbled upon an undocumented provider 
# implementation included with Camus, the StringRecordWriterProvider
etl.record.writer.provider.class=com.linkedin.camus.etl.kafka.common.StringRecordWriterProvider


# Used by the committer to arrange output files into a partitioned scheme. 
# This will be the default partitioner for alltopic that do not have a partitioner specified.
etl.partitioner.class=com.linkedin.camus.etl.kafka.partitioner.DailyPartitioner

# max hadoop tasks to use, each task can pull multiple topic partitions, however we have
# a single partition in this tutorial specifying 20 tasks will result in 19 mappers which 
# process no data
mapred.map.tasks=20

# If no whitelist is specified all topics will be pulled so specify filtered_data topic
kafka.whitelist.topics=filtered_data

# Production Brokers (In real world specify multiple brokers for HA)
kafka.brokers=localhost:9092

# Put in your email address below. 
alert.email.host=localhost
alert.email.port=25
alert.email.addresses=
alert.email.subject=BigDataTechCon Camus Job
alert.email.sender=Camus@conversantmedia.com
```
Be sure to put in your email address. 

In this tutorial we are only running in local mode, so we do not need a hadoop cluster to submit the job to, a hadoop client will do.  We extracted one in [Tutorial Requirements](https://github.com/mbkeane/BigDataTechCon/wiki/Tutorial-Requirements) so we are ready to run our first Camus job.  

In a shell window run a hadoop job using the jar file from building the camus project as part of this tutorial. 
```
cd /tmp/hadoop-2.7.1
bin/hadoop jar /tmp/BigDataTechCon/camus/target/camus-tutorial.jar -P /tmp/BigDataTechCon/configs/camus.properties -Dlog4j.configuration=/tmp/BigDataTechCon/configs/target/log4j.properties
```

Verify the Camus job successfully pulled the data from Kafka to HDFS (in this example local disk)
```
ls -R /tmp/tutorial/filtered_data/daily
```

If you view one of the files you will find the date of the contents match the data of the data in the file.  

Delete all the data in /tmp/tutorial (recursively) and run the Camus job again.  Notice no data was pulled.  This is because Camus has done book keeping to track what data has already been pulled from Kafka.  Unless new data is put in the "filtered_data" topic the Camus job will not pull any additional data.  

In `/tmp/BigDataTechCon/configs/tmp/BigDataTechCon/configs/camus.properties` you will find the properties for where Camus does the book keeping to track what data has been pulled from the Kafka topics.  
```
# HDFS location where you want to keep execution files, i.e. offsets, error logs, and count files
etl.execution.base.path=/tmp/camus_jobs/filtered_data
# where completed Camus job output directories are kept, usually a sub-dir in the base.path
etl.execution.history.path=/tmp/camus_jobs/filtered_data/history
```

Recursively deleting the contents of `/tmp/camus_jobs/filtered_data` will delete all the book keeping.  Re-running the Camus job after deleting the history/book keeping will result in the entire topic being pulled again.  

This completes exercise 3. 

[Exercise 4 Debug and Camu map reduce job](https://github.com/mbkeane/BigDataTechCon/wiki/Exercise-4)