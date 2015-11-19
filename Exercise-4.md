### Debug and Camus map reduce job

Since we need to submit are Camus job to hadoop for execution we can't simply execute the job with the debug target in our IDE.  But we can export HADOOP_OPTS to enable remote debugging and connect to the Camus job remotely through our IDE.  There were various times I found this useful when learning my way around Camus.  

In your IDE create a run configuration for remote debugging on localhost, port 6161

Set a break point in the decode method of CsvMessageDecoder.java

Either delete your Camus history or copy another data file to the `/tmp/BigDataTechCon/spool` directory as done in [Exercise 1](https://github.com/mbkeane/BigDataTechCon/wiki/Exercise-1) and [Exercise 2](https://github.com/mbkeane/BigDataTechCon/wiki/Exercise-2)

In your "hadoop" shell window:  
```
cd /tmp/hadoop-2.7.1
export HADOOP_OPTS="-Xdebug -Xrunjdwp:transport=dt_socket,address=6161,server=y,suspend=y"
bin/hadoop jar /tmp/BigDataTechCon/camus/target/camus-tutorial.jar -P /tmp/BigDataTechCon/configs/camus.properties -Dlog4j.configuration=/tmp/BigDataTechCon/configs/target/log4j.properties
```

You will notice this time when you submit the Camus job to Hadoop `Listening for transport dt_socket at address: 6161` is returned.  The Camus job is now suspended waiting for a remote debugger to attach. 

Launch the remote debugger target configured in your IDE.  When the CsvMessageDecoder decode method is executed you can stop through the logic in your IDE.  

That completes this tutorial. 