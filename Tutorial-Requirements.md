### Requirements
- [x]  Linux environment.  All the work in here has been done on a laptop running Ubuntu in IntelliJ IDE.
- [x]  Maven - both project are maven projects.
- [ ]  Camus - To my knowledge Camus is not in an public Maven repository.  Conversant added Camus to their internal repository and if your organization uses Camus you'll probably want to do the same.
- [ ] Kafka - To really demonstrate Flume's Kafka integration we will use Kafka sources, channels and sinks for Flume.
- [ ] Hadoop - you need an Hadoop client to run Camus.

In this tutorial I do all the work in /tmp/,  I simply extract hadoop and kafka from /tmp/.  Since /tmp/ is removed each time I reboot nothing is left cluttering up my disk drive when I reboot.  If you are going to continue working with this over time you will want to replace /tmp/ with a more permanent location.  All configurations and paths in this tutorial give explicit full paths (ex /tmp/BigDataTechCon/config/log4j.properties).  If you are running out of someplace other than /tmp/ you  will need to update your paths accordingly.

### Downloads
- [x]  Clone and build the Camus repository.  Unfortunately Camus is not in a public maven/nexus repository so this needs to be installed in your local repo.  Additionally the unit tests do not pass for either "stable" release so the install must skip the unit tests
```
git clone https://github.com/confluentinc/camus.git
cd /tmp/camus/
git checkout v1.0.1
mvn install -DskipTests

```
- [x]  Clone and build the tutorial repository
```
cd /tmp/
git clone https://github.com/mbkeane/BigDataTechCon.git
cd /tmp/BigDataTechCon/flume
mvn install
cd /tmp/BigDataTechCon/camus
mvn install
```

- [x]  Download [Kafka](http://www.eu.apache.org/dist/kafka/0.8.2.2/) (kafka_2.10-0.8.2.2.tgz)
```
cd /tmp
tar -xzvf ~/Downloads/kafka_2.10-0.8.2.2.tgz
```

- [x]  Download [Hadoop](http://www.apache.org/dyn/closer.cgi/hadoop/common/hadoop-2.7.1/hadoop-2.7.1.tar.gz) (hadoop-2.7.1.tar.gz)
```
cd /tmp
tar -xzvf ~/Downloads/hadoop-2.7.1.tar.gz
```

### Start up Zookeeper and Kafka Server.  
Open a shell window for Zookeeper and a shell window for KafkaServer

In the shell window for Zookeeper start Zookeeper
```
cd /tmp/kafka_2.10-0.8.2.2
bin/zookeeper-server-start.sh config/zookeeper.properties
```

In the shell window for Kafka start KafkaServer
```
cd /tmp/kafka_2.10-0.8.2.2
bin/kafka-server-start.sh config/server.properties
```
