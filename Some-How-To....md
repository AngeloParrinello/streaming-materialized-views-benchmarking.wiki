# How to...

## Run Kafka and Flink in local
- Go inside the project's repo
- `docker-compose up -d` to run the services
- `docker-compose down` to stop and remove containers containers created previously
- Once the services are up, you can easily do your test

## Read data from Kafka topics and outputs it to standard output
- Be sure that an installation of Kafka CLI is correctly installed and the containers are up
- Go to the folder of your installation and then to the `bin` folder (or add the path to the _PATH_ environment vari)
- `kafka-console-consumer --bootstrap-server localhost:29092 --topic bids --from-beginning`  in order to see the messages contained in the topic named `bids`. Switch to a different topic between `bids, people and auctions`

## See Kafka data on IntelliJ Idea
- Be sure that the containers are up
- Install the _Big Data Tools_ plugin (https://plugins.jetbrains.com/plugin/12494-big-data-tools?_ga=2.177808357.1529168185.1686906903-1498195797.1686906899) on Intellij Idea from the market store
- Click the _+ button_ to create a _new connection_ 
- Select to monitor either _Kafka_ or _Flink_ and then fill in the form with the correct port (respectively, 29092 and 8081 and click the bottom _Test connection_ button to test the connection) 
- Once the connection is established, you can select your consumer. In the case of Kafka, click to _Add Consumer_, select the topic, set the value as a JSON, the start range from today and start the consuming
- WARNING: This tool needs at least an event on the Kafka server, so before creating the connection, launch a test that creates events on some topics (for example `NexmarkKafkaSinkTest`)

## Run a job on the Flink instance
- Create the fat-jar with the _Shadow Gradle plugin_ by launching the command `./gradlew clean shadowJar` and this will produce a jar file in the _build/libs_ folder.
- Move this file wherever you want and then use `flink run path/to/your/nexmark.jar`
- Obviously, the container with Flink must be running

## Create some events on Kafka
- Start the container with Docker (use the _docker-compose_ commands above)
- Launch either _kafkaSinkTest_ in NexmarkGeneratorFlinkJobTest.java or NexmarkKafkaFlinkSinkTest.java or the main contained into the NexmarkLauncher
- N.B. Set how many events you want, changing the value in the constructor