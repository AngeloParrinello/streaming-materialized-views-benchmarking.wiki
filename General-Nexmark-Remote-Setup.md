General suggestions: the instances should be in the same VPC and at least be _m5a.2xlarge_.

Put an eye on the ksqlDB resources consumed and for that reason, the agent does not work (ksql consumes all the resources).


# Apache Flink (AWS EC2)

Credit: [Medium article](https://medium.com/big-data-cloud-computing-and-distributed-systems/create-a-standalone-apache-flink-cluster-358fb69fc1e5)

## Install Necessary Components

```
// Do this in each Flink node
sudo apt update
yes | sudo apt install openjdk-11-jdk
java -version
wget -O flinkServer.tgz https://dlcdn.apache.org/flink/flink-1.17.1/flink-1.17.1-bin-scala_2.12.tgz
tar xzf flinkServer.tgz
```

## Create Passwordless SSH

```
// Flink docs recommend to build passwordless ssh to be able to connect the instances
// Do this in each node
sudo systemctl status sshd.service
echo | ssh-keygen -t rsa
ls -l .ssh

// In order for the worker nodes to be able to communicate with the master node, the public key of the master node should be available to the worker nodes
// download id_rsa.pub from the master node to your local machine
// (in your local terminal)
scp -i your-pem-file-path ec2-user@your-master-node-public-ip:/home/ec2-user/.ssh/id_rsa.pub /your/local/path

// once you have downloaded it rename it as flink-master.pub for more clarity
// do the same thing from the workers' node
scp -i your-pem-file-path ec2-user@your-worker-node-public-ip:/home/ec2-user/.ssh/id_rsa.pub /your/local/path
// once you have downloaded it rename it as flink-worker-1.pub and flink-worker-2.pub (and so on...) for more clarity

// upload the master node key to the workers node and vice-versa
// `ubuntu` is the username for the ubuntu-based AWS distribution, but on some others, it's `ec2-user` (or `admin` on some Debian, according to Bogdan Kulbida's answer)(can also be `root`, `fedora`, etc.). So change the name before the @ based on your cases.
(always from your local terminal)
scp -i your-pem-file-location .\flink-worker-1.pub ec2-user@your-master-node-public-ip:flink-worker-1.pub
scp -i your-pem-file-location .\flink-worker-2.pub ec2-user@your-master-node-public-ip:flink-worker-2.pub
scp -i your-pem-file-location .\flink-master.pub ec2-user@your-worker-nodes-public-ip:flink-master.pub

// check if everything went well
// from ec2 terminal
ls -l

// set the authorized key in each node in order to communicate freely
// on your master node
cat flink-worker-1.pub >> .ssh/authorized_keys
cat flink-worker2.pub >> .ssh/authorized_keys
cat .ssh/authorized_keys


// on your worker nodes
cat flink-master.pub >> .ssh/authorized_keys
cat .ssh/authorized_keys

// try to connect from your master node to the worker node and vice-versa via ssh
ssh ec2-user@your-worker-private-ip-address
ssh ec2-user@your-master-private-ip-address
```

## Configure Cluster
Edit `conf/flink-conf.yaml`, `conf/workers`, and `conf/masters` with appropriate settings.

```
// in each node
cd flink/folder/path
nano conf/flink-conf.yaml

jobmanager.rpc.address:your-master-node-private-ip
env.java.home: /usr/bin/java
rest.port: 8081
jobmanager.bind-host: 0.0.0.0
rest.bind-address: 0.0.0.0
taskmanager.bind-host: 0.0.0.0
taskmanager.host:the-private-ip-of-this-worker

// (Hit ctrl + X and hit Y to exit from nano)

// specify where are the worker
nano conf/workers
// (and add the worker nodes private IP addresses then exit from nano)

nano conf/masters
// (and add the master node private IP)
// (Hit ctrl + X and hit Y to exit from nano)
```

## Start the Cluster

```
// on the master node
bin/jobmanager.sh start

// on the workers' node
bin/taskmanager.sh start

// go to your local browser
your-master-nodes-public ip:8081
// (you should see 2 available task slots)

// on your master node
bin/flink run examples/streaming/WordCount.jar
// (and you should see some results on the task manager stouts)
```


# Apache Kafka (AWS MSK)

In this guide, we're following the best practice (we create an IAM Role, security-first, etc..) but during the cluster creation (step 1) you enable the unauthenticated access and the non-cryptographic text (you could access the cluster through the port 9092 without provide any client.properties file), you can skip the parts where there is the IAM role creation and so on.

If in your cluster configuration, there is `allow.everyone.if.no.acl.found=true` remember to set it to `false` otherwise you won't access the cluster without a security level (IAM or SCRAML).

Remember that the cluster's name in the tests is important that match the one connected to the IAM role and policy.

Credit: [AWS MSK doc](https://docs.aws.amazon.com/msk/latest/developerguide/getting-started.html)

## Create the Cluster
Follow the AWS MSK documentation to create the Kafka cluster. Look [here](https://docs.aws.amazon.com/msk/latest/developerguide/create-cluster.html).

## Create an IAM Role (If you don't already have it)

```
// open the IAM console
// choose policies (policy)
// choose create policy
// choose the json tab and paste this:
{
    "Version": "2012-10-17",
    "Statement": [
        {
            "Effect": "Allow",
            "Action": [
                "kafka-cluster:Connect",
                "kafka-cluster:AlterCluster",
                "kafka-cluster:DescribeCluster"
            ],
            "Resource": [
                "arn:aws:kafka:region:Account-ID:cluster/MSKTutorialCluster/*"
            ]
        },
        {
            "Effect": "Allow",
            "Action": [
                "kafka-cluster:*Topic*",
                "kafka-cluster:WriteData",
                "kafka-cluster:ReadData"
            ],
            "Resource": [
                "arn:aws:kafka:region:Account-ID:topic/MSKTutorialCluster/*"
            ]
        },
        {
            "Effect": "Allow",
            "Action": [
                "kafka-cluster:AlterGroup",
                "kafka-cluster:DescribeGroup"
            ],
            "Resource": [
                "arn:aws:kafka:region:Account-ID:group/MSKTutorialCluster/*"
            ]
        }
    ]
}

// It is very important to replace the region with the code of the AWS region where you created the cluster, replace Account-ID with your account ID and replace MSKTutorialCluster with the name of your cluster
// Go ahead and set a descriptive name for the policy

// On the navigation pane, choose roles
// Choose to create a role
// Under Common use cases, choose EC2, then choose Next: Permissions
// In the search box, enter the name of the policy that you previously created for this tutorial. Then select the box to the left of the policy.
// Choose Next: Tags.
// Choose Next: Review.
// For the role name, enter a descriptive name, such as msk-tutorial-role.
// Choose Create role.
```

## Create a Client machine

Set up a client machine for interacting with the Kafka cluster. It has already been explained in the previous Flink section.

## Set the IAM Role in the Client Machine

Configure the client machine to use the IAM role created earlier. Select the client instance. Go in Operations and Security. Select Modify the IAM role. Search and select the role previously created.

## Allow Traffic from the Client Machine

Configure security groups to allow traffic from the client machine to the Kafka cluster. Open the Amazon VPC console. In the navigation pane, choose Security Groups and find the security group of the MSK cluster. Then in the Inbound Rules tab, choose Edit inbound rules. Choose Add rule and in the new rule, choose All traffic in the Type column. In the second field in the Source column, select the security group of your client machine. Save rules

## Try to send data from the client machine to the cluster

Download Kafka and configure client properties. Use Kafka tools to send data to the cluster. I assume that Java is already installed. Check the version of Apache Kafka used in your cluster and replace it with the string {YOUR MSK VERSION}.

```
// download the right version of Kafka
wget https://archive.apache.org/dist/kafka/{YOUR MSK VERSION}/kafka_2.13-{YOUR MSK VERSION}.tgz
tar -xzf kafka_2.13-{YOUR MSK VERSION}.tgz

// Go to the kafka_2.13-{YOUR MSK VERSION}/libs directory, then run the following command to download the Amazon MSK IAM JAR file. The Amazon MSK IAM JAR makes it possible for the client machine to access the cluster.
wget https://github.com/aws/aws-msk-iam-auth/releases/download/v1.1.1/aws-msk-iam-auth-1.1.1-all.jar

// Go to the kafka_2.13-{YOUR MSK VERSION}/bin directory. Copy the following property settings and paste them into a new file. Name the file client.properties and save it.
security.protocol=SASL_SSL
sasl.mechanism=AWS_MSK_IAM
sasl.jaas.config=software.amazon.msk.auth.iam.IAMLoginModule required;
sasl.client.callback.handler.class=software.amazon.msk.auth.iam.IAMClientCallbackHandler

// find the bootstrap server address
// go to the aws cloudshell
// (replace ClusterArn with the arn of your cluster. You can find it in the detail card of your cluster)
aws kafka get-bootstrap-brokers --cluster-arn ClusterArn 
// copy and paste one of the strings printed out

<path-to-your-kafka-installation>/bin/kafka-topics.sh --create --bootstrap-server BootstrapServerString --command-config client.properties --replication-factor 3 --partitions 1 --topic MSKTutorialTopic
(remember to replace the string with the actual bootstrap server address
```
## Possibly Change the Cluster Configuration

Adjust the cluster configuration as needed, such as replication factor and topic creation settings. You may need to alter the cluster Kafka configuration for many reasons. Go to the Amazon MSK console. Select Cluster configurations. Change the default configuration as you need (for our purposes, was important to select the right replication factor and enable the auto create topics option). Remember to select your cluster and go to Operation: Change the cluster configuration.

```
\\ From this one
auto.create.topics.enable=false
default.replication.factor=3
min.insync.replicas=2
num.io.threads=8
num.network.threads=5
num.partitions=1
num.replica.fetchers=2
replica.lag.time.max.ms=30000
socket.receive.buffer.bytes=102400
socket.request.max.bytes=104857600
socket.send.buffer.bytes=102400
unclean.leader.election.enable=true
zookeeper.session.timeout.ms=18000

\\ To this one
auto.create.topics.enable=true
default.replication.factor=2
min.insync.replicas=1
num.io.threads=8
num.network.threads=5
num.partitions=1
num.replica.fetchers=2
replica.lag.time.max.ms=30000
socket.receive.buffer.bytes=102400
socket.request.max.bytes=104857600
socket.send.buffer.bytes=102400
unclean.leader.election.enable=true
zookeeper.session.timeout.ms=18000
```

## Final thoughts

```
// From now, always remember to enable AWS IAM authentication for each Kafka client
// For example in my Flink Kafka Source/Sink I had to add this dependency to the project
implementation 'software.amazon.msk:aws-msk-iam-auth:1.1.9'
// and add this property
security.protocol=SASL_SSL
sal.mechanism=AWS_MSK_IAM
sasl.jaas.config=software.amazon.msk.auth.iam.IAMLoginModule required;
sasl.client.callback.handler.class=software.amazon.msk.auth.iam.IAMClientCallbackHandler
// into the Kafka Source/Sink builder section:
new KafkaSource.<NextEvent>builder()
                .setBootstrapServers(bootstrapServers)
                .setProperties(properties)
                ...
                .build();

```

# ksqlDB (AWS EC2)

Credit: [ksqlDB doc](https://ksqldb.io/quickstart-standalone-tarball.html#quickstart-content)

## Install ksqlDB Server
Download and install the ksqlDB server and configure `ksql-server.properties`. Move to `etc/ksqldb` to see all the files for the ksqldb server. You need at least an m5.large ec2 instance.

```
# Download the public key and follow the prompts to import it.
sudo curl -sq http://ksqldb-packages.s3.amazonaws.com/archive/0.29/archive.key | gpg --import
# Download the archive and its signature
sudo curl http://ksqldb-packages.s3.amazonaws.com/archive/0.29/confluent-ksqldb-0.29.0.tar.gz --output confluent-ksqldb-0.29.0.tar.gz
sudo curl http://ksqldb-packages.s3.amazonaws.com/archive/0.29/confluent-ksqldb-0.29.0.tar.gz.asc --output confluent-ksqldb-0.29.0.tar.gz.asc
# Validate the signature
sudo gpg --verify confluent-ksqldb-0.29.0.tar.gz.asc confluent-ksqldb-0.29.0.tar.gz
# Extract the tarball to the directory of your choice
# Go into the folder /opt
sudo mkdir ../../opt/confluent
sudo tar -xf confluent-ksqldb-0.29.0.tar.gz -C /opt/confluent
// and change the Kafka section
cd ../../opt/confluent/confluent-ksqldb-0.29.0/etc/ksqldb
sudo nano ksql-server.properties
...
#------ Kafka -------

# The set of Kafka brokers to bootstrap Kafka cluster information from (obviously, set the right path for you here this is only a placeholder for a case):
bootstrap.servers=b-1.nexmarkkafkatest.b88l32.c5.kafka.eu-west-1.amazonaws.com:9092, b-2.nexmarkkafkatest.b88l32.c5.kafka.eu-west-1.amazonaws.com:9092
```

## Run and Connect to the ksql Server
Start the ksqlDB server and connect to it using the ksql CLI client. **VERY IMPORTANT!** In ksqlDB, the `ksqldb-run-class` script in the env change section does not work! So you need to set manually what you want to add es:

```
KSQL_JMX_OPTS=-javaagent:/etc/ksql-server/jmx_prometheus_javaagent-0.20.0.jar=12345:/etc/ksql-server/config.yaml -Djava.rmi.server.hostname=localhost -Dcom.sun.management.jmxremote 
-Dcom.sun.management.jmxremote.port=1099 -Dcom.sun.management.jmxremote.authenticate=false -Dcom.sun.management.jmxremote.ssl=false -Dcom.sun.management.jmxremote.rmi.port=1099
```
Then:

```
sudo /opt/confluent/confluent-ksqldb-0.29.0/bin/ksql-server-start /opt/confluent/confluent-ksqldb-0.29.0/etc/ksqldb/ksql-server.properties

// now you can connect to your ksql server through the ksql CLI client
(if you run the CLI on the same machine)
sudo /opt/confluent/confluent-ksqldb-0.29.0/bin/ksql http://0.0.0.0:8088
(if you run the server on another machine)
sudo /opt/confluent/confluent-ksqldb-0.29.0/bin/ksql http://10.0.0.58:8088
```

## Setup JMX Monitoring for ksqlDB
Download Prometheus JMX Java Agent and configure `config.yaml`. Update the `ksql-run-class` script for JMX settings.

```
// in the home/ubuntu directory
wget https://repo.maven.apache.org/maven2/io/prometheus/jmx/jmx_prometheus_javaagent/0.20.0/jmx_prometheus_javaagent-0.20.0.jar
sudo touch config.yaml
sudo chmod 777 config.yaml
sudo nano config.yaml

// and copy and paste these 
rules:
  - pattern: ".*"

// now change the script ksqldb-run-class
cd /opt/confluent/confluent-ksqldb-0.29.0/bin
sudo nano ksql-run-class

// and change this section
# JMX settings
if [ -z "$KSQL_JMX_OPTS" ]; then
  KSQL_JMX_OPTS="-javaagent:/home/ubuntu/jmx_prometheus_javaagent-0.20.0.jar=12345:/home/ubuntu/config.yaml -Djava.rmi.server.hostname=localhost  -Dcom.sun.management.jmxremote -Dcom.sun.management.jmxremote.port=1099 -Dcom.sun.management.jmxremote.authenticate=false -Dcom.sun.management.jmxremote.ssl=false -Dcom.sun.management.jmxremote.rmi.port=1099 "
fi

# JMX port to use
if [ ! -z "$JMX_PORT" ]; then
  echo Already defined above
fi

// now if you run the ksql server...
sudo /opt/confluent/confluent-ksqldb-0.29.0/bin/ksql-server-start/opt/confluent/confluent-ksqldb-0.29.0/etc/ksqldb/ksql-server.properties

// and you go to...(in your browser obviously change the DNS IP)
ec2-3-252-241-167.eu-west-1.compute.amazonaws.com:12345
//You should see the JMX metrics
```

# Prometheus
Download and configure Prometheus for monitoring ksqlDB instances. I suggest you use a similar configuration as a Flink. So in the master node, I'd put the Prometheus and Grafana instances as well as the ksqldb CLI. In order to send messages freely among the instances, remember to put in the authorized addresses the worker IP addresses.

```
// wherever you want, I did in home/ubuntu
wget https://github.com/prometheus/prometheus/releases/download/v2.47.0/prometheus-2.47.0.linux-amd64.tar.gz
tar xvfz prometheus-*.tar.gz

// in the same directory of prometheus there is a file called prometheus.yml, let's 
// change it
# my global config
global:
  scrape_interval: 1s # Set the scrape interval to every 15 seconds. The default is every 1 minute.
  evaluation_interval: 1s # Evaluate rules every 15 seconds. The default is every 1 minute.
  # scrape_timeout is set to the global default (10s).

# Alertmanager configuration
# alerting:
  # alertmanagers:
   # - static_configs:
       # - targets:
          # - alertmanager:9093

# Load rules once and periodically evaluate them according to the global 'evaluation_interval'.
# rule_files:
  # - "first_rules.yml"
  # - "second_rules.yml"

# A scrape configuration containing exactly one endpoint to scrape:
# Here it's Prometheus itself.
scrape_configs:
  # The job name is added as a label `job=<job_name>` to any timeseries scraped from this config.
  - job_name: "prometheus"
    # metrics_path defaults to '/metrics'
    # scheme defaults to 'http'.
    static_configs:
      - targets: ["localhost:9090"]
  - job_name: "ksqldb-worker-1"
    static_configs:
      - targets: ["10.0.0.58:12345"]
  - job_name: "ksqldb-worker-2"
    static_configs:
      - targets: ["10.0.0.21:12345"]
  - job_name: "ksqldb-worker-3"
    static_configs:
      - targets: ["10.0.0.11:12345"]


// now if you run ksql and prometheus together you should see the metrics
// to run prometheus
// (enter the IP address of your master node)
./prometheus --config.file=prometheus.yml
// go to ... (master_node:9090)
ec2-3-252-241-167.eu-west-1.compute.amazonaws.com:9090

// Then if you go to the section Status -> Rules
// you should see the 4 instances (3 plus 1 of prometheus itself)
```

# Grafana

Install and configure Grafana for visualization of Prometheus metrics.

```
cd ~
sudo apt-get install -y apt-transport-https software-properties-common wget
sudo mkdir -p /etc/apt/keyrings/
wget -q -O - https://apt.grafana.com/gpg.key | gpg --dearmor | sudo tee /etc/apt/keyrings/grafana.gpg > /dev/null
echo "deb [signed-by=/etc/apt/keyrings/grafana.gpg] https://apt.grafana.com stable main" | sudo tee -a /etc/apt/sources.list.d/grafana.list
# Updates the list of available packages
sudo apt-get update
# Installs the latest OSS release:
sudo apt-get install grafana

// configure grafana
cd /etc/grafana/provisioning/datasources/
sudo nano datasources.yaml

// copy and paste
apiVersion: 1

datasources:
- name: Prometheus
  type: prometheus
  access: proxy
  orgId: 1
  url: http://localhost:9090
  basicAuth: false
  default: false
  version: 1
  editable: false

cd /etc/grafana/provisioning/dashboards
sudo nano main.yaml

// copy and paste
apiVersion: 1

providers:
  - name: "Dashboard provider"
    orgId: 1
    type: file
    disableDeletion: false
    updateIntervalSeconds: 10
    allowUiUpdates: false
    options:
      path: /var/lib/grafana/dashboards
      foldersFromFilesStructure: true

// start the grafana server
sudo systemctl daemon-reload
sudo systemctl start grafana-server
sudo systemctl status grafana-server

// to stop the grafana server
sudo systemctl stop grafana-server

// to restart the grafana server
sudo systemctl restart grafana-server

// now if you go to..(with ksql and prometheus services up and running, as always change the IP)
ec2-3-252-241-167.eu-west-1.compute.amazonaws.com:3000
// you should see grafana

// Grafana could ask you to fill the form with the user and psw that are admin/admin
// then go into the dashboard section
// copy and paste the dashboard nexmark_ksqldb_dashboard.json that you can find in the monitoring folder inside the project repo
// now you can see the data
```

# Materialize (Materialize Cloud)

Credit: [Materialize documentation](https://materialize.com/docs/manage/monitor/grafana/)

## Create the Amazon MSK Cluster

Just create the cluster based on what you need. IMPORTANT: enable the SASL/SCRAM authentication.

## Create a symmetric key

Now go to your AWS Key Management Service (AWS KMS) console. Click Create Key. Choose Symmetric and click Next. Give the key an Alias and click Next. Under Administrative permissions, check the checkbox next to the AWSServiceRoleForKafka and click Next. Under Key usage permissions, again check the checkbox next to the AWSServiceRoleForKafka and click Next. Describe the key for future usage. Review the details and click Finish.

## Create a new secret

Go to your AWS Secrets Manager console. Click Store a new secret. Choose Other type of secret (e.g. API key) for the secret type. Under Key/value pairs click on Plaintext. Paste the following in the space below it and replace `<your-username>` and `<your-password>` with the username and password you want to set for the cluster:

```
  {
    "username": "<your-username>",
    "password": "<your-password>"
  }

```
On the next page, give a Secret name that starts with `AmazonMSK_`. Under Encryption Key, select the symmetric key you just created in the previous subsection from the dropdown menu. Go forward to the next steps and finish creating the secret. Once created, record the ARN (Amazon Resource Name) value for your secret.

## Associate the secret with the MSK Cluster

It should be a pop-up on the main page of your cluster. If so, click the button and select the secret previously created. Otherwise, navigate back to the Amazon MSK console and click on the cluster you created in Step 1. Click on the Properties tab. In the Security settings section, under SASL/SCRAM authentication, click on Associate secrets. Paste the ARN you recorded in the previous subsection and click Associate secrets.

## Create a client machine

Just create a client machine EC2, install Kafka, and create a topic for testing or the real topic as in my case.

## Create ACLs

This is a very important phase because you need to give the permissions to the client and grant access to your brokers. Retrieve your cluster details with the following command. Replace `ClusterArn` with the Amazon Resource Name (ARN) of your cluster:
		`aws kafka describe-cluster --cluster-arn "ClusterArn"`
From the JSON result of the command, save the value associated with the string named `ZookeeperConnectString`. To create an example topic, run the following command on your client machine. Replace `ZookeeperConnectString` with the string you recorded in the previous step:
	`<path-to-your-kafka-installation>/bin/kafka-topics.sh --create --zookeeper ZookeeperConnectString --replication-factor 3 --partitions 1 --topic ExampleTopicName`
On your client machine, create a JAAS configuration file that contains the user credentials stored in your secret. For example, for the user **alice**, create a file called `users_jaas.conf` with the following content:

```
KafkaClient {
   org.apache.kafka.common.security.scram.ScramLoginModule required
   username="alice"
   password="alice-secret";
};
```
Use the following command to export your JAAS config file as a `KAFKA_OPTS` environment parameter:
		`export KAFKA_OPTS=-Djava.security.auth.login.config=<path-to-jaas-file>/users_jaas.conf`
Create a file named `kafka.client.truststore.jks` in a `./tmp` directory. Use the following command to copy the JDK key store file from your JVM `cacerts` folder into the `kafka.client.truststore.jks` file that you created in the previous step. Replace `JDKFolder` with the name of the JDK folder on your instance. For example, your JDK folder might be named `java-1.8.0-openjdk-1.8.0.201.b09-0.amzn2.x86_64`:
		`cp /usr/lib/jvm/JDKFolder/jre/lib/security/cacerts /tmp/kafka.client.truststore.jks`
In the `bin` directory of your Apache Kafka installation, create a client properties file called `client_sasl.properties` with the following contents. This file defines the SASL mechanism and protocol:

```
security.protocol=SASL_SSL
sasl.mechanism=SCRAM-SHA-512
ssl.truststore.location=<path-to-keystore-file>/kafka.client.truststore.jks
```

Retrieve your bootstrap brokers string with the following command. Replace `ClusterArn` with the Amazon Resource Name (ARN) of your cluster:
		`aws kafka get-bootstrap-brokers --cluster-arn ClusterArn`
From the JSON result of the command, save the value associated with the string named `BootstrapBrokerStringSaslScram`. To produce data for the example topic that you created, run the following command on your client machine. Replace `BootstrapBrokerStringSaslScram` with the value that you retrieved in the previous step:
		`<path-to-your-kafka-installation>/bin/kafka-console-producer.sh --broker-list BootstrapBrokerStringSaslScram --topic ExampleTopicName --producer.config client_sasl.properties`
To consume from the topic you created, run the following command on your client machine. Replace `BootstrapBrokerStringSaslScram` with the value that you obtained previously:
		`<path-to-your-kafka-installation>/bin/kafka-console-consumer.sh --bootstrap-server BootstrapBrokerStringSaslScram --topic ExampleTopicName --from-beginning --consumer.config client_sasl.properties`
If everything went well also this command should work (as always, change the bootstrap server): `./kafka-topics.sh --list  --bootstrap-server b-3.nexmarktest.1tyudy.c8.kafka.eu-central-1.amazonaws.com:9096 --command-config client_sasl.properties`
To grant access to your brokers at some resources, you need to run something (mix all the possible combos) like these commands. For more information, you can refer to the following resources:

- [AWS MSK ACL Documentation](https://docs.aws.amazon.com/msk/latest/developerguide/msk-acls.html)
- [Kafka ACL Tutorial](https://supergloo.com/kafka-tutorials/kafka-acl/)
- [Kafka Authorization Command Line Interface Documentation](https://cwiki.apache.org/confluence/display/KAFKA/Kafka+Authorization+Command+Line+Interface)
- [Securing Our Kafka Cluster](https://medium.com/codex/apache-kafka-series-part-3-securing-our-kafka-cluster-ba25ffcc5778)

Here are the commands with generalized placeholders for personal information:

```
./kafka-acls.sh --add  --authorizer-properties zookeeper.connect=<zookeeper-connection-string> --allow-principal "User:CN=*.<your-domain>" --operation All --topic people

./kafka-acls.sh --add  --authorizer-properties zookeeper.connect=<zookeeper-connection-string> --allow-principal "User:CN=*.<your-domain>" --operation Read --group=* --topic auctions

./kafka-acls.sh --add  --authorizer-properties zookeeper.connect=<zookeeper-connection-string> --allow-principal "User:CN=*.<your-domain>" --operation Write --topic auctions

./kafka-acls.sh --add  --authorizer-properties zookeeper.connect=<zookeeper-connection-string> --cluster --allow-principal "User:<your-email>" --operation All --allow-host '*'

./kafka-acls.sh --add  --authorizer-properties zookeeper.connect=<zookeeper-connection-string> --cluster --allow-principal "User:<your-email>" --operation All --allow-host '*' --topic auctions

```
Replace `<zookeeper-connection-string>` (i.e. z-1.nexmarktest.1tyudy.c8.kafka.eu-central-1.amazonaws.com:2181), `<your-domain>` (i.e. *.nexmarktest.1tyudy.c8.kafka.eu-central-1.amazonaws.com), and `<your-email>` with your specific information.

Finally, check if you can list all the topics as did in two steps before.

## Set `allow.everyone.if.no.acl.found`

In the cluster properties set `allow.everyone.if.no.acl.found=false` (the default is true). If you can still list the topics so everything went well.

## Make the cluster public

Sign in to the AWS Management Console, and open the Amazon MSK console. In the list of clusters, choose the cluster to which you want to turn on public access. Choose the **Properties** tab, then find the **Network settings** section. Choose **Edit public access**.

## Create the source in Materialize

Open your Amazon MSK console and select your cluster. Click on **View client information**. Copy the URL under **Private endpoint** and against **SASL/SCRAM**. This will be your `<broker-url>` going forward. From a `psql` terminal, connect to Materialize. Create a source using the command below. Replace `<source-name>` with whatever you want to name your source. The broker URL is what you copied in step c of this subsection. The `<topic-name>` is the name of the topic you created before. The `<your-username>` and `<your-password>` are from _Store a new secret_:

```
CREATE SECRET msk_password AS '<your-password>';

CREATE CONNECTION kafka_connection TO KAFKA (
    BROKER '<broker-url>',
    SASL MECHANISMS = 'SCRAM-SHA-512',
    SASL USERNAME = '<your-username>',
    SASL PASSWORD = SECRET msk_password
);

CREATE SOURCE IF NOT EXISTS bids_source
IN CLUSTER nexmark_test_cluster
FROM KAFKA CONNECTION kafka_connection (TOPIC 'bids')
KEY FORMAT TEXT
VALUE FORMAT JSON;
```

Replace <your-password>, <broker-url>, and <your-username> with your specific information. You should see _Create source_ and _Create connection_.

## Download and install Go on Ubuntu

Follow one of the online guides or this below:

```
cd ~

Option1:

lsb_release -a
sudo apt update
sudo apt upgrade
sudo apt install golang-go
echo export PATH=$HOME/go/bin:/usr/local/go/bin:$PATH >> ~/.profile
source ~/.profile

Option2:

sudo curl -OL https://golang.org/dl/go1.21.2.linux-amd64.tar.gz
sha256sum 601.21.2.linux-amd64.tar.gz
sudo tar -C /usr/local -xvf go1.21.2.linux-amd64.tar.gz
sudo nano ~/.profile
// At the end of the file ...
...
export PATH=$PATH:/usr/local/go/bin
source ~/.profile


Verify the installation:

go version
```

## Testing your installation

```
mkdir hello
cd hello
go mod init home/ubuntu/hello
nano hello.go
// copy this...
package main

import "fmt"

func main() {
    fmt.Println("Hello, World!")
}

go run .
go build

//To run `go install` successfully, you must pass the install path of the binary you created with `go build`. To find the binary’s install path, run the following `go list` command:
go list -f ‘{{.Target}}’

// the output will be something like this: 
/home/sammy/go/bin/hello

// then run (replacing "sammy" with your own path)
export PATH=$PATH:/home/sammy/go/bin/
go install
```

## Download and install the SQL exporter

```
cd ~
sudo go install github.com/justwatchcom/sql_exporter@latest
cd go/bin
sudo nano config.yml

// copy and paste the content of this link
https://github.com/MaterializeInc/demos/blob/main/integrations/grafana/cloud/config.yml.example
// You must escape the special `@` character in `USER` for a successful connection. Example: instead of `name@email.com`, use `name%40email.com`.
// And replace the placeholders with your own information:
// // "postgres://<your-username>%40<your-domain>:<your-password>@<materialize-cloud-host>:6875/materialize?application_name=mz_grafana_integration&sslmode=require"
// i.e. "postgres://name.surname%40domain:password@crpfdohrhvgw4osd0s14n92l9.eu-west-1.aws.materialize.cloud:6875/materialize?application_name=mz_grafana_integration&sslmode=require"

// run the exporter
./sql_exporter

// to see the results go into port 9237. Replace <your-ec2-instance-ip> with your EC2 instance's IP address.
// i.e. http://<your-ec2-instance-ip>:9237
```

## Set up Grafana and Prometheus

In the `prometheus.yml` file add this line

```
  - job_name: materialize_sql_exporter
    static_configs:
      - targets: ["localhost:9237"]	
```

Then, run Prometheus with `./prometheus --config.file=prometheus.yml`.
And run Grafana with:

```
sudo systemctl daemon-reload
sudo systemctl start grafana-server
sudo systemctl status grafana-server
```

You can already see some metrics loading in Grafana the example dashboard [here](https://github.com/MaterializeInc/demos/blob/main/integrations/grafana/local/misc/dashboards/dashboard.json).

# Miscellaneous

## Get the MSK cluster's bootstrap-server address

```
// in the aws cloudshell
aws kafka get-bootstrap-brokers --cluster-arn ClusterArn
```

## Send a file from local  to remote EC2 instance:

```
scp -i <path-to-your-private-key> <path-to-your-local-jar-file> ubuntu@<ec2-instance-public-ip>:/home/ubuntu
```

Replace <path-to-your-private-key> with the path to your private key file, <path-to-your-local-jar-file> with the path to your local JAR file, and <ec2-instance-public-ip> with the public IP address of your EC2 instance.

## Display how many events are on the Kafka topic

```
// install kafkacat and then in the bin folder of ubuntu
kafkacat -b <broker-host>:<broker-port> -C -t <topic-name>  -e -q | wc -l
// replace <broker-host> with the hostname of your Kafka broker, <broker-port> with the port number of your Kafka broker, and <topic-name> with the name of the Kafka topic you want to consume from.

or

./kafka-console-consumer.sh --from-beginning --consumer.config <client-properties-file> --bootstrap-server <bootstrap-server> --property print.key=true --property print.value=false --property print.partition --topic <topic-name> --timeout-ms 5000 | tail -n 10 | grep "Total of "
// Replace <client-properties-file> with the path to your client properties file, <bootstrap-server> with the bootstrap server address, <topic-name> with the name of the Kafka topic you want to consume from.
```


