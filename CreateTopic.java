import org.apache.kafka.clients.admin.*;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartitionInfo;

import java.util.*;
import java.util.concurrent.ExecutionException;
import java.util.stream.Collectors;

public class CreateTopic {
    /*
    * Program to clean the kafka cluster of topics and create a new topic
    * */

    public static void main(String[] args)
            throws ExecutionException, InterruptedException {

        String bootstrapServers = "localhost:9092";
        String topicName = "experiment-topic";

        Properties props = new Properties();
        props.put("bootstrap.servers", bootstrapServers);

        try (AdminClient admin = AdminClient.create(props)) {

            System.out.println("Fetching existing topics...");

            // Get all topic names
            Set<String> existingTopics = admin.listTopics().names().get();

            // Filter out internal topics
            Set<String> topicsToDelete = existingTopics.stream()
                    .filter(t -> !t.startsWith("__"))
                    .collect(Collectors.toSet());

            // Delete all non-internal topics
            if (!topicsToDelete.isEmpty()) {
                System.out.println("Deleting topics: " + topicsToDelete);
                admin.deleteTopics(topicsToDelete).all().get();
                System.out.println("All topics deleted.");
            } else {
                System.out.println("No topics to delete.");
            }

            Map<String, String> configs = new HashMap<>();
            configs.put("min.insync.replicas", "1");

            NewTopic newTopic = new NewTopic(
                    topicName,
                    3,
                    (short) 3
            ).configs(configs);

            admin.createTopics(Collections.singleton(newTopic)).all().get();
            System.out.println("Topic created successfully: " + topicName);

            Thread.sleep(2000);

            // Describe topic to find leader
            TopicDescription description =
                    admin.describeTopics(Collections.singleton(topicName))
                            .values()
                            .get(topicName)
                            .get();

            TopicPartitionInfo partitionInfo = description.partitions().get(0);
            Node leader = partitionInfo.leader();

            System.out.println("Partition: " + partitionInfo.partition());
            System.out.println("Leader Broker ID: " + leader.id());
            System.out.println("Leader Host: " + leader.host());
            System.out.println("Leader Port: " + leader.port());
        }
    }
}
