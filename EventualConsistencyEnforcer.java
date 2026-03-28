/*
 * Runs the eventual consistency experiment.
 *
 * Each node has a producer thread and a consumer thread.
 * Producers generate concurrent updates to integer x, with each node maintaining its own replica. Consumers apply the
 * Lamport timestamp rule with pid tie-breaking.
 *
 * The program emits raw per-node output for external inspection.
 */

import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.clients.producer.*;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;

import java.time.Duration;
import java.util.*;
import java.util.concurrent.ThreadLocalRandom;

public class EventualConsistencyEnforcer {

    static final String TOPIC = "experiment-topic";
    static final int NODES = 200;  // Can vary this, more nodes means more consistency violation probability

    public static void main(String[] args) {

        int k = 1000; // Number of updates per node, increasing this increases probability of consistency violations

        for (int i = 1; i <= NODES; i++) { // Create threads
            new Thread(new Node(i, k)).start();
        }
    }
}

class Node implements Runnable {

    int id;
    int k;

    int lamport_ts = 0; // Local Lamport timestamp, each update to x is timestamped
    int pid = -1; // Tracks the pid that most recently updated x

    volatile int x = -1;

    List<String> history = Collections.synchronizedList(new ArrayList<>()); // For logging purposes

    public Node(int id, int k) {
        this.id = id;
        this.k = k;
    }

    public void run() {

        /*
        Each thread is both a producer and consumer of variable x, each thread spins two subthreads - for consuming and producing
        *
        * */

        Thread consumerThread = new Thread(this::runConsumer);
        Thread producerThread = new Thread(this::runProducer);

        consumerThread.start();
        producerThread.start();

        try {
            producerThread.join();
            consumerThread.join();
        } catch (InterruptedException e) {
            throw new RuntimeException(e);
        }

        System.out.println("\nNode " + id + " FINAL x = " + x);

    }

    private void runProducer() {

        Properties props = new Properties();
        props.put("bootstrap.servers", "localhost:9092");
        props.put("key.serializer", StringSerializer.class.getName());
        props.put("value.serializer", StringSerializer.class.getName());

        KafkaProducer<String, String> producer = new KafkaProducer<>(props);

        for (int i = 0; i < k; i++) {

            int value = ThreadLocalRandom.current().nextInt(100); // applying random updates for experimental purposes
            String msg;
            synchronized (this) { // prevent race conditions
                lamport_ts++; // increment timestamp before producing an update
                msg = value + "," + id + "," + lamport_ts;
            }



            ProducerRecord<String, String> record =
                    new ProducerRecord<>(EventualConsistencyEnforcer.TOPIC, null, msg);

            producer.send(record);

            try {
                Thread.sleep(ThreadLocalRandom.current().nextInt(5));
            } catch (InterruptedException e) {
                throw new RuntimeException(e);
            }
        }

        producer.flush();
        producer.close();
    }

    private void runConsumer() {

        Properties props = new Properties();
        props.put("bootstrap.servers", "localhost:9092");
        props.put("group.id", "node-group-" + id);
        props.put("key.deserializer", StringDeserializer.class.getName());
        props.put("value.deserializer", StringDeserializer.class.getName());
        props.put("auto.offset.reset", "earliest");

        KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props);

        consumer.subscribe(Collections.singleton(EventualConsistencyEnforcer.TOPIC));

        // Ensure partitions assigned
        while (consumer.assignment().isEmpty()) {
            consumer.poll(Duration.ofMillis(100));
        }

        boolean caughtUp = false;

        while (!caughtUp) {

            ConsumerRecords<String, String> records =
                    consumer.poll(Duration.ofMillis(100));

            for (ConsumerRecord<String, String> record : records) {

                String[] parts = record.value().split(",");

                int value = Integer.parseInt(parts[0]);
                int senderPid = Integer.parseInt(parts[1]);
                int ts = Integer.parseInt(parts[2]);

                synchronized (this) {

                    /*
                    * Enforce update to x only when lamport timestamp is greater than most recent update
                    * In case of tie apply tie-breaker rule based on pid
                    * */

                    if (ts > lamport_ts) {
                        x = value;
                        lamport_ts = ts;
                        pid = senderPid;
                    }
                    else if (ts == lamport_ts && senderPid > pid) {
                        x = value;
                        pid = senderPid;
                    }
                }

                history.add("(" + value + "," + senderPid + "," + ts + ")");
            }

            Map<TopicPartition, Long> endOffsets =
                    consumer.endOffsets(consumer.assignment());

            caughtUp = true;

            for (TopicPartition tp : consumer.assignment()) {

                long position = consumer.position(tp);
                long end = endOffsets.get(tp);

                if (position < end) {
                    caughtUp = false;
                    break;
                }
            }
        }

        consumer.close();
    }
}
