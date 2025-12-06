const { Kafka } = require("kafkajs");
const config = require("../shared/kafka-config");

class KafkaConsumer {
  constructor(orderService) {
    this.orderService = orderService;
    this.kafka = new Kafka({
      clientId: "order-service",
      brokers: config.brokers,
    });
    this.consumer = this.kafka.consumer({ groupId: "order-service-group" });
  }

  async connect() {
    try {
      await this.consumer.connect();
      console.log("Order service Kafka consumer connected");
    } catch (error) {
      console.error("Failed to connect Kafka consumer:", error);
    }
  }

  async subscribe() {
    try {
      await this.consumer.subscribe({
        topic: config.topics.USER_CREATED,
        fromBeginning: true,
      });

      await this.consumer.run({
        eachMessage: async ({ topic, partition, message }) => {
          try {
            const userData = JSON.parse(message.value.toString());
            console.log(`Received user created event: ${userData.id}`);

            // Handle user created event
            this.orderService.handleUserCreated(userData);
          } catch (error) {
            console.error("Error processing message:", error);
          }
        },
      });

      console.log("Order service subscribed to user-created topic");
    } catch (error) {
      console.error("Failed to subscribe to topic:", error);
    }
  }

  async disconnect() {
    await this.consumer.disconnect();
  }
}

module.exports = KafkaConsumer;
