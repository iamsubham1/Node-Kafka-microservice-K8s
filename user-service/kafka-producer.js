const { Kafka, Partitioners } = require("kafkajs");
const config = require("../shared/kafka-config");

class KafkaProducer {
  constructor() {
    this.kafka = new Kafka({
      clientId: "user-service",
      brokers: config.brokers,
      createPartitioner: Partitioners.LegacyPartitioner,
    });
    this.producer = this.kafka.producer();
  }

  async connect() {
    try {
      await this.producer.connect();
      console.log("User service Kafka producer connected");
    } catch (error) {
      console.error("Failed to connect Kafka producer:", error);
    }
  }

  async publishUserCreated(userData) {
    try {
      await this.producer.send({
        topic: config.topics.USER_CREATED,
        messages: [
          {
            key: userData.id,
            value: JSON.stringify(userData),
            timestamp: Date.now(),
          },
        ],
      });
      console.log(`Published user created event: ${userData.id}`);
    } catch (error) {
      console.error("Failed to publish user created event:", error);
    }
  }

  async sendMessage(message) {
    try {
      await this.producer.send({
        topic: config.topics.MESSAGE_SENT,
        messages: [
          {
            value: JSON.stringify(message),
            timestamp: Date.now(),
          },
        ],
      });
      console.log(`Published user created event: ${message}`);
    } catch (error) {
      console.error("Failed to publish user created event:", error);
    }
  }

  async disconnect() {
    await this.producer.disconnect();
  }
}

module.exports = KafkaProducer;
