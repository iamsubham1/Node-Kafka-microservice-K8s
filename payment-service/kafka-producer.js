const { Kafka, Partitioners } = require("kafkajs");
const config = require("../shared/kafka-config");

class KafkaProducer {
  constructor() {
    this.kafka = new Kafka({
      clientId: "payment-service-producer",
      brokers: config.brokers,
      createPartitioner: Partitioners.LegacyPartitioner,
    });
    this.producer = this.kafka.producer();
    this.connected = false;
  }

  async connect() {
    try {
      await this.producer.connect();
      this.connected = true;
      console.log("payment service Kafka producer connected");
    } catch (error) {
      console.error("Failed to connect Kafka producer:", error);
    }
  }

  async publish(topic, { key, value, headers } = {}) {
    try {
      if (!this.connected) {
        throw new Error("Producer not connected");
      }
      await this.producer.send({
        topic: topic,
        messages: [
          {
            key: key ? String(key) : undefined,
            value: JSON.stringify(value),
            timestamp: Date.now(),
            headers,
          },
        ],
      });
      console.log(`Produced to ${topic} key=${key}`);
    } catch (error) {
      console.error("Failed to publish user created event:", error);
    }
  }

  async disconnect() {
    await this.producer.disconnect();
  }
}

module.exports = KafkaProducer;
