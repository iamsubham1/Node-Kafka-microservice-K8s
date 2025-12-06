const { Kafka } = require("kafkajs");
const config = require("../shared/kafka-config");

class KafkaConsumer {
  constructor(paymentService) {
    this.paymentService = paymentService;

    this.kafka = new Kafka({
      clientId: "payment-service-consumer",
      brokers: config.brokers,
    });

    this.consumer = this.kafka.consumer({
      groupId: "payment-service-group",
    });
  }

  async connect() {
    await this.consumer.connect();
    console.log(" Payment service Kafka consumer connected");
  }

  async subscribe() {
    await this.consumer.subscribe({
      topic: config.topics.ORDER_CREATED,
      fromBeginning: false,
    });

    console.log("Payment service subscribed to ORDER_CREATED");

    await this.consumer.run({
      eachMessage: async ({ topic, partition, message }) => {
        try {
          console.log("Kafka message received", {
            topic,
            partition,
            key: message.key?.toString(),
            offset: message.offset,
          });

          const value = message.value.toString();
          const event = JSON.parse(value);

          console.log("Event payload:", event);

          switch (topic) {
            case config.topics.ORDER_CREATED:
              console.log(`Handling ORDER_CREATED for orderId=${event.id}`);
              await this.paymentService.handleOrderCreated(event);
              break;

            case config.topics.PAYMENT_FAILED:
              console.log(
                ` Handling PAYMENT_FAILED for orderId=${event.orderId}`
              );
              await this.paymentService.handlePaymentFailed(event);
              break;

            default:
              console.warn(`⚠️ Unhandled topic: ${topic}`);
          }

          console.log("✅ Kafka message processed");
        } catch (error) {
          console.error("❌ Error processing Kafka message:", error);
        }
      },
    });
  }

  async disconnect() {
    await this.consumer.disconnect();
  }
}

module.exports = KafkaConsumer;
