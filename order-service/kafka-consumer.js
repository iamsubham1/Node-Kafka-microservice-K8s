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
        fromBeginning: false,
      });

      await this.consumer.subscribe({
        topic: config.topics.PAYMENT_COMPLETED,
        fromBeginning: false,
      });

      await this.consumer.run({
        eachMessage: async ({ topic, message }) => {
          try {
            const valueReceived = JSON.parse(message.value.toString());

            switch (topic) {
              case config.topics.USER_CREATED:
                console.log(`USER_CREATED event received: ${valueReceived.id}`);
                this.orderService.handleUserCreated(valueReceived);
                break;

              case config.topics.PAYMENT_COMPLETED:
                console.log(
                  `PAYMENT_COMPLETED event received for order ${valueReceived.orderId} with status ${valueReceived.status}`
                );

                await this.orderService.updateOrderStatusFromPayment(
                  valueReceived.orderId,
                  valueReceived.status
                );
                break;

              default:
                console.warn(`Unhandled topic: ${topic}`);
            }
          } catch (error) {
            console.error("Error processing Kafka message:", error);
          }
        },
      });

      console.log(
        "Order service subscribed to USER_CREATED and PAYMENT_COMPLETED topics"
      );
    } catch (error) {
      console.error("Failed to subscribe to topics:", error);
    }
  }

  async disconnect() {
    await this.consumer.disconnect();
  }
}

module.exports = KafkaConsumer;
