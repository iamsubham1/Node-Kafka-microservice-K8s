module.exports = {
  brokers: ["localhost:9092"],
  topics: {
    USER_CREATED: "user-created",
    MESSAGE_SENT: "message-sent",
    ORDER_CREATED: "order-created",
    PAYMENT_COMPLETED: "payment-completed",
  },
};
