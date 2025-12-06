// payment-service/server.js
const express = require("express");
const { v4: uuidv4 } = require("uuid");
const KafkaConsumer = require("./kafka-consumer");
const KafkaProducer = require("./kafka-producer");
const config = require("../shared/kafka-config");

const app = express();
const PORT = 3003;

// In-memory storage for demo
const payments = new Map();

app.use(express.json());

// ---------------- Payment Service ----------------

class PaymentService {
  constructor(kafkaProducer) {
    this.kafkaProducer = kafkaProducer;
  }

  createPayment({ orderId, userId, amount, paymentType }) {
    const payment = {
      id: uuidv4(),
      orderId,
      userId,
      amount,
      paymentType: paymentType || "cod",
      status: "initiated",
      createdAt: new Date().toISOString(),
    };

    payments.set(payment.id, payment);
    return payment;
  }

  updatePaymentStatus(paymentId, newStatus) {
    const payment = payments.get(paymentId);
    if (!payment) {
      throw new Error(`Payment ${paymentId} not found`);
    }

    // const allowed = {
    //   initiated: ["processing", "failed", "success"],
    //   processing: ["failed", "success"],
    //   success: [],
    //   failed: [],
    //   refunded: [],
    // };

    // const cur = payment.status;
    // const allowedNext = allowed[cur] || [];
    // if (allowedNext.length && !allowedNext.includes(newStatus)) {
    //   throw new Error(`Invalid status transition: ${cur} -> ${newStatus}`);
    // }

    payment.status = newStatus;
    payment.updatedAt = new Date().toISOString();
    payments.set(paymentId, payment);

    // console.log(`Payment ${paymentId} status updated: ${cur} -> ${newStatus}`);
    return payment;
  }

  getPayments() {
    return Array.from(payments.values());
  }

  getPaymentById(id) {
    return payments.get(id);
  }

  getPaymentsByOrderId(orderId) {
    return Array.from(payments.values()).filter(
      (payment) => payment.orderId === orderId
    );
  }

  // ---- Kafka handlers ----
  // This is called by KafkaConsumer when ORDER_CREATED event arrives
  async handleOrderCreated(orderEvent) {
    const { id: orderId, userId, total, paymentType } = orderEvent;

    console.log("Received ORDER_CREATED event for payment:", orderEvent);

    const payment = this.createPayment({
      orderId,
      userId,
      amount: total,
      paymentType,
    });
    console.log(payment, "<<<<<");

    // Demo behavior: immediately mark as success
    this.updatePaymentStatus(payment.id, "success");

    // Publish payment completed event for order-service or others
    await this.kafkaProducer.publish(config.topics.PAYMENT_COMPLETED, {
      key: userId,
      value: {
        orderId,
        paymentId: payment.id,
        status: "success",
        amount: payment.amount,
      },
    });

    console.log(
      `Payment processed for order ${orderId}, payment ${payment.id}`
    );

    return payment;
  }
}

// ---------------- Instances ----------------

const kafkaProducer = new KafkaProducer();
const paymentService = new PaymentService(kafkaProducer);
const kafkaConsumer = new KafkaConsumer(paymentService);

// ---------------- HTTP Routes ----------------

// Health check
app.get("/health", (req, res) => {
  res.json({ status: "OK", service: "payment-service" });
});

// Get all payments
app.get("/payments", (req, res) => {
  res.json(paymentService.getPayments());
});

// Get payment by ID
app.get("/payments/:id", (req, res) => {
  const payment = paymentService.getPaymentById(req.params.id);
  if (!payment) {
    return res.status(404).json({ error: "Payment not found" });
  }
  res.json(payment);
});

// Get payments by orderId
app.get("/orders/:orderId/payments", (req, res) => {
  const list = paymentService.getPaymentsByOrderId(req.params.orderId);
  res.json(list);
});

// // Manually create payment (optional API)
// app.post("/payments", async (req, res) => {
//   try {
//     const { orderId, userId, amount, paymentType } = req.body;

//     if (!orderId || !userId || !amount) {
//       return res
//         .status(400)
//         .json({ error: "orderId, userId and amount are required" });
//     }

//     const payment = paymentService.createPayment({
//       orderId,
//       userId,
//       amount,
//       paymentType,
//     });

//     await kafkaProducer.publish(config.topics.PAYMENT_CREATED, {
//       key: userId,
//       value: payment,
//     });

//     res.status(201).json(payment);
//   } catch (err) {
//     console.error("Error creating payment:", err);
//     res.status(500).json({ error: "Failed to create payment" });
//   }
// });

// ---------------- Bootstrap & Shutdown ----------------
app.post("/orders/:orderId/payment/fail", async (req, res) => {
  try {
    const { orderId } = req.params;

    // Find payment by orderId
    const payment = Array.from(payments.values()).find(
      (p) => p.orderId === orderId
    );

    if (!payment) {
      return res.status(404).json({ error: "Payment not found for order" });
    }

    // if (payment.status === "success") {
    //   return res
    //     .status(400)
    //     .json({ error: "Cannot fail a successful payment" });
    // }

    // Update payment status
    paymentService.updatePaymentStatus(payment.id, "failed");

    // Emit event for order-service
    await kafkaProducer.publish(config.topics.PAYMENT_COMPLETED, {
      key: payment.userId,
      value: {
        orderId: payment.orderId,
        paymentId: payment.id,
        status: "failed",
        amount: payment.amount,
      },
    });

    console.log(`Payment FAILED for order ${orderId}, payment ${payment.id}`);

    res.json({
      message: "Payment marked as failed",
      payment,
    });
  } catch (error) {
    console.error("Error failing payment:", error);
    res.status(500).json({ error: "Failed to fail payment" });
  }
});

async function startServer() {
  try {
    await kafkaProducer.connect();
    await kafkaConsumer.connect();
    await kafkaConsumer.subscribe();

    app.listen(PORT, () => {
      console.log(`Payment service running on port ${PORT}`);
    });
  } catch (error) {
    console.error("Failed to start payment service:", error);
    process.exit(1);
  }
}

process.on("SIGTERM", async () => {
  console.log("Payment service shutting down...");
  await kafkaConsumer.disconnect();
  process.exit(0);
});

startServer();
