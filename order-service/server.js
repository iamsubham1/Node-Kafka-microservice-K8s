const express = require("express");
const { v4: uuidv4 } = require("uuid");
const KafkaConsumer = require("./kafka-consumer");
const config = require("../shared/kafka-config");

const app = express();
const PORT = 3002;

// In-memory storage for demo
const orders = new Map();
const userCache = new Map(); // Cache users from user-created events

console.log(userCache, "<<<<<<<<<");
app.use(express.json());

// Order service class to handle business logic
class OrderService {
  handleUserCreated(userData) {
    // Cache user data when user is created
    userCache.set(userData.id, userData);
    console.log(`Cached user: ${userData.name} (${userData.id})`);
  }

  createOrder(userId, productName, quantity, price, paymentType) {
    // Check if user exists in cache
    const user = userCache.get(userId);
    if (!user) {
      throw new Error("User not found");
    }

    const order = {
      id: uuidv4(),
      userId,
      userName: user.name,
      productName,
      quantity,
      price,
      total: quantity * price,
      paymentType,
      status: "pending",
      createdAt: new Date().toISOString(),
    };

    orders.set(order.id, order);
    return order;
  }
  // inside OrderService class

  updateOrderStatus(orderId, newStatus) {
    const order = orders.get(orderId);
    if (!order) {
      throw new Error(`Order ${orderId} not found`);
    }

    // Optional: validate allowed status transitions
    const allowed = {
      pending: ["confirmed", "cancelled", "processing"],
      created: ["processing", "cancelled"],
      processing: ["shipped", "failed", "cancelled"],
      shipped: ["delivered"],
      delivered: [], // final
      cancelled: [], // final
      failed: [], // final
    };

    const cur = order.status;
    const allowedNext = allowed[cur] || [];
    if (allowedNext.length && !allowedNext.includes(newStatus)) {
      throw new Error(`Invalid status transition: ${cur} -> ${newStatus}`);
    }

    // update
    order.status = newStatus;
    order.updatedAt = new Date().toISOString();

    // persist back in-memory map
    orders.set(orderId, order);

    console.log(`Order ${orderId} status updated: ${cur} -> ${newStatus}`);

    return order;
  }

  getOrders() {
    return Array.from(orders.values());
  }

  getOrderById(orderId) {
    return orders.get(orderId);
  }

  getOrdersByUserId(userId) {
    return Array.from(orders.values()).filter(
      (order) => order.userId === userId
    );
  }
}

const orderService = new OrderService();
const kafkaConsumer = new KafkaConsumer(orderService);

// Health check
app.get("/health", (req, res) => {
  res.json({ status: "OK", service: "order-service" });
});

// Get all orders
app.get("/orders", (req, res) => {
  res.json(orderService.getOrders());
});

// Get order by ID
app.get("/orders/:id", (req, res) => {
  const order = orderService.getOrderById(req.params.id);
  if (!order) {
    return res.status(404).json({ error: "Order not found" });
  }
  res.json(order);
});

app.patch("/orders/:id", (req, res) => {
  const updated = orderService.updateOrderStatus(
    req.params.id,
    req.body.status
  );
  if (!updated) {
    return res.status(404).json({ error: "Order not found" });
  }
  res.json(updated);
});

// Get orders by user ID
app.get("/users/:userId/orders", (req, res) => {
  const userOrders = orderService.getOrdersByUserId(req.params.userId);
  res.json(userOrders);
});

// Create new order
app.post("/orders", async (req, res) => {
  try {
    const { userId, productName, quantity, price, paymentType } = req.body;

    if (!userId || !productName || !quantity || !price) {
      return res.status(400).json({
        error: "userId, productName, quantity, and price are required",
      });
    }

    const order = orderService.createOrder(
      userId,
      productName,
      quantity,
      price,
      paymentType
    );
    await kafkaProducer.publish(config.topics.ORDER_CREATED, {
      key: userId,
      value: order,
    });

    res.status(201).json(order);
  } catch (error) {
    console.error("Error creating order:", error);
    if (error.message === "User not found") {
      return res.status(404).json({ error: "User not found" });
    }
    res.status(500).json({ error: "Failed to create order" });
  }
});

// Get cached users (for debugging)
app.get("/cached-users", (req, res) => {
  res.json(Array.from(userCache.values()));
});

app.get("/cached-users", (req, res) => {
  res.json(Array.from(userCache.values()));
});

// Start server
async function startServer() {
  try {
    await kafkaConsumer.connect();
    await kafkaConsumer.subscribe();

    app.listen(PORT, () => {
      console.log(`Order service running on port ${PORT}`);
    });
  } catch (error) {
    console.error("Failed to start order service:", error);
    process.exit(1);
  }
}

// Graceful shutdown
process.on("SIGTERM", async () => {
  console.log("Order service shutting down...");
  await kafkaConsumer.disconnect();
  process.exit(0);
});

startServer();
