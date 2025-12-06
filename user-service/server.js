const express = require("express");
const { v4: uuidv4 } = require("uuid");
const KafkaProducer = require("./kafka-producer");

const app = express();
const PORT = 3001;

// In-memory storage for demo
const users = new Map();

// Kafka producer instance
const kafkaProducer = new KafkaProducer();

app.use(express.json());

// Health check
app.get("/health", (req, res) => {
  res.json({ status: "OK", service: "user-service" });
});

// Get all users
app.get("/users", (req, res) => {
  res.json(Array.from(users.values()));
});

// Get user by ID
app.get("/users/:id", (req, res) => {
  const user = users.get(req.params.id);
  if (!user) {
    return res.status(404).json({ error: "User not found" });
  }
  res.json(user);
});

// Create new user
app.post("/users", async (req, res) => {
  try {
    const { name, email } = req.body;

    if (!name || !email) {
      return res.status(400).json({ error: "Name and email are required" });
    }

    const user = {
      id: uuidv4(),
      name,
      email,
      createdAt: new Date().toISOString(),
    };

    users.set(user.id, user);

    // Publish user created event to Kafka
    await kafkaProducer.publishUserCreated(user);

    res.status(201).json(user);
  } catch (error) {
    console.error("Error creating user:", error);
    res.status(500).json({ error: "Failed to create user" });
  }
});

app.post("/sendToOrderService", async (req, res) => {
  try {
    const { message } = req.body;
    if (!message) {
      return res.status(400).json({ error: "message is required" });
    }
    // Publish user created event to Kafka
    await kafkaProducer.publishUserCreated(message);

    res.status(201).json({ message: "Message sent" });
  } catch (error) {
    console.error("Error creating user:", error);
    res.status(500).json({ error: "Failed to create user" });
  }
});

// Start server
async function startServer() {
  try {
    await kafkaProducer.connect();

    app.listen(PORT, () => {
      console.log(`User service running on port ${PORT}`);
    });
  } catch (error) {
    console.error("Failed to start user service:", error);
    process.exit(1);
  }
}

// Graceful shutdown
process.on("SIGTERM", async () => {
  console.log("User service shutting down...");
  await kafkaProducer.disconnect();
  process.exit(0);
});

startServer();
