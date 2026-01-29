const amqplib = require("amqplib");

async function producer() {
  const connection = await amqplib.connect("amqp://localhost");
  const channel = await connection.createChannel();

  const exchange = "notification_exchange";

  // 1️⃣ Exchange create
  await channel.assertExchange(exchange, "direct", {
    durable: true,
  });

  // 2️⃣ Queues
  const queues = {
    email: "emailQueue",
    sms: "smsQueue",
    push: "pushQueue",
  };

  // 3️⃣ Routing keys
  const routingKeys = {
    email: "notify.email",
    sms: "notify.sms",
    push: "notify.push",
  };

  // 4️⃣ Assert queues + bind with routing key
  for (const key in queues) {
    await channel.assertQueue(queues[key], { durable: true });
    await channel.bindQueue(
      queues[key],
      exchange,
      routingKeys[key]
    );
  }

  // 5️⃣ Messages
  const emailMsg = {
    to: "userhelllo@gmail.com",
    subject: "Order Placed",
    body: "Your order has been placed successfully",
  };

  const smsMsg = {
    to: "9999999999",
    body: "Your order is confirmed",
  };

  const pushMsg = {
    userId: "123",
    title: "Order Update",
    body: "Your order is on the way",
  };

  // 6️⃣ Publish messages
  channel.publish(
    exchange,
    routingKeys.email,
    Buffer.from(JSON.stringify(emailMsg))
  );

  channel.publish(
    exchange,
    routingKeys.sms,
    Buffer.from(JSON.stringify(smsMsg))
  );

  channel.publish(
    exchange,
    routingKeys.push,
    Buffer.from(JSON.stringify(pushMsg))
  );

  console.log("✅ Messages sent to multiple queues");
}

producer();
