const amqplib = require("amqplib");

async function consumer() {
  const connection = await amqplib.connect("amqp://localhost");
  const channel = await connection.createChannel();

  const exchange = "notification_exchange";

  // 1️⃣ Exchange
  await channel.assertExchange(exchange, "direct", {
    durable: true,
  });

  // 2️⃣ Queues + routing keys
  const queues = {
    email: {
      name: "emailQueue",
      routingKey: "notify.email",
    },
    sms: {
      name: "smsQueue",
      routingKey: "notify.sms",
    },
    push: {
      name: "pushQueue",
      routingKey: "notify.push",
    },
  };

  // 3️⃣ Assert + bind
  for (const key in queues) {
    await channel.assertQueue(queues[key].name, {
      durable: true,
    });

    await channel.bindQueue(
      queues[key].name,
      exchange,
      queues[key].routingKey
    );
  }

  console.log("✅ Consumer waiting for messages...");

  // 4️⃣ EMAIL CONSUMER
  channel.consume(queues.email.name, (msg) => {
    if (msg) {
      const data = JSON.parse(msg.content.toString());
      console.log("📧 Email received:", data);

      // email logic here
      channel.ack(msg);
    }
  });

  // 5️⃣ SMS CONSUMER
  channel.consume(queues.sms.name, (msg) => {
    if (msg) {
      const data = JSON.parse(msg.content.toString());
      console.log("📱 SMS received:", data);

      // sms logic here
      channel.ack(msg);
    }
  });

  // 6️⃣ PUSH CONSUMER
  channel.consume(queues.push.name, (msg) => {
    if (msg) {
      const data = JSON.parse(msg.content.toString());
      console.log("🔔 Push received:", data);

      // push logic here
      channel.ack(msg);
    }
  });
}

consumer();
